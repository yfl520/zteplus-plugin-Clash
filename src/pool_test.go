package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

type trackedProxy struct {
	C.ProxyAdapter
	name   string
	closed atomic.Int32
	dials  atomic.Int32
	dialFn func(context.Context, *C.Metadata) (C.Conn, error)
}

func (p *trackedProxy) Name() string { return p.name }
func (p *trackedProxy) Close() error {
	p.closed.Add(1)
	return nil
}
func (p *trackedProxy) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	p.dials.Add(1)
	if p.dialFn != nil {
		return p.dialFn(ctx, m)
	}
	return nil, errors.New("mock dial failed")
}

func makeYAMLNodes(prefix string, count int) string {
	var b strings.Builder
	b.WriteString("proxies:\n")
	for i := 1; i <= count; i++ {
		fmt.Fprintf(&b, "  - {name: %s-%03d, type: socks5, server: node%d.example.org, port: %d}\n", prefix, i, i, 1080+i)
	}
	return b.String()
}

func TestPoolFilterAndLegacyCompat(t *testing.T) {
	// Keyword filtering: include any match (empty = all), exclude takes precedence, literal & case-insensitive.
	inc := splitKeywords("HK, jp | 新加坡")
	exc := splitKeywords("剩余 流量 倍率")
	if !matchPoolName("hk-01 专线", inc, exc) {
		t.Fatal("expected case-insensitive include match")
	}
	if matchPoolName("HK-01 3x倍率", inc, exc) {
		t.Fatal("exclude must override include")
	}
	if matchPoolName("US-01", inc, exc) {
		t.Fatal("non-matching node must be excluded when include is non-empty")
	}
	if !matchPoolName("US-01", nil, exc) {
		t.Fatal("empty include must match all non-excluded nodes")
	}

	// Legacy fixed, fallback, and 2-node fastest configs must load identically without expanding into a pool.
	a := fixture(t)
	s1 := addList(t, a, "one", makeYAMLNodes("n", 3))
	p1, p2 := pick{s1, "n-001"}, pick{s1, "n-002"}
	for _, legacy := range []plan{
		{},
		{Auto: "fallback", Backup: p2, Minutes: 3},
		{Auto: "fastest", Backup: p2, Minutes: 5},
	} {
		api(t, a, "/plan", request{Plan: &legacy}, 200)
		b := newApp(a.upstream, a.file)
		b.load()
		if b.saved.Plan.isPool() || b.saved.Plan.Auto != legacy.Auto || b.saved.Plan.Backup != legacy.Backup || b.saved.primary() != p1 {
			t.Fatalf("legacy config altered: got %+v want %+v", b.saved.Plan, legacy)
		}
		b.shutdown()
	}
}

func TestPoolToleranceReverifyCooldownAndFault(t *testing.T) {
	a := fixture(t)
	var mu sync.Mutex
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	a.nowFunc = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	a.poolSwitchCooldown = 5 * time.Minute

	id := addList(t, a, "sub", makeYAMLNodes("node", 3))
	p1, p2, p3 := pick{id, "node-001"}, pick{id, "node-002"}, pick{id, "node-003"}

	var probeMu sync.Mutex
	queues := map[string][]int64{}
	setQueue := func(name string, vals ...int64) {
		probeMu.Lock()
		queues[name] = append([]int64(nil), vals...)
		probeMu.Unlock()
	}
	a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
		name, _ := n["name"].(string)
		probeMu.Lock()
		q := queues[name]
		var ms int64 = 200
		if len(q) > 0 {
			ms = q[0]
			if len(q) > 1 {
				queues[name] = q[1:]
			}
		}
		probeMu.Unlock()
		if ms < 0 {
			return nil, errors.New("连接节点 · 连接超时")
		}
		return map[string]int64{"Millis": ms, "ConnectMillis": ms / 2}, nil
	}
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
	}

	// Build engine directly paused=false with controlled manual runRound (no background race with mock clock).
	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "picks", Picks: []pick{p1, p2, p3}}}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()
	pr := live.engine.pool

	// 1. 49 ms faster -> MUST NOT switch.
	setQueue("node-001", 100)
	setQueue("node-002", 51)
	setQueue("node-003", 120)
	pr.runRound(context.Background(), false)
	if pr.currentPick() != p1 {
		t.Fatalf("49ms diff should not switch, got %v", pr.currentPick())
	}

	// 2. 50 ms faster on first check, reversed on re-verify -> MUST NOT switch.
	setQueue("node-001", 100, 70)
	setQueue("node-002", 50, 90)
	setQueue("node-003", 120)
	pr.runRound(context.Background(), false)
	if pr.currentPick() != p1 {
		t.Fatalf("reversed re-verify should not switch, got %v", pr.currentPick())
	}

	// 3. 50 ms faster AND confirmed on re-verify -> MUST switch to p2.
	setQueue("node-001", 100, 100)
	setQueue("node-002", 50, 50)
	setQueue("node-003", 120)
	pr.runRound(context.Background(), false)
	if pr.currentPick() != p2 {
		t.Fatalf("confirmed 50ms faster should switch to p2, got %v", pr.currentPick())
	}

	// 4. Inside 5-minute cooldown: even 100ms faster candidate p3 MUST NOT trigger latency switch.
	advance(2 * time.Minute)
	setQueue("node-002", 150, 150)
	setQueue("node-003", 30, 30)
	setQueue("node-001", 200)
	pr.runRound(context.Background(), false)
	if pr.currentPick() != p2 {
		t.Fatalf("cooldown must block latency switch, got %v", pr.currentPick())
	}

	// 5. Still inside 5-minute cooldown, but current p2 fails 2x consecutively -> MUST failover immediately!
	setQueue("node-002", -1, -1)
	setQueue("node-003", 45)
	setQueue("node-001", 180)
	pr.runRound(context.Background(), false)
	if pr.currentPick() != p3 {
		t.Fatalf("fault failover must ignore 5m cooldown and switch to p3, got %v", pr.currentPick())
	}
}

func TestPoolLargeScaleConcurrencyAndRotation(t *testing.T) {
	a := fixture(t)
	id := addList(t, a, "big", makeYAMLNodes("hk", 200))

	var activeProbes, peakProbes, totalAdapters atomic.Int32
	a.monitorProbe = func(ctx context.Context, n node) (map[string]int64, error) {
		cur := activeProbes.Add(1)
		for {
			prev := peakProbes.Load()
			if cur <= prev || peakProbes.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer activeProbes.Add(-1)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
		name, _ := n["name"].(string)
		if strings.HasSuffix(name, "005") {
			return nil, errors.New("连接节点 · 连接超时")
		}
		return map[string]int64{"Millis": 60}, nil
	}
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		totalAdapters.Add(1)
		return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
	}

	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()

	// Must NOT eagerly instantiate 200 adapters!
	if got := totalAdapters.Load(); got != 1 {
		t.Fatalf("expected 1 startup adapter for 200-node pool, built %d", got)
	}
	pr := live.engine.pool

	// Initial round tests current + up to 6 untested (7 total).
	pr.runRound(context.Background(), false)
	snap := pr.snapshot(a.saved)
	if snap.Total != 200 || snap.Tested != 7 {
		t.Fatalf("expected 200 total / 7 tested after first initial batch, got %d/%d", snap.Total, snap.Tested)
	}
	if peakProbes.Load() > 1 {
		t.Fatalf("expected max probe concurrency 1, got %d", peakProbes.Load())
	}

	// Mark initial scan done and verify regular large-pool batch cap (<= 12 including current) and rotation progress.
	pr.mu.Lock()
	pr.initialDone = true
	pr.mu.Unlock()
	batch1 := pr.selectBatch(pr.currentPick(), false)
	for _, v := range batch1 {
		pr.advanceCursorAfter(v)
	}
	batch2 := pr.selectBatch(pr.currentPick(), false)
	if len(batch1) > poolMaxPerRound-1 || len(batch2) > poolMaxPerRound-1 {
		t.Fatalf("batch exceeded cap: %d, %d", len(batch1), len(batch2))
	}
	// Rotation cursor must advance so batch2 tests different nodes from batch1.
	same := true
	if len(batch1) == len(batch2) {
		for i := range batch1 {
			if batch1[i] != batch2[i] {
				same = false
				break
			}
		}
	} else {
		same = false
	}
	if same {
		t.Fatal("large pool rotation did not advance cursor")
	}

	// Stop round must mark stopped cleanly.
	pr.stopRound()
	if snap := pr.snapshot(a.saved); snap.State != "本轮测试已停止" {
		t.Fatalf("expected stopped state, got %q", snap.State)
	}
}

func TestPoolProbeSiteAnomalyAndAllFail(t *testing.T) {
	a := fixture(t)
	id := addList(t, a, "sub", makeYAMLNodes("n", 4))
	p1 := pick{id, "n-001"}

	var primaryFail, crossOK atomic.Bool
	primaryFail.Store(true)
	crossOK.Store(true)
	a.monitorProbe = func(ctx context.Context, _ node) (map[string]int64, error) {
		if options, _ := ctx.Value(probeOptionsKey{}).(probeOptions); !options.unifiedDelay {
			t.Error("candidate probe did not receive the saved probe mode")
		}
		if primaryFail.Load() {
			return nil, errors.New("测试站点未返回 204，请尝试其他节点")
		}
		return map[string]int64{"Millis": 55, "FirstMillis": 120, "UnifiedMillis": 55}, nil
	}
	var requests atomic.Int32
	cross := countingProbe(t, &requests)
	a.crossProbe = func(ctx context.Context, n node) (map[string]int64, error) {
		if crossOK.Load() {
			return cross(ctx, n)
		}
		return nil, errors.New("连接节点 · 连接超时")
	}
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
	}

	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}, UnifiedDelay: true}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()
	pr := live.engine.pool

	// Primary site down, secondary target succeeds -> do NOT cool down nodes, keep current exit!
	pr.runRound(context.Background(), false)
	snap := pr.snapshot(a.saved)
	if snap.Current != p1 || snap.Cooling != 0 || !strings.Contains(snap.State, "检测站点异常") {
		t.Fatalf("unexpected site-anomaly state: %+v", snap)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("cross-check sent %d HTTPS requests, want 1", got)
	}

	// Both primary and secondary fail -> keep current exit, never switch to direct.
	crossOK.Store(false)
	pr.runRound(context.Background(), false)
	snap = pr.snapshot(a.saved)
	if snap.Current != p1 || !strings.Contains(snap.State, "多个节点检测失败，已保留原出口") {
		t.Fatalf("unexpected all-fail state: %+v", snap)
	}

	// Recovery: primary works again -> probes succeed normally.
	primaryFail.Store(false)
	pr.runRound(context.Background(), false)
	snap = pr.snapshot(a.saved)
	if snap.Alive == 0 {
		t.Fatalf("expected recovery after probe site restored, got %+v", snap)
	}
	if snap.CurrentMS != 55 || !snap.UnifiedDelay {
		t.Fatalf("ranking must use the selected unified metric, got %+v", snap)
	}
	if got := api(t, a, "/pool", nil, 200); got["UnifiedDelay"] != true {
		t.Fatal("ranking response omitted the measurement mode", got)
	}
}

func TestPoolDynamicExitRefCountMaxDrainingAndIdleWake(t *testing.T) {
	a := fixture(t)
	var mu sync.Mutex
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	a.nowFunc = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	id := addList(t, a, "sub", makeYAMLNodes("n", 5))
	p1, p2, p3, p4, p5 := pick{id, "n-001"}, pick{id, "n-002"}, pick{id, "n-003"}, pick{id, "n-004"}, pick{id, "n-005"}

	created := map[string]*trackedProxy{}
	var cmu sync.Mutex
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		name := fmt.Sprint(n["name"])
		tp := &trackedProxy{name: name}
		cmu.Lock()
		created[name] = tp
		cmu.Unlock()
		return tp, nil
	}

	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()
	e := live.engine
	pr := e.pool

	// Switch p1 -> p2 (dynamic owned), hold active user on p2.
	if !pr.trySwitch(context.Background(), a.saved, p2, 40, false, "发现更低延迟节点") {
		t.Fatal("switch to p2 failed")
	}
	gotPick, _, rel2 := e.acquireDefault()
	if gotPick != p2 {
		t.Fatalf("expected p2, got %v", gotPick)
	}

	// Switch p2 -> p3 (p2 retires with user=1), hold active user on p3.
	if !pr.trySwitch(context.Background(), a.saved, p3, 30, true, "原出口复测失败") {
		t.Fatal("switch to p3 failed")
	}
	_, _, rel3 := e.acquireDefault()

	// Switch p3 -> p4 (p3 retires, now retired == maxDraining == 2).
	if !pr.trySwitch(context.Background(), a.saved, p4, 25, true, "原出口复测失败") {
		t.Fatal("switch to p4 failed")
	}
	if e.retiredCount() != maxDraining {
		t.Fatalf("expected %d retired exits, got %d", maxDraining, e.retiredCount())
	}

	// Non-urgent latency switch p4 -> p5 MUST be deferred while retired queue is full!
	if pr.trySwitch(context.Background(), a.saved, p5, 10, false, "发现更低延迟节点") {
		t.Fatal("non-urgent switch must defer when retired exits hit maxDraining")
	}
	if pr.currentPick() != p4 {
		t.Fatalf("expected p4 retained, got %v", pr.currentPick())
	}

	// Urgent failover p4 -> p5 evicts oldest retired (p2) and closes it outside lock.
	_, _, rel4 := e.acquireDefault()
	if !pr.trySwitch(context.Background(), a.saved, p5, 20, true, "原出口复测失败") {
		t.Fatal("urgent failover should succeed")
	}
	cmu.Lock()
	p2Closed := created["n-002"].closed.Load()
	p3Closed := created["n-003"].closed.Load()
	cmu.Unlock()
	if p2Closed != 1 || p3Closed != 0 {
		t.Fatalf("expected oldest retired p2 closed once and p3 still open, got p2=%d p3=%d", p2Closed, p3Closed)
	}

	// Releasing remaining users closes retired p3 and p4 exactly once, drops retiredCount to 0.
	rel2()
	rel3()
	rel4()
	if e.retiredCount() != 0 {
		t.Fatalf("expected 0 retired exits after release, got %d", e.retiredCount())
	}
	cmu.Lock()
	if created["n-002"].closed.Load() != 1 || created["n-003"].closed.Load() != 1 || created["n-004"].closed.Load() != 1 {
		t.Fatalf("unexpected close counts: p2=%d p3=%d p4=%d", created["n-002"].closed.Load(), created["n-003"].closed.Load(), created["n-004"].closed.Load())
	}
	cmu.Unlock()

	// Idle timeout check: 31 minutes without default-exit use -> idle >= 30m!
	advance(31 * time.Minute)
	busy, idle := e.defaultIdle()
	if busy != 0 || idle < poolIdleTimeout {
		t.Fatalf("expected idle >= 30m, got busy=%d idle=%v", busy, idle)
	}
	// Failed default-exit dial attempt MUST still reset idle and signal wakeCh!
	select {
	case <-e.wakeCh:
	default:
	}
	_, _, _, _, err = a.connect(context.Background(), live, "192.168.50.9", "github.com", 443)
	if err == nil {
		t.Fatal("expected mock dial error")
	}
	select {
	case <-e.wakeCh:
	default:
		t.Fatal("failed default-exit dial must wake sleeping pool")
	}
	if _, idleAfter := e.defaultIdle(); idleAfter != 0 {
		t.Fatalf("expected idle reset after dial attempt, got %v", idleAfter)
	}
	_ = p1
}

func TestPoolFavoritesConfigSigUpdatesAndRedaction(t *testing.T) {
	a := fixture(t)
	s1 := addList(t, a, "src-a", makeYAMLNodes("alpha", 3))
	s2 := addList(t, a, "src-b", makeYAMLNodes("alpha", 2)) // duplicate node name across sources!

	a1, a2 := pick{s1, "alpha-001"}, pick{s1, "alpha-002"}
	b1 := pick{s2, "alpha-001"}

	// Star a1, a2, b1 and enable favorites-mode multi-node pool.
	for _, p := range []pick{a1, a2, b1} {
		api(t, a, "/favorite", request{Source: p.Source, Policy: policy{Choice: p.Name}}, 200)
	}
	api(t, a, "/plan", request{
		Plan:  &plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "favorites"}},
		Start: &a1,
	}, 200)
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
	}
	a.monitorProbe = func(_ context.Context, _ node) (map[string]int64, error) {
		return map[string]int64{"Millis": 50}, nil
	}
	st := a.saved
	st.Policy = policy{Mode: "community", Builtin: true, Enabled: true, Choice: "alpha-001"}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()

	// Record synthetic samples on both sources (background watch not started so samples are deterministic).
	pr := live.engine.pool
	pr.recordSample(a.saved, a1, 50, true, "", 1, false)
	pr.recordSample(a.saved, a2, 60, true, "", 1, false)
	pr.recordSample(a.saved, b1, 70, true, "", 1, false)

	// Renaming src-b title MUST preserve b1's sample!
	api(t, a, "/edit", request{Source: s2, Title: "src-b-renamed"}, 200)
	pr.mu.Lock()
	b1Kept := pr.entries[b1] != nil && pr.entries[b1].Tested && pr.entries[b1].Millis == 70
	pr.mu.Unlock()
	if !b1Kept {
		t.Fatal("renaming source title cleared pool sample")
	}

	// Updating non-current src-b with changed port on alpha-001 MUST invalidate b1 while keeping a1 & a2!
	updatedS2 := strings.Replace(makeYAMLNodes("alpha", 2), "port: 1081", "port: 2081", 1)
	prev := api(t, a, "/preview", request{Source: s2, YAML: updatedS2}, 200)
	api(t, a, "/import", request{Ticket: prev["Ticket"].(string)}, 200)
	pr = a.current.Load().engine.pool
	pr.mu.Lock()
	b1Cleared := pr.entries[b1] != nil && !pr.entries[b1].Tested
	a1Kept := pr.entries[a1] != nil && pr.entries[a1].Tested && pr.entries[a1].Millis == 50
	pr.mu.Unlock()
	if !b1Cleared || !a1Kept {
		t.Fatalf("expected only changed node sample invalidated: b1Cleared=%v a1Kept=%v", b1Cleared, a1Kept)
	}

	// Removing favorites down to 1 works (degraded state); removing the last favorite MUST fail!
	api(t, a, "/favorite", request{Source: b1.Source, Policy: policy{Choice: b1.Name}}, 200)
	api(t, a, "/favorite", request{Source: a2.Source, Policy: policy{Choice: a2.Name}}, 200)
	api(t, a, "/favorite", request{Source: a1.Source, Policy: policy{Choice: a1.Name}}, 400)

	// Support report must include sanitized auto-pool stats and NEVER leak node names or server addresses.
	reportJSON, _ := json.Marshal(a.support())
	rep := string(reportJSON)
	if !strings.Contains(rep, "多节点延迟优选") || !strings.Contains(rep, "自动优选") {
		t.Fatalf("support report missing auto-pool section: %s", rep)
	}
	for _, secret := range []string{"alpha-001", "node1.example.org", "src-b-renamed"} {
		if strings.Contains(rep, secret) {
			t.Fatalf("support report leaked %q: %s", secret, rep)
		}
	}

	// Reload from disk must restore pool config cleanly without persisting rankings.
	rawDisk, _ := os.ReadFile(a.file)
	if strings.Contains(string(rawDisk), "RoundChecked") || strings.Contains(string(rawDisk), "FailStreak") {
		t.Fatal("rankings must not be written to flash")
	}
}

func TestPoolGlobalProbeGatePreemption(t *testing.T) {
	a := fixture(t)
	id := addList(t, a, "sub", makeYAMLNodes("n", 3))
	p1, p2 := pick{id, "n-001"}, pick{id, "n-002"}

	bgStarted := make(chan struct{}, 1)
	var active, peak atomic.Int32
	a.monitorProbe = func(ctx context.Context, n node) (map[string]int64, error) {
		c := active.Add(1)
		for {
			prev := peak.Load()
			if c <= prev || peak.CompareAndSwap(prev, c) {
				break
			}
		}
		defer active.Add(-1)
		if n["name"] == "n-002" {
			select {
			case bgStarted <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(3 * time.Second):
			}
		}
		return map[string]int64{"Millis": 42}, nil
	}
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
	}

	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()
	pr := live.engine.pool

	bgDone := make(chan bool, 1)
	go func() {
		_, _, canceled, _, _, _ := pr.probeCandidate(context.Background(), p2, false, time.Time{}, true)
		bgDone <- canceled
	}()
	<-bgStarted

	// High-priority manual /probe must preempt background probe without exceeding concurrency 1!
	res := api(t, a, "/probe", request{Source: p1.Source, Policy: policy{Choice: p1.Name}}, 200)
	if res["Millis"].(float64) != 42 {
		t.Fatalf("unexpected manual probe result: %v", res)
	}
	if canceled := <-bgDone; !canceled {
		t.Fatal("expected background probe to be marked canceled (not node failure)")
	}
	if peak.Load() != 1 {
		t.Fatalf("global probe concurrency exceeded 1: peak=%d", peak.Load())
	}
	_ = net.IPv4zero
}

func TestPoolAllCallersFollowSwitchAndSourceUpdateSafety(t *testing.T) {
	a := fixture(t)
	id := addList(t, a, "sub", makeYAMLNodes("node", 4))
	p1, p2, p3, p4 := pick{id, "node-001"}, pick{id, "node-002"}, pick{id, "node-003"}, pick{id, "node-004"}

	adapters := map[string]*trackedProxy{}
	var amu sync.Mutex
	a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
		name := fmt.Sprint(n["name"])
		tp := &trackedProxy{name: name}
		amu.Lock()
		adapters[name] = tp
		amu.Unlock()
		return tp, nil
	}

	st := a.saved
	st.Policy.Enabled = true
	st.Plan = plan{
		Auto:    "fastest",
		Minutes: 3,
		Groups:  map[string]pick{"ai": p3},
		Devices: map[string]pick{"192.168.50.88": p4},
		Pool:    &autoPool{Mode: "picks", Picks: []pick{p1, p2}},
	}
	live, err := a.build(st)
	if err != nil {
		t.Fatal(err)
	}
	a.saved = st
	a.publish(live)
	defer a.shutdown()

	// Switch default exit from p1 -> p2 dynamically.
	if !live.engine.pool.trySwitch(context.Background(), a.saved, p2, 35, false, "发现更低延迟节点") {
		t.Fatal("switch to p2 failed")
	}

	// Default transparent connect follows p2; fixed group uses p3; fixed device uses p4.
	_, _, _, _, _ = a.connect(context.Background(), live, "192.168.50.9", "github.com", 443)
	_, _, _, _, _ = a.connect(context.Background(), live, "192.168.50.9", "chatgpt.com", 443)
	_, _, _, _, _ = a.connect(context.Background(), live, "192.168.50.88", "github.com", 443)

	// Subscription download via default exit must also acquire dynamic exit p2!
	var viaSeen C.ProxyAdapter
	_, err = a.download(context.Background(), source{URL: "https://example.org/sub", Options: downloadOptions{Via: true}}, &usage{}, func(_ context.Context, _ string, d serverDialer, _ *usage) ([]byte, error) {
		viaSeen = d.via
		return []byte(sample), nil
	})
	if err != nil || viaSeen == nil || viaSeen.Name() != "node-002" {
		t.Fatalf("download via default exit did not use switched node-002: err=%v via=%v", err, viaSeen)
	}
	amu.Lock()
	d2, d3, d4 := adapters["node-002"].dials.Load(), adapters["node-003"].dials.Load(), adapters["node-004"].dials.Load()
	amu.Unlock()
	if d2 != 1 || d3 != 1 || d4 != 1 {
		t.Fatalf("unexpected dial counts: default(p2)=%d group(p3)=%d device(p4)=%d", d2, d3, d4)
	}

	// Source update that removes ALL pool candidates must be rejected while preserving saved config!
	srcNow, _ := a.saved.find(id)
	emptyCat, err := parseCatalog([]byte(makeYAMLNodes("other", 2)))
	if err != nil {
		t.Fatal(err)
	}
	badSrc := srcNow
	badSrc.Catalog = emptyCat
	if err := a.commitSource(badSrc, ""); err == nil || !strings.Contains(err.Error(), "候选为空") {
		t.Fatalf("expected empty-pool rejection, got %v", err)
	}
	if a.saved.primary() != p1 {
		t.Fatalf("failed update altered primary: %v", a.saved.primary())
	}

	// Source update that removes startup node p1 while p2 (and fixed p3, p4) remain must promote p2!
	var b strings.Builder
	b.WriteString("proxies:\n")
	for _, i := range []int{2, 3, 4} {
		fmt.Fprintf(&b, "  - {name: node-%03d, type: socks5, server: node%d.example.org, port: %d}\n", i, i, 1080+i)
	}
	catNoP1, err := parseCatalog([]byte(b.String()))
	if err != nil {
		t.Fatal(err)
	}
	okSrc := srcNow
	okSrc.Catalog = catNoP1
	if err := a.commitSource(okSrc, ""); err != nil {
		t.Fatalf("expected promotion when startup node disappeared, got %v", err)
	}
	if a.saved.primary() != p2 {
		t.Fatalf("expected startup promoted to p2, got %v", a.saved.primary())
	}
}

func TestPoolReviewRegressions(t *testing.T) {
	t.Run("remove-active-second-source", func(t *testing.T) {
		a := fixture(t)
		x := addList(t, a, "sub-a", makeYAMLNodes("a", 2))
		y := addList(t, a, "sub-b", makeYAMLNodes("b", 1))
		st := a.saved
		st.Policy.Enabled = true
		st.Favorites = []pick{{x, "a-001"}, {x, "a-002"}, {y, "b-001"}}
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "favorites"}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		if !live.engine.pool.trySwitch(context.Background(), a.saved, st.Favorites[2], 15, false, "发现更低延迟节点") {
			t.Fatal("switch to b-001 failed")
		}
		api(t, a, "/remove", request{Source: y}, 200)
		p, proxy, rel := a.current.Load().engine.acquireDefault()
		defer rel()
		if p.Source == y || proxy.Name() == "b-001" {
			t.Fatalf("removed source still returned by acquireDefault: pick=%v proxy=%s", p, proxy.Name())
		}
		var viaName string
		_, err = a.download(context.Background(), source{URL: "https://example.org/sub", Options: downloadOptions{Via: true}}, &usage{}, func(_ context.Context, _ string, d serverDialer, _ *usage) ([]byte, error) {
			if d.via != nil {
				viaName = d.via.Name()
			}
			return []byte(sample), nil
		})
		if err != nil || viaName == "b-001" || viaName == "" {
			t.Fatalf("download via default used removed source: err=%v via=%q", err, viaName)
		}
	})

	t.Run("stale-port-mid-probe-rejected", func(t *testing.T) {
		a := fixture(t)
		id1 := addList(t, a, "sub", makeYAMLNodes("p", 1))
		id2 := addList(t, a, "sec", makeYAMLNodes("b", 1))
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "picks", Picks: []pick{{id1, "p-001"}, {id2, "b-001"}}}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		var probedPorts []string
		a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "b-001" {
				probedPorts = append(probedPorts, fmt.Sprint(n["port"]))
				if len(probedPorts) == 2 {
					src, _ := a.saved.find(id2)
					cat, err := parseCatalog([]byte(strings.ReplaceAll(makeYAMLNodes("b", 1), "1081", "2025")))
					if err != nil {
						t.Fatal(err)
					}
					src.Catalog = cat
					a.mu.Lock()
					err = a.commitSource(src, "")
					a.mu.Unlock()
					if err != nil {
						t.Fatal(err)
					}
				}
				return map[string]int64{"Millis": 20}, nil
			}
			return map[string]int64{"Millis": 200}, nil
		}
		live.engine.pool.runRound(context.Background(), false)
		if cur := live.engine.pool.currentPick(); cur.Name != "p-001" {
			t.Fatalf("stale probe selected untested new port: current=%v ports=%v", cur, probedPorts)
		}
	})

	t.Run("bounded-failover-and-single-cross-check", func(t *testing.T) {
		a := fixture(t)
		id := addList(t, a, "big", makeYAMLNodes("n", 200))
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		var mainCalls, crossCalls int
		a.monitorProbe = func(context.Context, node) (map[string]int64, error) { mainCalls++; return nil, errors.New("timeout") }
		a.crossProbe = func(context.Context, node) (map[string]int64, error) { crossCalls++; return nil, errors.New("timeout") }
		live.engine.pool.runRound(context.Background(), false)
		if mainCalls > poolFailoverMaxCandidates+2 || crossCalls > 2 {
			t.Fatalf("unbounded failover: main=%d cross=%d", mainCalls, crossCalls)
		}
	})

	t.Run("stop-cancels-publish-and-drains-queue", func(t *testing.T) {
		a := fixture(t)
		id := addList(t, a, "sub", makeYAMLNodes("n", 2))
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-002" {
				return map[string]int64{"Millis": 20}, nil
			}
			return map[string]int64{"Millis": 150}, nil
		}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			api(t, a, "/pool/stop", request{}, 200)
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live.engine.pool.runRound(context.Background(), false)
		if live.engine.pool.currentPick().Name != "n-001" {
			t.Fatal("stop during adapter build did not prevent switch")
		}
	})

	t.Run("identical-refresh-preserves-exit-and-exact-3-round-cooldown", func(t *testing.T) {
		a := fixture(t)
		id := addList(t, a, "sub", makeYAMLNodes("n", 3))
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		pr := live.engine.pool
		if !pr.trySwitch(context.Background(), a.saved, pr.candidates[1], 15, false, "发现更低延迟节点") {
			t.Fatal("switch failed")
		}
		a.mu.Lock()
		err = a.commitSource(a.saved.source, "")
		a.mu.Unlock()
		if err != nil || a.current.Load().engine.pool != pr || pr.currentPick().Name != "n-002" {
			t.Fatalf("identical refresh reset pool or current: err=%v reused=%v cur=%v", err, a.current.Load().engine.pool == pr, pr.currentPick())
		}

		// Verify exact 3-round cooldown: fail on rounds 1, 2, 3 -> skip 4, 5, 6 -> re-probe on round 7.
		var n3Rounds []int64
		a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-003" {
				n3Rounds = append(n3Rounds, pr.round)
				return nil, errors.New("timeout")
			}
			return map[string]int64{"Millis": 90}, nil
		}
		for i := 0; i < 7; i++ {
			pr.runRound(context.Background(), false)
		}
		if len(n3Rounds) != 4 || n3Rounds[0] != 1 || n3Rounds[1] != 2 || n3Rounds[2] != 3 || n3Rounds[3] != 7 {
			t.Fatalf("expected n-003 probed on rounds [1 2 3 7], got %v", n3Rounds)
		}
	})

	t.Run("one-reverify-failure-and-legacy-probe-gate", func(t *testing.T) {
		a := fixture(t)
		id := addList(t, a, "sub", makeYAMLNodes("n", 2))
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		mainCnt := 0
		a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-001" {
				mainCnt++
				if mainCnt == 2 {
					return nil, errors.New("timeout")
				}
				return map[string]int64{"Millis": 160}, nil
			}
			return map[string]int64{"Millis": 50}, nil
		}
		live.engine.pool.runRound(context.Background(), false)
		if live.engine.pool.currentPick().Name != "n-001" {
			t.Fatalf("single re-verify failure should not switch, got %v", live.engine.pool.currentPick())
		}
	})

	t.Run("remove-unfavorite-portchange-during-publication", func(t *testing.T) {
		for _, mode := range []string{"remove", "unfavorite", "portchange"} {
			t.Run(mode, func(t *testing.T) {
				a := fixture(t)
				x := addList(t, a, "sub", makeYAMLNodes("a", 2))
				y := addList(t, a, "other", makeYAMLNodes("b", 1))
				st := a.saved
				st.Policy.Enabled = true
				st.Favorites = []pick{{x, "a-001"}, {x, "a-002"}, {y, "b-001"}}
				st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "favorites"}}
				a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
					return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
				}
				live, err := a.build(st)
				if err != nil {
					t.Fatal(err)
				}
				a.saved = st
				a.publish(live)
				defer a.shutdown()
				pr := live.engine.pool

				var arm atomic.Bool
				reached, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
					if n["name"] == "b-001" {
						return map[string]int64{"Millis": 15}, nil
					}
					return map[string]int64{"Millis": 150}, nil
				}
				var builtB *trackedProxy
				a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
					tp := &trackedProxy{name: fmt.Sprint(n["name"])}
					if n["name"] == "b-001" {
						builtB = tp
						arm.Store(true)
					}
					return tp, nil
				}
				a.nowFunc = func() time.Time {
					if arm.CompareAndSwap(true, false) {
						close(reached)
						<-resume
					}
					return time.Now()
				}
				go func() { defer close(done); pr.runRound(context.Background(), false) }()
				<-reached
				func() {
					defer close(resume)
					switch mode {
					case "remove":
						api(t, a, "/remove", request{Source: y}, 200)
					case "unfavorite":
						api(t, a, "/favorite", request{Source: y, Policy: policy{Choice: "b-001"}}, 200)
					case "portchange":
						src, _ := a.saved.find(y)
						cat, err := parseCatalog([]byte(strings.ReplaceAll(makeYAMLNodes("b", 1), "1081", "2025")))
						if err != nil {
							t.Fatal(err)
						}
						src.Catalog = cat
						a.mu.Lock()
						err = a.commitSource(src, "")
						a.mu.Unlock()
						if err != nil {
							t.Fatal(err)
						}
					}
				}()
				<-done
				p, proxy, rel := a.current.Load().engine.acquireDefault()
				defer rel()
				if p.Source != x || proxy.Name() == "b-001" {
					t.Fatalf("mode=%s published stale/removed exit: pick=%v proxy=%s", mode, p, proxy.Name())
				}
				if builtB != nil && builtB.closed.Load() != 1 {
					t.Fatalf("mode=%s expected stale built adapter closed once, got %d", mode, builtB.closed.Load())
				}
			})
		}
	})

	t.Run("cursor-recovery-rotation-budget-site-anomaly-fullscan-extranode", func(t *testing.T) {
		// 1. 24-node recovery under 30s budget finds recovered node #24.
		a := fixture(t)
		id := addList(t, a, "big24", makeYAMLNodes("n", 24))
		now := time.Unix(1800000000, 0)
		a.nowFunc = func() time.Time { return now }
		a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st := a.saved
		st.Policy.Enabled = true
		st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
		live, err := a.build(st)
		if err != nil {
			t.Fatal(err)
		}
		a.saved = st
		a.publish(live)
		defer a.shutdown()
		pr := live.engine.pool
		fail := func(context.Context, node) (map[string]int64, error) { return nil, errors.New("down") }
		a.monitorProbe, a.crossProbe = fail, fail
		pr.runRound(context.Background(), false)
		pr.runRound(context.Background(), false)
		a.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-024" {
				now = now.Add(50 * time.Millisecond)
				return map[string]int64{"Millis": 50}, nil
			}
			now = now.Add(9 * time.Second)
			return nil, errors.New("down")
		}
		for i := 0; i < 24 && pr.currentPick().Name != "n-024"; i++ {
			now = now.Add(pr.interval)
			pr.runRound(context.Background(), false)
		}
		if pr.currentPick().Name != "n-024" {
			t.Fatalf("failed to recover to n-024, got %v", pr.currentPick())
		}

		// 2. 3 consecutive site-anomaly rounds must keep Cooling == 0.
		a2 := fixture(t)
		id2 := addList(t, a2, "sub4", makeYAMLNodes("n", 4))
		a2.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st2 := a2.saved
		st2.Policy.Enabled = true
		st2.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id2}}
		live2, err := a2.build(st2)
		if err != nil {
			t.Fatal(err)
		}
		a2.saved = st2
		a2.publish(live2)
		defer a2.shutdown()
		a2.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-001" {
				return map[string]int64{"Millis": 80}, nil
			}
			return nil, errors.New("primary site down")
		}
		a2.crossProbe = func(context.Context, node) (map[string]int64, error) { return map[string]int64{"Millis": 80}, nil }
		for i := 0; i < 3; i++ {
			live2.engine.pool.runRound(context.Background(), false)
		}
		if snap := live2.engine.pool.snapshot(a2.saved); snap.Cooling != 0 {
			t.Fatalf("site anomalies put candidates into cooldown: %+v", snap)
		}

		// 3. Adding unrelated non-candidate node preserves active exit and pool instance.
		a3 := fixture(t)
		id3 := addList(t, a3, "sub3", makeYAMLNodes("n", 3))
		a3.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st3 := a3.saved
		st3.Policy.Enabled = true
		st3.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "picks", Picks: []pick{{id3, "n-001"}, {id3, "n-002"}}}}
		live3, err := a3.build(st3)
		if err != nil {
			t.Fatal(err)
		}
		a3.saved = st3
		a3.publish(live3)
		defer a3.shutdown()
		pr3 := live3.engine.pool
		if !pr3.trySwitch(context.Background(), a3.saved, pr3.candidates[1], 15, false, "发现更低延迟节点") {
			t.Fatal("setup switch failed")
		}
		src3 := a3.saved.source
		cat4, err := parseCatalog([]byte(makeYAMLNodes("n", 4)))
		if err != nil {
			t.Fatal(err)
		}
		src3.Catalog = cat4
		a3.mu.Lock()
		err = a3.commitSource(src3, "")
		a3.mu.Unlock()
		if err != nil || a3.current.Load().engine.pool != pr3 || pr3.currentPick().Name != "n-002" {
			t.Fatalf("unrelated extra node reset pool/exit: err=%v reused=%v cur=%v", err, a3.current.Load().engine.pool == pr3, pr3.currentPick())
		}
	})

	t.Run("refresh-all-effective-fields-and-slow-large-queue-idle", func(t *testing.T) {
		// 1. Changing username / password / port / hop-interval / ports must rebuild adapter & clear sample.
		for _, field := range []string{"username", "password", "port", "hop-interval", "ports"} {
			t.Run("field-"+field, func(t *testing.T) {
				a := fixture(t)
				raw := strings.Replace(makeYAMLNodes("n", 2), "port: 1081", "port: 1081, username: sample_a, password: dummy_a", 1)
				changed := map[string]string{
					"username": strings.Replace(raw, "sample_a", "sample_b", 1),
					"password": strings.Replace(raw, "dummy_a", "dummy_b", 1),
					"port":     strings.Replace(raw, "1081", "2081", 1),
				}[field]
				if field == "hop-interval" || field == "ports" {
					raw = strings.Replace(makeYAMLNodes("n", 2), "type: socks5, server: node1.example.org, port: 1081", "type: hysteria2, server: node1.example.org, port: 443, password: demo, ports: 5000-6000, hop-interval: 10", 1)
					if field == "ports" {
						changed = strings.Replace(raw, "5000-6000", "7000-8000", 1)
					} else {
						changed = strings.Replace(raw, "hop-interval: 10", "hop-interval: 30", 1)
					}
				}
				id := addList(t, a, "sub", raw)
				st := a.saved
				st.Policy.Enabled = true
				st.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id}}
				key := st.primary()
				before := fmt.Sprint(st.lookup(key)[field])
				a.monitorProbe = func(ctx context.Context, _ node) (map[string]int64, error) { <-ctx.Done(); return nil, ctx.Err() }
				a.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
					marker := "before"
					if fmt.Sprint(n[field]) != before {
						marker = "after"
					}
					return &trackedProxy{name: marker}, nil
				}
				live, err := a.build(st)
				if err != nil {
					t.Fatal(err)
				}
				a.saved = st
				a.publish(live)
				defer a.shutdown()
				live.engine.pool.recordSample(st, key, 45, true, "", 0, false)
				res := api(t, a, "/preview", request{Source: id, YAML: changed}, 200)
				api(t, a, "/import", request{Ticket: res["Ticket"].(string)}, 200)
				e := a.current.Load().engine
				_, proxy, rel := e.acquireDefault()
				defer rel()
				if proxy.Name() != "after" || e.pool.snapshot(a.saved).CurrentMS == 45 {
					t.Fatalf("field=%s kept obsolete adapter=%s or sample=%d", field, proxy.Name(), e.pool.snapshot(a.saved).CurrentMS)
				}
			})
		}

		// 2. Slow 12-node pool must elect fast node #12 within budget.
		aSlow := fixture(t)
		idSlow := addList(t, aSlow, "sub12", makeYAMLNodes("n", 12))
		nowSlow := time.Unix(1800000000, 0)
		aSlow.nowFunc = func() time.Time { return nowSlow }
		aSlow.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		stSlow := aSlow.saved
		stSlow.Policy.Enabled = true
		stSlow.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: idSlow}}
		liveSlow, err := aSlow.build(stSlow)
		if err != nil {
			t.Fatal(err)
		}
		aSlow.saved = stSlow
		aSlow.publish(liveSlow)
		defer aSlow.shutdown()
		aSlow.monitorProbe = func(context.Context, node) (map[string]int64, error) { return map[string]int64{"Millis": 90}, nil }
		liveSlow.engine.pool.runRound(context.Background(), true)
		aSlow.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-012" {
				nowSlow = nowSlow.Add(15 * time.Millisecond)
				return map[string]int64{"Millis": 15}, nil
			}
			nowSlow = nowSlow.Add(9 * time.Second)
			return map[string]int64{"Millis": 9000}, nil
		}
		for i := 0; i < 30 && liveSlow.engine.pool.currentPick().Name != "n-012"; i++ {
			nowSlow = nowSlow.Add(liveSlow.engine.pool.interval)
			liveSlow.engine.pool.runRound(context.Background(), false)
		}
		if liveSlow.engine.pool.currentPick().Name != "n-012" {
			t.Fatalf("slow election failed to select n-012, got %v", liveSlow.engine.pool.currentPick())
		}

		// 3. Large 24-node pool must rotate past slow top-5 and elect fast node #24.
		aBig := fixture(t)
		idBig := addList(t, aBig, "sub24", makeYAMLNodes("n", 24))
		nowBig := time.Unix(1800000000, 0)
		aBig.nowFunc = func() time.Time { return nowBig }
		aBig.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		stBig := aBig.saved
		stBig.Policy.Enabled = true
		stBig.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: idBig}}
		liveBig, err := aBig.build(stBig)
		if err != nil {
			t.Fatal(err)
		}
		aBig.saved = stBig
		aBig.publish(liveBig)
		defer aBig.shutdown()
		recovered := false
		aBig.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			name := fmt.Sprint(n["name"])
			ms := int64(8000)
			if name <= "n-006" {
				ms = 6100
			}
			if recovered && name == "n-024" {
				ms = 15
			}
			nowBig = nowBig.Add(time.Duration(ms) * time.Millisecond)
			return map[string]int64{"Millis": ms}, nil
		}
		liveBig.engine.pool.runRound(context.Background(), true)
		recovered = true
		for i := 0; i < 24 && liveBig.engine.pool.currentPick().Name != "n-024"; i++ {
			nowBig = nowBig.Add(liveBig.engine.pool.interval)
			liveBig.engine.pool.runRound(context.Background(), false)
		}
		if liveBig.engine.pool.currentPick().Name != "n-024" {
			t.Fatalf("large rotation failed to elect n-024, got %v", liveBig.engine.pool.currentPick())
		}

		// 4. Queued probe waiting past round budget must not start late.
		aQ := fixture(t)
		idQ := addList(t, aQ, "subq", makeYAMLNodes("n", 2))
		aQ.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		stQ := aQ.saved
		stQ.Policy.Enabled = true
		stQ.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: idQ}}
		liveQ, err := aQ.build(stQ)
		if err != nil {
			t.Fatal(err)
		}
		aQ.saved = stQ
		aQ.publish(liveQ)
		defer aQ.shutdown()
		prQ := liveQ.engine.pool
		prQ.budget = 80 * time.Millisecond
		relGate, err := aQ.probeGate.acquire(context.Background(), true, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer relGate()
		timer := time.AfterFunc(160*time.Millisecond, relGate)
		defer timer.Stop()
		probedLate := false
		aQ.monitorProbe = func(context.Context, node) (map[string]int64, error) {
			probedLate = true
			return map[string]int64{"Millis": 10}, nil
		}
		prQ.runRound(context.Background(), false)
		if probedLate {
			t.Fatal("queued probe started after budget expired")
		}

		// 5. Prior completed default-exit use must not trigger a spurious extra idle round.
		aIdle := fixture(t)
		idIdle := addList(t, aIdle, "subi", makeYAMLNodes("n", 2))
		aIdle.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		stIdle := aIdle.saved
		stIdle.Policy.Enabled = true
		stIdle.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: idIdle}}
		liveIdle, err := aIdle.build(stIdle)
		if err != nil {
			t.Fatal(err)
		}
		aIdle.saved = stIdle
		aIdle.publish(liveIdle)
		defer aIdle.shutdown()
		prIdle := liveIdle.engine.pool
		prIdle.idleLimit = 30 * time.Millisecond
		prIdle.interval = 90 * time.Millisecond
		idleCalls := 0
		aIdle.monitorProbe = func(context.Context, node) (map[string]int64, error) {
			idleCalls++
			if idleCalls == 1 {
				_, _, rel := liveIdle.engine.acquireDefault()
				rel()
			}
			return map[string]int64{"Millis": 50}, nil
		}
		ctxIdle, cancelIdle := context.WithTimeout(context.Background(), 260*time.Millisecond)
		defer cancelIdle()
		prIdle.run(ctxIdle)
		if prIdle.round != 1 {
			t.Fatalf("stale wake token caused extra idle round: rounds=%d", prIdle.round)
		}
	})

	t.Run("partial-site-mixed-timeouts-delete-during-scan-cancel-cross", func(t *testing.T) {
		// 1. Dead default exit must still fail over to healthy n-004 even when n-002 reaches secondary site.
		a1 := fixture(t)
		id1 := addList(t, a1, "sub4", makeYAMLNodes("n", 4))
		a1.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st1 := a1.saved
		st1.Policy.Enabled = true
		st1.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id1}}
		live1, err := a1.build(st1)
		if err != nil {
			t.Fatal(err)
		}
		a1.saved = st1
		a1.publish(live1)
		defer a1.shutdown()
		a1.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			return map[string]int64{"Millis": map[string]int64{"n-001": 90, "n-002": 100, "n-003": 110, "n-004": 120}[fmt.Sprint(n["name"])]}, nil
		}
		live1.engine.pool.runRound(context.Background(), true)
		a1.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-004" {
				return map[string]int64{"Millis": 40}, nil
			}
			return nil, errors.New("primary unavailable")
		}
		a1.crossProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-004" || n["name"] == "n-002" {
				return map[string]int64{"Millis": 60}, nil
			}
			return nil, errors.New("secondary unavailable")
		}
		for i := 0; i < 6 && live1.engine.pool.currentPick().Name != "n-004"; i++ {
			live1.engine.pool.runRound(context.Background(), false)
		}
		if live1.engine.pool.currentPick().Name != "n-004" {
			t.Fatalf("dead default kept despite healthy n-004: cur=%v", live1.engine.pool.currentPick())
		}

		// 2. 24-node pool with 30ms winner alongside 10s timeouts must elect n-002 promptly.
		a2 := fixture(t)
		id2 := addList(t, a2, "sub24", makeYAMLNodes("n", 24))
		now2 := time.Unix(1800000000, 0)
		a2.nowFunc = func() time.Time { return now2 }
		a2.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st2 := a2.saved
		st2.Policy.Enabled = true
		st2.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id2}}
		live2, err := a2.build(st2)
		if err != nil {
			t.Fatal(err)
		}
		a2.saved = st2
		a2.publish(live2)
		defer a2.shutdown()
		a2.monitorProbe = func(context.Context, node) (map[string]int64, error) { return map[string]int64{"Millis": 100}, nil }
		live2.engine.pool.runRound(context.Background(), true)
		a2.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			switch n["name"] {
			case "n-001":
				now2 = now2.Add(650 * time.Millisecond)
				return map[string]int64{"Millis": 650}, nil
			case "n-002":
				now2 = now2.Add(30 * time.Millisecond)
				return map[string]int64{"Millis": 30}, nil
			default:
				now2 = now2.Add(10 * time.Second)
				return nil, errors.New("timeout")
			}
		}
		a2.crossProbe = func(context.Context, node) (map[string]int64, error) { return nil, errors.New("down") }
		for i := 0; i < 10 && live2.engine.pool.currentPick().Name != "n-002"; i++ {
			now2 = now2.Add(live2.engine.pool.interval)
			live2.engine.pool.runRound(context.Background(), false)
		}
		p2, proxy2, rel2 := live2.engine.acquireDefault()
		defer rel2()
		if p2.Name != "n-002" || proxy2.Name() != "n-002" {
			t.Fatalf("failed to elect 30ms n-002 alongside timeouts: pick=%v proxy=%s", p2, proxy2.Name())
		}

		// 3. Removing non-current source mid-round must skip queued probes for removed nodes.
		a3 := fixture(t)
		x3 := addList(t, a3, "main", makeYAMLNodes("a", 2))
		y3 := addList(t, a3, "sec", makeYAMLNodes("b", 3))
		st3 := a3.saved
		st3.Policy.Enabled = true
		st3.Favorites = []pick{{x3, "a-001"}, {x3, "a-002"}, {y3, "b-001"}, {y3, "b-002"}, {y3, "b-003"}}
		st3.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "favorites"}}
		a3.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		live3, err := a3.build(st3)
		if err != nil {
			t.Fatal(err)
		}
		a3.saved = st3
		a3.publish(live3)
		defer a3.shutdown()
		removed := false
		var probedRemoved []string
		a3.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			name := fmt.Sprint(n["name"])
			if !removed && name == "a-002" {
				api(t, a3, "/remove", request{Source: y3}, 200)
				removed = true
			} else if removed && strings.HasPrefix(name, "b-") {
				probedRemoved = append(probedRemoved, name)
			}
			return map[string]int64{"Millis": 90}, nil
		}
		live3.engine.pool.runRound(context.Background(), true)
		if len(probedRemoved) > 0 {
			t.Fatalf("probed nodes after source removal: %v", probedRemoved)
		}

		// 4. Stopping during cross-check must discard unconfirmed staged failures without cooldown.
		a4 := fixture(t)
		id4 := addList(t, a4, "sub4c", makeYAMLNodes("n", 4))
		a4.poolBuilder = func(n node, _ C.Dialer) (C.ProxyAdapter, error) {
			return &trackedProxy{name: fmt.Sprint(n["name"])}, nil
		}
		st4 := a4.saved
		st4.Policy.Enabled = true
		st4.Plan = plan{Auto: "fastest", Minutes: 3, Pool: &autoPool{Mode: "source", Source: id4}}
		live4, err := a4.build(st4)
		if err != nil {
			t.Fatal(err)
		}
		a4.saved = st4
		a4.publish(live4)
		defer a4.shutdown()
		a4.monitorProbe = func(context.Context, node) (map[string]int64, error) { return map[string]int64{"Millis": 80}, nil }
		live4.engine.pool.runRound(context.Background(), true)
		a4.monitorProbe = func(_ context.Context, n node) (map[string]int64, error) {
			if n["name"] == "n-001" {
				return map[string]int64{"Millis": 80}, nil
			}
			return nil, errors.New("primary failed")
		}
		a4.crossProbe = func(ctx context.Context, _ node) (map[string]int64, error) {
			api(t, a4, "/pool/stop", request{}, 200)
			return nil, ctx.Err()
		}
		for i := 0; i < 3; i++ {
			live4.engine.pool.runRound(context.Background(), false)
		}
		if snap := live4.engine.pool.snapshot(a4.saved); snap.Cooling > 0 {
			t.Fatalf("stopped cross-check committed cooldowns: %+v", snap)
		}
	})
}
