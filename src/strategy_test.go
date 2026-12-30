package main

import (
	"context"
	C "github.com/metacubex/mihomo/constant"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlanRoundtripAndPrecedence(t *testing.T) {
	a := fixture(t)
	main := addList(t, a, "one", sample)
	other := addList(t, a, "two", sample)
	one, two := pick{main, "test-one"}, pick{other, "test-one"}
	p := plan{Groups: map[string]pick{"google": one, "ai": two, "games": two}, Devices: map[string]pick{"192.168.50.9": {}, "192.168.50.10": one}, Auto: "fallback", Backup: two}
	api(t, a, "/plan", request{Plan: &p}, 200)
	api(t, a, "/favorite", request{Source: other, Policy: policy{Choice: "test-one"}}, 200)
	if a.health() != nil {
		t.Fatal("auto running when paused")
	}
	b := newApp(a.upstream, a.file)
	b.load()
	if len(b.saved.Favorites) != 1 || b.saved.Favorites[0] != two || b.saved.Plan.Backup != two {
		t.Fatal("restore")
	}
	for _, tc := range []struct {
		domain, ip, via, source string
		proxy                   bool
	}{
		{"gemini.google.com", "", "AI 服务", other, true}, {"www.google.com", "", "Google", main, true},
		{"store.steampowered.com", "", "游戏平台", other, true}, {"api.openai.com", "192.168.50.10", "设备规则", main, true},
		{"api.openai.com", "192.168.50.9", "设备规则", "", false}, {"internal.example.com", "192.168.50.10", "域名直连", "", false},
		{"chatgpt.com", "192.168.50.10", "域名直连", "", false}, {"github.com", "", "默认出口", main, true},
	} {
		out := api(t, b, "/check", request{Domain: tc.domain, Client: tc.ip, Policy: policy{Builtin: true, Except: "chatgpt.com"}}, 200)
		if out["Via"] != tc.via || out["Proxy"] != tc.proxy {
			t.Fatal(tc, out)
		}
		if tc.source != "" && out["Target"].(map[string]any)["Source"] != tc.source {
			t.Fatal("wrong source", tc)
		}
	}
	prev := b.current.Load()
	api(t, b, "/remove", request{Source: other}, 400)
	api(t, b, "/preview", request{Source: other, YAML: strings.ReplaceAll(sample, "test-one", "removed")}, 400)
	for _, bad := range []plan{
		{Devices: map[string]pick{"8.8.8.8": {}}}, {Groups: map[string]pick{"ai": {main, "missing"}}},
		{Groups: map[string]pick{"bad": one}}, {Auto: "fallback", Backup: one}, {Auto: "random", Backup: two},
	} {
		api(t, b, "/plan", request{Plan: &bad}, 400)
	}
	if b.current.Load() != prev || len(b.saved.Others) != 1 {
		t.Fatal("failed edits changed live state")
	}
	api(t, b, "/plan", request{Plan: &plan{}}, 200)
	api(t, b, "/remove", request{Source: other}, 200)
	if len(b.saved.Favorites) != 0 {
		t.Fatal("orphan favorites")
	}
}

func TestUnifiedDelaySavedProbes(t *testing.T) {
	a := fixture(t)
	defer a.shutdown()
	id := addList(t, a, "main", sample)
	a.dial.resolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		return nil, context.DeadlineExceeded
	}}
	a.monitorProbe = func(ctx context.Context, _ node) (map[string]int64, error) {
		options, _ := ctx.Value(probeOptionsKey{}).(probeOptions)
		if options.unifiedDelay {
			return map[string]int64{"FirstMillis": 78, "Millis": 12, "UnifiedMillis": 12}, nil
		}
		return map[string]int64{"FirstMillis": 78, "Millis": 78}, nil
	}
	checkProbe := func(a *app, req request, want float64) {
		t.Helper()
		if got := api(t, a, "/probe", req, 200)["Millis"]; got != want {
			t.Fatalf("probe ranked at %v, want %v", got, want)
		}
	}
	checkSupport := func(a *app, want bool) {
		t.Helper()
		if got := api(t, a, "/support", nil, 200)["策略"].(section)["统一延迟"]; got != want {
			t.Fatalf("report unified delay = %v, want %v", got, want)
		}
	}
	req := request{Source: id, Policy: policy{Choice: "test-one"}, Plan: &plan{UnifiedDelay: true}}
	checkProbe(a, req, 78)
	api(t, a, "/plan", request{Plan: &plan{UnifiedDelay: true}}, 200)
	b := newApp(a.upstream, a.file)
	defer b.shutdown()
	b.load()
	b.monitorProbe, b.dial.resolver = a.monitorProbe, a.dial.resolver
	if saved := api(t, b, "/status", nil, 200)["Plan"].(map[string]any); saved["UnifiedDelay"] != true {
		t.Fatal("probe mode did not survive reload", saved)
	}
	req.Plan = &plan{}
	checkProbe(b, req, 12)
	checkSupport(b, true)
	draft := api(t, b, "/preview", request{YAML: sample}, 200)
	checkProbe(b, request{Ticket: draft["Ticket"].(string), Plan: &plan{}, Policy: req.Policy}, 12)
	if diagnosis := api(t, b, "/diagnose", request{}, 200); diagnosis["Millis"] != float64(78) {
		t.Fatal("diagnostic total must remain the first request", diagnosis)
	}

	probe := b.monitorProbe
	var requests atomic.Int32
	b.monitorProbe = countingProbe(t, &requests)
	api(t, b, "/probe", req, 200)
	if got := requests.Swap(0); got != 2 {
		t.Fatalf("unified manual probe sent %d HTTPS requests, want 2", got)
	}
	api(t, b, "/diagnose", request{}, 200)
	if got := requests.Load(); got != 1 {
		t.Errorf("diagnosis sent %d HTTPS requests, want 1", got)
	}

	started, release := make(chan struct{}), make(chan struct{}, 1)
	defer func() { release <- struct{}{} }()
	b.monitorProbe = func(ctx context.Context, n node) (map[string]int64, error) {
		close(started)
		<-release
		return probe(ctx, n)
	}
	stale := make(chan error, 1)
	go func() {
		_, err := b.networkAction(context.Background(), "/probe", req)
		stale <- err
	}()
	<-started
	api(t, b, "/plan", request{Plan: &plan{}}, 200)
	release <- struct{}{}
	if err := <-stale; err == nil || err.Error() != "测试方式已更新，请重新测试" {
		t.Fatalf("expected a mode change error for an in-flight probe, got %v", err)
	}
	b.monitorProbe = probe
	checkProbe(b, req, 78)
	checkSupport(b, false)
}

func TestSwitchSelection(t *testing.T) {
	m, b := pick{"a", "main"}, pick{"b", "standby"}
	for _, tc := range []struct {
		mode string
		prev pick
		x, y int64
		want pick
	}{
		{"fallback", m, -1, 120, b}, {"fallback", b, 500, 50, m}, {"fallback", b, -1, -1, b}, {"fastest", m, 100, 55, m},
		{"fastest", m, 100, 50, b}, {"fastest", b, 99, 110, b}, {"fastest", b, 100, 150, m}, {"fastest", b, 100, -1, m},
	} {
		if got := decide(tc.mode, m, b, tc.prev, tc.x, tc.y); got.Selected != tc.want {
			t.Fatal(tc, got)
		}
	}
}

type recordAdapter struct {
	C.ProxyAdapter
	called string
}

func (r *recordAdapter) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	r.called = m.Host
	return nil, context.Canceled
}
func (r *recordAdapter) Name() string { return "test" }
func TestConnectWithGroupsAndDevice(t *testing.T) {
	a := fixture(t)
	primary, backup := pick{"s", "p"}, pick{"s", "b"}
	p := plan{Groups: map[string]pick{"games": primary, "ai": primary}, Devices: map[string]pick{"192.168.1.8": backup, "192.168.1.7": {}}}
	m, _ := compile(policy{Builtin: true}, p)
	x, y := new(recordAdapter), new(recordAdapter)
	e := &engine{primary: primary, plan: p, matcher: m, adapters: map[pick]C.ProxyAdapter{primary: x, backup: y}}
	e.status.Store(&health{Selected: backup})
	s := &live{engine: e, proxy: x, routes: m.rules}
	a.connect(context.Background(), s, "192.168.1.8", "chatgpt.com", 443)
	if y.called != "chatgpt.com" || x.called != "" {
		t.Fatal("device override")
	}
	a.connect(context.Background(), s, "192.168.1.9", "chatgpt.com", 443)
	if x.called != "chatgpt.com" {
		t.Fatal("group override")
	}
	a.connect(context.Background(), s, "192.168.1.9", "github.com", 443)
	if y.called != "github.com" {
		t.Fatal("backup")
	}
	_, _, _, direct, err := a.connect(context.Background(), s, "192.168.1.7", "127.0.0.1", 443)
	if !direct || err == nil {
		t.Fatal("device direct must not dial private destinations")
	}
}
func TestDisconnectOne(t *testing.T) {
	a := fixture(t)
	first, second := net.Pipe()
	defer first.Close()
	defer second.Close()
	other := false
	addr := net.TCPAddrFromAddrPort(netip.MustParseAddrPort("192.168.1.2:1024"))
	a.meter.start(1, addr, "one.example.com", 443, "alpha", "设备规则", func() { first.Close() })
	a.meter.start(2, addr, "two.example.com", 443, "beta", "默认出口", func() { other = true })
	api(t, a, "/disconnect", request{Connection: 1}, 200)
	second.SetReadDeadline(time.Now().Add(time.Second))
	if _, e := second.Read(make([]byte, 1)); e == nil || other {
		t.Fatal("wrong connection")
	}
	a.meter.finish(1)
	api(t, a, "/disconnect", request{Connection: 1}, 400)
	if other {
		t.Fatal("other closed")
	}
}

// Exercise the scheduler and the live transition without touching a WAN node.
func TestWatchActivationAndPause(t *testing.T) {
	a := fixture(t)
	addList(t, a, "first", sample)
	id := addList(t, a, "second", strings.ReplaceAll(sample, "test-one", "standby"))
	called := make(chan string, 4)
	canceled := make(chan struct{})
	a.monitorProbe = func(ctx context.Context, n node) (map[string]int64, error) {
		if options, _ := ctx.Value(probeOptionsKey{}).(probeOptions); !options.unifiedDelay {
			t.Error("watch did not receive the saved probe mode")
		}
		name := n["name"].(string)
		called <- name
		if name == "test-one" {
			return nil, context.DeadlineExceeded
		}
		context.AfterFunc(ctx, func() { close(canceled) })
		return map[string]int64{"Millis": 55, "UnifiedMillis": 55, "FirstMillis": 120}, nil
	}
	p := plan{Auto: "fallback", Backup: pick{id, "standby"}, UnifiedDelay: true}
	api(t, a, "/plan", request{Plan: &p}, 200)
	if a.health() != nil || len(called) != 0 {
		t.Fatal("probe ran while paused")
	}
	policy := a.saved.Policy
	policy.Enabled = true
	api(t, a, "/save", request{Policy: policy}, 200)
	defer func() { a.current.Load().close() }()
	until := time.Now().Add(2 * time.Second)
	for a.health().Checked == 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if a.health().Selected != p.Backup || a.health().BackupMS != 55 || len(called) != 2 {
		t.Fatal("standby never selected")
	}
	if a.saved.Policy.Choice != "test-one" {
		t.Fatal("overwrote user choice")
	}
	api(t, a, "/pause", request{}, 200)
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("health loop not canceled")
	}
	if a.health() != nil {
		t.Fatal("still active")
	}
}

func TestRestore020(t *testing.T) {
	a := fixture(t)
	legacy := `{"Policy":{"Enabled":true,"Builtin":true,"Choice":"demo"},"ID":"origin","Title":"legacy","URL":"","Catalog":{"Items":[{"type":"socks5","name":"demo","server":"node.example.com","port":1080}]},"Others":[{"ID":"old2","Title":"spare","Catalog":{"Items":[{"type":"socks5","name":"demo","server":"node.example.org","port":1080}]}}]}`
	if e := os.WriteFile(a.file, []byte(legacy), 0600); e != nil {
		t.Fatal(e)
	}
	a.load()
	defer a.current.Load().close()
	if len(a.saved.all()) != 2 || a.saved.primary() != (pick{"origin", "demo"}) || a.current.Load().proxy == nil || a.health() != nil {
		t.Fatal("upgrade changed state")
	}
	if v, _ := os.ReadFile(a.file); string(v) != legacy {
		t.Fatal("upgrade modified data on read")
	}
}
