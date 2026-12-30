package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

const (
	poolBatchLimit            = 6
	poolSmallLimit            = 16
	poolTopK                  = 5
	poolRotateCount           = 6
	poolMaxPerRound           = 12
	poolFailoverMaxCandidates = 12
	poolToleranceMS           = 50
	poolSwitchCooldown        = 5 * time.Minute
	poolIdleTimeout           = 30 * time.Minute
	poolRoundBudget           = 30 * time.Second
	poolFailThreshold         = 3
	poolCooldownRounds        = 3
	poolKeywordMaxBytes       = 512
	crossCheckTargetHost      = "cp.cloudflare.com"
)

var errProbePreempted = errors.New("探测已让位于更高优先级任务")

type autoPool struct {
	Mode    string `json:",omitempty"` // "picks", "favorites", "source"
	Picks   []pick `json:",omitempty"`
	Source  string `json:",omitempty"`
	Include string `json:",omitempty"`
	Exclude string `json:",omitempty"`
}

func (p plan) isPool() bool {
	return p.Auto == "fastest" && p.Pool != nil
}

func splitKeywords(raw string) []string {
	repl := strings.NewReplacer(",", " ", "，", " ", "|", " ", ";", " ", "；", " ", "\n", " ", "\r", " ", "\t", " ")
	var out []string
	seen := make(map[string]bool)
	for _, tok := range strings.Fields(repl.Replace(raw)) {
		k := strings.ToLower(strings.TrimSpace(tok))
		if k == "" || seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, k)
	}
	return out
}

func matchPoolName(name string, include, exclude []string) bool {
	lower := strings.ToLower(name)
	for _, ex := range exclude {
		if strings.Contains(lower, ex) {
			return false
		}
	}
	if len(include) == 0 {
		return true
	}
	for _, inc := range include {
		if strings.Contains(lower, inc) {
			return true
		}
	}
	return false
}

func (s settings) poolCandidates(p plan) []pick {
	if !p.isPool() {
		return nil
	}
	var out []pick
	seen := make(map[pick]bool)
	add := func(v pick) {
		if v.Source == "" || v.Name == "" || seen[v] || s.lookup(v) == nil {
			return
		}
		seen[v] = true
		out = append(out, v)
	}
	switch p.Pool.Mode {
	case "picks":
		for _, v := range p.Pool.Picks {
			add(v)
		}
	case "favorites":
		for _, v := range s.Favorites {
			add(v)
		}
	case "source":
		src, ok := s.find(p.Pool.Source)
		if !ok {
			return nil
		}
		inc := splitKeywords(p.Pool.Include)
		exc := splitKeywords(p.Pool.Exclude)
		for _, item := range src.Catalog.Items {
			name, _ := item["name"].(string)
			if name != "" && matchPoolName(name, inc, exc) {
				add(pick{Source: src.ID, Name: name})
			}
		}
	}
	return out
}

func (s settings) poolUsesSource(p plan, id string) bool {
	if !p.isPool() || id == "" {
		return false
	}
	switch p.Pool.Mode {
	case "source":
		return p.Pool.Source == id
	case "picks":
		for _, v := range p.Pool.Picks {
			if v.Source == id {
				return true
			}
		}
	case "favorites":
		for _, v := range s.Favorites {
			if v.Source == id {
				return true
			}
		}
	}
	return false
}

// nodeConfigSig computes an internal, non-sensitive digest of the complete
// normalized outbound node map actually passed to makeProxy plus the source's
// address family and local pin revision. Any effective parameter change
// (username, password, port, hop-interval, ports, TLS, family, pin, etc.)
// changes the digest, while renaming a source title leaves it unchanged.
func nodeConfigSig(s settings, v pick) string {
	src, ok := s.find(v.Source)
	if !ok {
		return ""
	}
	n := src.get(v.Name)
	if n == nil {
		return ""
	}
	data, err := json.Marshal(n)
	if err != nil {
		return ""
	}
	b := src.Pins[v.Name]
	h := sha256.New()
	fmt.Fprintf(h, "%s|%d|", src.Options.Family, b.Rev)
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// probeGate enforces a global single-flight probe limit across manual probes,
// diagnostics, and background pool checks. High-priority tasks (user actions or
// urgent fault failover) preempt low-priority background pool probes without
// holding the app configuration lock.
type probeGate struct {
	mu          sync.Mutex
	busy        bool
	highWaiting int
	bgCancel    context.CancelFunc
	notify      chan struct{}
}

func newProbeGate() *probeGate {
	return &probeGate{notify: make(chan struct{})}
}

func (g *probeGate) acquire(ctx context.Context, high bool, bgCancel context.CancelFunc) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	g.mu.Lock()
	if high {
		g.highWaiting++
		if g.bgCancel != nil {
			g.bgCancel()
		}
	}
	for {
		if ctx.Err() != nil {
			if high {
				g.highWaiting--
			}
			g.mu.Unlock()
			return nil, ctx.Err()
		}
		if !g.busy && (high || g.highWaiting == 0) {
			g.busy = true
			if high {
				g.highWaiting--
			} else {
				g.bgCancel = bgCancel
			}
			g.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					g.mu.Lock()
					g.busy = false
					g.bgCancel = nil
					close(g.notify)
					g.notify = make(chan struct{})
					g.mu.Unlock()
				})
			}, nil
		}
		wait := g.notify
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			g.mu.Lock()
			if high {
				g.highWaiting--
			}
			g.mu.Unlock()
			return nil, ctx.Err()
		case <-wait:
			g.mu.Lock()
		}
	}
}

func (g *probeGate) cancelBackground() {
	if g == nil {
		return
	}
	g.mu.Lock()
	cancel := g.bgCancel
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// exitRef holds one dynamically managed default exit adapter together with its
// identity and reference count so pick and proxy are always published atomically
// and closed outside locks only after the last active user finishes.
type exitRef struct {
	pick   pick
	proxy  C.ProxyAdapter
	owned  bool
	users  int
	closed bool
}

func (e *engine) now() time.Time {
	if e != nil && e.clock != nil {
		return e.clock()
	}
	return time.Now()
}

func (e *engine) notifyWake() {
	if e == nil || e.wakeCh == nil {
		return
	}
	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
}

func (e *engine) acquireDefault() (pick, C.ProxyAdapter, func()) {
	if e == nil {
		return pick{}, nil, func() {}
	}
	e.slotMu.Lock()
	if e.activeExit != nil && e.activeExit.proxy != nil {
		ref := e.activeExit
		ref.users++
		e.defaultBusy++
		e.lastUse = e.now().UnixNano()
		p, proxy := ref.pick, ref.proxy
		e.slotMu.Unlock()
		e.notifyWake()
		var once sync.Once
		return p, proxy, func() {
			once.Do(func() { e.releaseExit(ref) })
		}
	}
	e.slotMu.Unlock()
	// Fallback for non-pool engines or unit tests constructing &engine{} directly.
	var dst pick
	if h := e.status.Load(); h != nil {
		dst = h.Selected
	}
	if dst == (pick{}) {
		dst = e.primary
	}
	return dst, e.adapters[dst], func() {}
}

func (e *engine) releaseExit(ref *exitRef) {
	if e == nil || ref == nil {
		return
	}
	var toClose C.ProxyAdapter
	e.slotMu.Lock()
	ref.users--
	e.defaultBusy--
	e.lastUse = e.now().UnixNano()
	if ref.users <= 0 && ref.owned && !ref.closed {
		for i, old := range e.retired {
			if old == ref {
				e.retired = slices.Delete(e.retired, i, i+1)
				ref.closed = true
				toClose = ref.proxy
				break
			}
		}
	}
	e.slotMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (e *engine) swapDefault(nextPick pick, nextProxy C.ProxyAdapter, owned bool, nextHealth health, urgent bool) (switched, deferred, evicted bool, toClose []C.ProxyAdapter) {
	e.slotMu.Lock()
	if !urgent && len(e.retired) >= maxDraining {
		e.slotMu.Unlock()
		return false, true, false, nil
	}
	old := e.activeExit
	if old != nil && old.pick == nextPick && old.proxy != nil {
		e.status.Store(&nextHealth)
		e.slotMu.Unlock()
		if owned && nextProxy != nil {
			toClose = append(toClose, nextProxy)
		}
		return false, false, false, toClose
	}
	e.activeExit = &exitRef{pick: nextPick, proxy: nextProxy, owned: owned}
	nextHealth.Selected = nextPick
	if old != nil && old.owned && !old.closed {
		if old.users > 0 {
			e.retired = append(e.retired, old)
			if len(e.retired) > maxDraining {
				evict := e.retired[0]
				e.retired = slices.Delete(e.retired, 0, 1)
				if !evict.closed {
					evict.closed = true
					toClose = append(toClose, evict.proxy)
					evicted = true
				}
			}
		} else {
			old.closed = true
			toClose = append(toClose, old.proxy)
		}
	}
	nextHealth.RetiredExits = len(e.retired)
	e.status.Store(&nextHealth)
	e.slotMu.Unlock()
	return true, false, evicted, toClose
}

func (e *engine) retiredCount() int {
	if e == nil {
		return 0
	}
	e.slotMu.Lock()
	n := len(e.retired)
	e.slotMu.Unlock()
	return n
}

func (e *engine) defaultIdle() (int64, time.Duration) {
	if e == nil {
		return 0, 0
	}
	e.slotMu.Lock()
	busy := e.defaultBusy
	last := e.lastUse
	e.slotMu.Unlock()
	if last == 0 {
		return busy, 0
	}
	d := e.now().Sub(time.Unix(0, last))
	if d < 0 {
		d = 0
	}
	return busy, d
}

func (e *engine) closeDynamic() {
	if e == nil {
		return
	}
	var toClose []C.ProxyAdapter
	e.slotMu.Lock()
	if e.activeExit != nil && e.activeExit.owned && !e.activeExit.closed && e.activeExit.proxy != nil {
		e.activeExit.closed = true
		toClose = append(toClose, e.activeExit.proxy)
	}
	e.activeExit = nil
	for _, ref := range e.retired {
		if ref != nil && ref.owned && !ref.closed && ref.proxy != nil {
			ref.closed = true
			toClose = append(toClose, ref.proxy)
		}
	}
	e.retired = nil
	e.slotMu.Unlock()
	for _, p := range toClose {
		_ = p.Close()
	}
}

type poolEntry struct {
	Pick               pick
	Sig                string
	Millis             int64
	Tested             bool
	OK                 bool
	Checked            int64
	FailStreak         int
	CooldownUntilRound int64
	FailReason         string
	RoundChecked       int64
}

type poolRankRow struct {
	Source       string
	SourceTitle  string
	Name         string
	Current      bool
	Status       string // "current", "ok", "stale", "cooldown", "failed", "untested"
	Millis       int64
	Checked      int64
	FailReason   string `json:",omitempty"`
	CooldownLeft int    `json:",omitempty"`
	Insecure     bool   `json:",omitempty"`
}

type poolSnapshot struct {
	Active           bool
	UnifiedDelay     bool
	Mode             string
	State            string
	Probing          bool
	Total            int
	Tested           int
	Alive            int
	Cooling          int
	Current          pick
	CurrentMS        int64
	Checked          int64
	LastSwitchAt     int64
	LastSwitchReason string
	RetiredExits     int
	Rows             []poolRankRow
}

type poolRunner struct {
	app       *app
	eng       *engine
	idleLimit time.Duration
	cooldown  time.Duration
	budget    time.Duration
	interval  time.Duration

	mu                  sync.Mutex
	candidates          []pick
	entries             map[pick]*poolEntry
	round               int64
	rotCursor           int
	initialDone         bool
	probing             bool
	fullScan            bool
	stopped             bool
	backoffWait         bool
	sleeping            bool
	stateText           string
	lastSwitchAt        int64
	lastSwitchReason    string
	lastSwitchLatencyAt time.Time
	pendingCand         pick
	pendingSig          string
	evictedCount        int64
	scanCancel          context.CancelFunc
	scanReq             chan bool
}

func newPoolRunner(a *app, e *engine, s settings) *poolRunner {
	mins := s.Plan.Minutes
	if mins == 0 {
		mins = 3
	}
	idle := a.poolIdleTimeout
	if idle <= 0 {
		idle = poolIdleTimeout
	}
	cd := a.poolSwitchCooldown
	if cd <= 0 {
		cd = poolSwitchCooldown
	}
	budget := a.poolRoundBudget
	if budget <= 0 {
		budget = poolRoundBudget
	}
	pr := &poolRunner{
		app:       a,
		eng:       e,
		idleLimit: idle,
		cooldown:  cd,
		budget:    budget,
		interval:  time.Duration(mins) * time.Minute,
		entries:   make(map[pick]*poolEntry),
		stateText: "正在首次检测",
		scanReq:   make(chan bool, 1),
	}
	pr.syncLocked(s)
	return pr
}

func (pr *poolRunner) now() time.Time {
	return pr.app.now()
}

func (pr *poolRunner) sync(s settings) {
	pr.mu.Lock()
	pr.syncLocked(s)
	cur := pr.currentPick()
	fallbackNeeded := len(pr.candidates) > 0 && !slices.Contains(pr.candidates, cur)
	if fallbackNeeded {
		cur = s.primary()
		if !slices.Contains(pr.candidates, cur) {
			cur = pr.candidates[0]
		}
	}
	h := pr.buildHealthLocked(cur)
	pr.mu.Unlock()
	if fallbackNeeded && pr.eng.adapters[cur] != nil {
		_, _, _, toClose := pr.eng.swapDefault(cur, pr.eng.adapters[cur], false, h, true)
		for _, p := range toClose {
			_ = p.Close()
		}
		return
	}
	pr.eng.status.Store(&h)
}

func (pr *poolRunner) syncLocked(s settings) {
	list := s.poolCandidates(s.Plan)
	nextEntries := make(map[pick]*poolEntry, len(list))
	for _, v := range list {
		sig := nodeConfigSig(s, v)
		if old, ok := pr.entries[v]; ok && old.Sig == sig {
			nextEntries[v] = old
		} else {
			nextEntries[v] = &poolEntry{Pick: v, Sig: sig, Millis: -1}
		}
	}
	pr.candidates = list
	pr.entries = nextEntries
	if pr.rotCursor >= len(list) {
		pr.rotCursor = 0
	}
	if len(list) <= 1 {
		pr.stateText = "仅剩一个可用候选，暂时无法优选"
	} else {
		untested := 0
		for _, v := range list {
			if !pr.entries[v].Tested {
				untested++
			}
		}
		if untested == 0 {
			pr.initialDone = true
		} else if !pr.probing && !pr.stopped && !pr.sleeping && pr.round == 0 {
			pr.stateText = "正在首次检测"
		}
	}
}

func (pr *poolRunner) currentPick() pick {
	pr.eng.slotMu.Lock()
	if pr.eng.activeExit != nil {
		p := pr.eng.activeExit.pick
		pr.eng.slotMu.Unlock()
		return p
	}
	pr.eng.slotMu.Unlock()
	if h := pr.eng.status.Load(); h != nil && h.Selected != (pick{}) {
		return h.Selected
	}
	return pr.eng.primary
}

func (pr *poolRunner) isStaleLocked(ent *poolEntry) bool {
	if ent == nil || !ent.Tested || !ent.OK {
		return false
	}
	if pr.round-ent.RoundChecked > 2 {
		return true
	}
	if ent.Checked > 0 && pr.now().Unix()-ent.Checked > int64(2*pr.interval/time.Second)+60 {
		return true
	}
	return false
}

func (pr *poolRunner) cooldownRemainingLocked(ent *poolEntry) int {
	if ent == nil || ent.CooldownUntilRound <= pr.round {
		return 0
	}
	return int(ent.CooldownUntilRound - pr.round)
}

func (pr *poolRunner) buildHealthLocked(cur pick) health {
	tested, alive, cooling := 0, 0, 0
	var curMS int64 = -1
	var latest int64
	for _, v := range pr.candidates {
		ent := pr.entries[v]
		if ent == nil {
			continue
		}
		if ent.Tested {
			tested++
			if ent.Checked > latest {
				latest = ent.Checked
			}
		}
		if ent.OK && !pr.isStaleLocked(ent) {
			alive++
		}
		if pr.cooldownRemainingLocked(ent) > 0 {
			cooling++
		}
		if v == cur && ent.Tested && ent.OK {
			curMS = ent.Millis
		}
	}
	reason := pr.stateText
	if reason == "" {
		if !pr.initialDone && len(pr.candidates) > 1 {
			reason = "已测节点中优选"
		} else {
			reason = "延迟优选"
		}
	}
	mode := ""
	if pr.eng.plan.Pool != nil {
		mode = pr.eng.plan.Pool.Mode
	}
	return health{
		Selected:         cur,
		Checked:          latest,
		PrimaryMS:        curMS,
		BackupMS:         -1,
		Reason:           reason,
		PoolMode:         mode,
		PoolTotal:        len(pr.candidates),
		PoolTested:       tested,
		PoolAlive:        alive,
		PoolCooling:      cooling,
		PoolState:        pr.stateText,
		Probing:          pr.probing,
		InitialDone:      pr.initialDone,
		LastSwitchAt:     pr.lastSwitchAt,
		LastSwitchReason: pr.lastSwitchReason,
		RetiredExits:     pr.eng.retiredCount(),
	}
}

func (pr *poolRunner) publishHealth() {
	pr.mu.Lock()
	h := pr.buildHealthLocked(pr.currentPick())
	pr.mu.Unlock()
	pr.eng.status.Store(&h)
}

func (pr *poolRunner) requestScan(full bool) {
	pr.mu.Lock()
	pr.stopped = false
	pr.backoffWait = false
	pr.sleeping = false
	if full {
		pr.fullScan = true
	}
	// Replace any stale queued request so the newest intent wins without stacking.
	for {
		select {
		case <-pr.scanReq:
		default:
			goto queued
		}
	}
queued:
	select {
	case pr.scanReq <- full:
	default:
	}
	pr.mu.Unlock()
	pr.eng.notifyWake()
}

func (pr *poolRunner) stopRound() {
	pr.mu.Lock()
	pr.stopped = true
	pr.backoffWait = true
	pr.fullScan = false
	cancel := pr.scanCancel
	// Drain any queued scan requests so stopping never immediately restarts.
	for {
		select {
		case <-pr.scanReq:
		default:
			goto drained
		}
	}
drained:
	pr.stateText = "本轮测试已停止"
	h := pr.buildHealthLocked(pr.currentPick())
	pr.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	pr.eng.status.Store(&h)
}

func (pr *poolRunner) snapshot(s settings) poolSnapshot {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	cur := pr.currentPick()
	h := pr.buildHealthLocked(cur)
	rows := make([]poolRankRow, 0, len(pr.candidates))
	for _, v := range pr.candidates {
		ent := pr.entries[v]
		src, _ := s.find(v.Source)
		raw := src.rawNode(v.Name)
		insecure := raw != nil && src.nodeInsecure(v.Name, tlsNode(raw))
		row := poolRankRow{
			Source:      v.Source,
			SourceTitle: src.Title,
			Name:        v.Name,
			Current:     v == cur,
			Millis:      -1,
			Insecure:    insecure,
		}
		if ent == nil || !ent.Tested {
			row.Status = "untested"
		} else {
			row.Checked = ent.Checked
			row.FailReason = ent.FailReason
			row.CooldownLeft = pr.cooldownRemainingLocked(ent)
			switch {
			case v == cur && ent.OK:
				row.Status = "current"
				row.Millis = ent.Millis
			case ent.OK && pr.isStaleLocked(ent):
				row.Status = "stale"
				row.Millis = ent.Millis
			case ent.OK:
				row.Status = "ok"
				row.Millis = ent.Millis
			case row.CooldownLeft > 0:
				row.Status = "cooldown"
			default:
				row.Status = "failed"
			}
		}
		rows = append(rows, row)
	}
	rankOrder := map[string]int{"current": 0, "ok": 1, "stale": 2, "untested": 3, "failed": 4, "cooldown": 5}
	sort.SliceStable(rows, func(i, j int) bool {
		oi, oj := rankOrder[rows[i].Status], rankOrder[rows[j].Status]
		if oi != oj {
			return oi < oj
		}
		if rows[i].Millis >= 0 && rows[j].Millis >= 0 && rows[i].Millis != rows[j].Millis {
			return rows[i].Millis < rows[j].Millis
		}
		return rows[i].Name < rows[j].Name
	})
	return poolSnapshot{
		Active:           true,
		UnifiedDelay:     pr.eng.plan.UnifiedDelay,
		Mode:             h.PoolMode,
		State:            h.PoolState,
		Probing:          h.Probing,
		Total:            h.PoolTotal,
		Tested:           h.PoolTested,
		Alive:            h.PoolAlive,
		Cooling:          h.PoolCooling,
		Current:          h.Selected,
		CurrentMS:        h.PrimaryMS,
		Checked:          h.Checked,
		LastSwitchAt:     h.LastSwitchAt,
		LastSwitchReason: h.LastSwitchReason,
		RetiredExits:     h.RetiredExits,
		Rows:             rows,
	}
}

func (pr *poolRunner) stillValid(serial int64, cand pick) (settings, bool) {
	pr.app.mu.Lock()
	defer pr.app.mu.Unlock()
	if pr.app.stopping || pr.app.current.Load() == nil || pr.app.current.Load().engine != pr.eng {
		return settings{}, false
	}
	if !pr.app.saved.Policy.Enabled && !pr.app.saved.Manual.Enabled {
		return settings{}, false
	}
	if serial != 0 && pr.app.serial.Load() != serial {
		// Allow non-structural serial changes (e.g. unrelated source rename) only
		// when cand is still in the resolved pool with the same config signature.
		list := pr.app.saved.poolCandidates(pr.app.saved.Plan)
		if !slices.Contains(list, cand) {
			return settings{}, false
		}
		return pr.app.saved, true
	}
	if cand != (pick{}) {
		list := pr.app.saved.poolCandidates(pr.app.saved.Plan)
		if !slices.Contains(list, cand) {
			return settings{}, false
		}
	}
	return pr.app.saved, true
}

type crossResult struct {
	canceled   bool
	curOK      bool
	anyOtherOK bool
}

func (pr *poolRunner) isStopped() bool {
	pr.mu.Lock()
	s := pr.stopped
	pr.mu.Unlock()
	return s
}

func (pr *poolRunner) probeCandidate(ctx context.Context, p pick, urgent bool, deadline time.Time, fullScan bool) (ms int64, ok bool, canceled bool, skipped bool, failReason string, sig string) {
	if !fullScan && !deadline.IsZero() && !pr.now().Before(deadline) {
		return -1, false, true, false, "", ""
	}
	if ctx.Err() != nil || pr.isStopped() {
		return -1, false, true, false, "", ""
	}
	if _, valid := pr.stillValid(0, p); !valid {
		return -1, false, false, true, "", ""
	}
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var bgCancel context.CancelFunc
	if !urgent {
		bgCancel = cancel
	}
	waitCtx := probeCtx
	var waitCancel context.CancelFunc
	if !fullScan && !deadline.IsZero() {
		rem := deadline.Sub(pr.now())
		if rem <= 0 {
			return -1, false, true, false, "", ""
		}
		waitCtx, waitCancel = context.WithTimeout(probeCtx, rem)
	}
	release, err := pr.app.probeGate.acquire(waitCtx, urgent, bgCancel)
	if waitCancel != nil {
		waitCancel()
	}
	if err != nil {
		return -1, false, true, false, "", ""
	}
	defer release()
	if ctx.Err() != nil || pr.isStopped() || (!fullScan && !deadline.IsZero() && !pr.now().Before(deadline)) {
		return -1, false, true, false, "", ""
	}
	// Re-validate live candidate membership and fetch fresh node config after acquiring the gate.
	curS, valid := pr.stillValid(0, p)
	if !valid {
		return -1, false, false, true, "", ""
	}
	n := curS.lookup(p)
	if n == nil {
		return -1, false, false, true, "", ""
	}
	sig = nodeConfigSig(curS, p)
	res, err := pr.app.monitorProbe(curS.probeContext(probeCtx, p), n)
	if err != nil {
		if ctx.Err() != nil || probeCtx.Err() != nil || pr.isStopped() || errors.Is(err, context.Canceled) {
			return -1, false, true, false, "", sig
		}
		return -1, false, false, false, failureLabel(err), sig
	}
	return res["Millis"], true, false, false, "", sig
}

func (pr *poolRunner) crossCheckSite(ctx context.Context, cur pick, failed []pick, deadline time.Time, fullScan bool) crossResult {
	var out crossResult
	if pr.app.crossProbe == nil {
		return out
	}
	// Order so current exit (when in failed) is checked first, followed by one other failed candidate.
	var targets []pick
	if slices.Contains(failed, cur) {
		targets = append(targets, cur)
	}
	for _, p := range failed {
		if p != cur {
			targets = append(targets, p)
		}
	}
	tested := 0
	for _, p := range targets {
		if tested >= 2 {
			break
		}
		if ctx.Err() != nil || pr.isStopped() {
			out.canceled = true
			return out
		}
		if !fullScan && !pr.now().Before(deadline) {
			break
		}
		if _, valid := pr.stillValid(0, p); !valid {
			continue
		}
		waitCtx := ctx
		var waitCancel context.CancelFunc
		if !fullScan && !deadline.IsZero() {
			rem := deadline.Sub(pr.now())
			if rem <= 0 {
				break
			}
			waitCtx, waitCancel = context.WithTimeout(ctx, rem)
		}
		release, err := pr.app.probeGate.acquire(waitCtx, true, nil)
		if waitCancel != nil {
			waitCancel()
		}
		if err != nil {
			if ctx.Err() != nil || pr.isStopped() {
				out.canceled = true
			}
			return out
		}
		if ctx.Err() != nil || pr.isStopped() {
			release()
			out.canceled = true
			return out
		}
		if !fullScan && !pr.now().Before(deadline) {
			release()
			break
		}
		curS, valid := pr.stillValid(0, p)
		if !valid {
			release()
			continue
		}
		n := curS.lookup(p)
		if n == nil {
			release()
			continue
		}
		_, err = pr.app.crossProbe(curS.familyContext(ctx, p), n)
		release()
		if ctx.Err() != nil || pr.isStopped() || errors.Is(err, context.Canceled) {
			out.canceled = true
			return out
		}
		tested++
		if err == nil {
			if p == cur {
				out.curOK = true
			} else {
				out.anyOtherOK = true
			}
			return out
		}
	}
	return out
}

func livePoolAdaptersUnchanged(oldS, newS settings, cands []pick, activeExit pick) bool {
	if oldS.primary() != newS.primary() {
		return false
	}
	if oldSig := nodeConfigSig(oldS, oldS.primary()); oldSig == "" || oldSig != nodeConfigSig(newS, newS.primary()) {
		return false
	}
	for v := range oldS.Plan.targets() {
		if oldSig := nodeConfigSig(oldS, v); oldSig == "" || oldSig != nodeConfigSig(newS, v) {
			return false
		}
	}
	if activeExit != (pick{}) {
		if !slices.Contains(cands, activeExit) {
			return false
		}
		if oldSig := nodeConfigSig(oldS, activeExit); oldSig == "" || oldSig != nodeConfigSig(newS, activeExit) {
			return false
		}
	}
	return true
}

func (pr *poolRunner) advanceCursorAfter(v pick) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	n := len(pr.candidates)
	if n == 0 {
		return
	}
	if idx := slices.Index(pr.candidates, v); idx >= 0 {
		pr.rotCursor = (idx + 1) % n
	}
}

func (pr *poolRunner) trySwitch(ctx context.Context, s settings, cand pick, candMS int64, urgent bool, reason string) bool {
	return pr.trySwitchWithSig(ctx, cand, nodeConfigSig(s, cand), candMS, urgent, reason, 0)
}

func (pr *poolRunner) trySwitchWithSig(ctx context.Context, cand pick, expectedSig string, candMS int64, urgent bool, reason string, roundID int64) bool {
	if ctx.Err() != nil || expectedSig == "" {
		return false
	}
	curS, ok := pr.stillValid(0, cand)
	if !ok || nodeConfigSig(curS, cand) != expectedSig {
		return false
	}
	pr.mu.Lock()
	stopped := pr.stopped || (roundID != 0 && pr.round != roundID)
	pr.mu.Unlock()
	if stopped {
		return false
	}

	var proxy C.ProxyAdapter
	owned := false
	if existing := pr.eng.adapters[cand]; existing != nil {
		proxy = existing
	} else {
		n := curS.lookup(cand)
		if n == nil {
			return false
		}
		d := pr.app.dial
		if src, ok := curS.find(cand.Source); ok {
			d.family = src.Options.Family
		}
		var err error
		proxy, err = pr.app.buildPoolAdapter(n, d)
		if err != nil {
			pr.app.events.record(warnEvent, "自动切换", "新出口构造失败，保留原出口")
			return false
		}
		owned = true
	}

	now := pr.now()

	// Atomic final validation and publication under strict lock order: a.mu -> pr.mu -> eng.slotMu.
	// All adapter closures happen strictly outside every lock.
	var toClose []C.ProxyAdapter
	var old pick
	var switched, deferred, evicted bool

	pr.app.mu.Lock()
	live := pr.app.current.Load()
	valid := ctx.Err() == nil &&
		!pr.app.stopping &&
		live != nil && live.engine == pr.eng &&
		(pr.app.saved.Policy.Enabled || pr.app.saved.Manual.Enabled) &&
		slices.Contains(pr.app.saved.poolCandidates(pr.app.saved.Plan), cand) &&
		nodeConfigSig(pr.app.saved, cand) == expectedSig
	if !valid {
		pr.app.mu.Unlock()
		if owned {
			_ = proxy.Close()
		}
		return false
	}

	pr.mu.Lock()
	ent := pr.entries[cand]
	if ctx.Err() != nil || pr.stopped || (roundID != 0 && pr.round != roundID) || ent == nil || ent.Sig != expectedSig {
		pr.mu.Unlock()
		pr.app.mu.Unlock()
		if owned {
			_ = proxy.Close()
		}
		return false
	}
	old = pr.currentPick()
	tentative := pr.buildHealthLocked(cand)
	tentative.PrimaryMS = candMS
	tentative.LastSwitchAt = now.Unix()
	tentative.LastSwitchReason = reason
	if !pr.initialDone && len(pr.candidates) > 1 {
		tentative.PoolState = "已测节点中优选"
		tentative.Reason = "已测节点中优选"
	} else {
		tentative.PoolState = "已就绪"
		tentative.Reason = "已就绪"
	}
	switched, deferred, evicted, toClose = pr.eng.swapDefault(cand, proxy, owned, tentative, urgent)
	if deferred {
		pr.mu.Unlock()
		pr.app.mu.Unlock()
		if owned {
			_ = proxy.Close()
		}
		for _, p := range toClose {
			_ = p.Close()
		}
		pr.app.events.record(infoEvent, "自动切换", "旧出口待回收达上限，已延后普通优选")
		return false
	}
	if !switched {
		pr.mu.Unlock()
		pr.app.mu.Unlock()
		for _, p := range toClose {
			_ = p.Close()
		}
		return false
	}
	ent.Tested = true
	ent.OK = true
	ent.Millis = candMS
	ent.Checked = now.Unix()
	ent.FailStreak = 0
	ent.CooldownUntilRound = 0
	ent.FailReason = ""
	ent.RoundChecked = pr.round
	pr.lastSwitchAt = now.Unix()
	pr.lastSwitchReason = reason
	if !urgent {
		pr.lastSwitchLatencyAt = now
	}
	if !pr.initialDone && len(pr.candidates) > 1 {
		pr.stateText = "已测节点中优选"
	} else {
		pr.stateText = "已就绪"
	}
	if evicted {
		pr.evictedCount++
	}
	finalHealth := pr.buildHealthLocked(cand)
	pr.eng.status.Store(&finalHealth)
	pr.mu.Unlock()
	pr.app.mu.Unlock()

	for _, p := range toClose {
		_ = p.Close()
	}
	if evicted {
		pr.app.events.record(warnEvent, "自动切换", "紧急切换已回收最早旧出口，已有长连接可能中断")
	}
	pr.app.events.poolSwitched(old, cand, reason)
	return true
}

func (pr *poolRunner) recordSample(s settings, p pick, ms int64, ok bool, failReason string, round int64, penalize bool) {
	pr.recordSampleWithSig(nodeConfigSig(s, p), p, ms, ok, failReason, round, penalize)
}

func (pr *poolRunner) recordSampleWithSig(sig string, p pick, ms int64, ok bool, failReason string, round int64, penalize bool) {
	if sig == "" {
		return
	}
	now := pr.now().Unix()
	pr.mu.Lock()
	defer pr.mu.Unlock()
	ent, exists := pr.entries[p]
	if !exists || ent.Sig != sig {
		return
	}
	ent.Tested = true
	ent.Checked = now
	ent.RoundChecked = round
	if ok {
		ent.OK = true
		ent.Millis = ms
		ent.FailStreak = 0
		ent.CooldownUntilRound = 0
		ent.FailReason = ""
		return
	}
	ent.OK = false
	ent.Millis = -1
	ent.FailReason = failReason
	if penalize && p != pr.currentPick() {
		ent.FailStreak++
		if ent.FailStreak >= poolFailThreshold {
			ent.CooldownUntilRound = round + poolCooldownRounds
		}
	}
}

func (pr *poolRunner) runRound(parent context.Context, fullScan bool) {
	pr.app.mu.Lock()
	if pr.app.stopping || pr.app.current.Load() == nil || pr.app.current.Load().engine != pr.eng {
		pr.app.mu.Unlock()
		return
	}
	s := pr.app.saved
	pr.app.mu.Unlock()

	roundCtx, cancel := context.WithCancel(parent)
	pr.mu.Lock()
	pr.syncLocked(s)
	pr.round++
	round := pr.round
	pr.probing = true
	pr.stopped = false
	pr.backoffWait = false
	pr.sleeping = false
	pr.scanCancel = cancel
	if len(pr.candidates) <= 1 {
		pr.stateText = "仅剩一个可用候选，暂时无法优选"
	} else if !pr.initialDone || fullScan {
		pr.stateText = "正在首次检测"
	} else {
		pr.stateText = "巡检中"
	}
	candidates := slices.Clone(pr.candidates)
	cur := pr.currentPick()
	if !slices.Contains(candidates, cur) && len(candidates) > 0 {
		cur = candidates[0]
	}
	pr.mu.Unlock()
	pr.publishHealth()

	defer func() {
		cancel()
		pr.mu.Lock()
		pr.probing = false
		pr.fullScan = false
		pr.scanCancel = nil
		if len(pr.candidates) <= 1 {
			pr.stateText = "仅剩一个可用候选，暂时无法优选"
		} else if pr.stopped {
			pr.stateText = "本轮测试已停止"
		} else if strings.Contains(pr.stateText, "保留原出口") {
			// Preserve failure/site-anomaly warning message for UI and diagnostics.
		} else if !pr.initialDone {
			pr.stateText = "已测节点中优选"
		} else {
			pr.stateText = "已就绪"
		}
		pr.mu.Unlock()
		pr.publishHealth()
	}()

	if len(candidates) == 0 {
		return
	}

	deadline := pr.now().Add(pr.budget)
	budgetExceeded := func() bool {
		return !fullScan && !pr.now().Before(deadline)
	}
	crossChecked := false
	type pendingFail struct {
		p      pick
		sig    string
		reason string
	}
	flushFails := func(list []pendingFail) {
		for _, f := range list {
			pr.recordSampleWithSig(f.sig, f.p, -1, false, f.reason, round, true)
		}
	}
	alreadyProbed := map[pick]bool{cur: true}

	// Step 1: Always probe current exit first.
	curMS, curOK, canceled, curSkipped, curErr, curSig := pr.probeCandidate(roundCtx, cur, false, deadline, fullScan)
	if canceled || curSkipped {
		return
	}
	if !curOK {
		if budgetExceeded() {
			return
		}
		// Immediate 2nd verification of current exit (high priority).
		curMS2, curOK2, canceled2, curSkipped2, curErr2, curSig2 := pr.probeCandidate(roundCtx, cur, true, deadline, fullScan)
		if canceled2 || curSkipped2 {
			return
		}
		if curSig2 != "" {
			curSig = curSig2
		}
		if curOK2 {
			curMS, curOK = curMS2, true
			pr.recordSampleWithSig(curSig, cur, curMS, true, "", round, false)
		} else {
			pr.recordSampleWithSig(curSig, cur, -1, false, curErr2, round, false)
			if len(candidates) <= 1 {
				return
			}
			// Bounded urgent failover: prioritize recently fresh fastest, then rotating untested/others.
			// Cursor advances ONLY for candidates actually attempted.
			failoverLimit := poolFailoverMaxCandidates
			if fullScan {
				failoverLimit = len(candidates)
			}
			failoverOrder := pr.failoverOrder(cur, failoverLimit)
			failedList := []pick{cur}
			var stagedFails []pendingFail
			recovered := false
			partialSite := false
			for _, cand := range failoverOrder {
				if roundCtx.Err() != nil || pr.isStopped() || budgetExceeded() {
					break
				}
				alreadyProbed[cand] = true
				ms, ok, cxl, skp, ferr, candSig := pr.probeCandidate(roundCtx, cand, true, deadline, fullScan)
				if cxl {
					return
				}
				if skp {
					continue
				}
				pr.advanceCursorAfter(cand)
				if ok {
					if !partialSite {
						flushFails(stagedFails)
						stagedFails = nil
					}
					pr.recordSampleWithSig(candSig, cand, ms, true, "", round, false)
					if pr.trySwitchWithSig(roundCtx, cand, candSig, ms, true, "原出口复测失败", round) {
						if !fullScan {
							return
						}
						cur, curSig, curMS, curOK = cand, candSig, ms, true
						recovered = true
						break
					}
					return
				}
				failedList = append(failedList, cand)
				stagedFails = append(stagedFails, pendingFail{cand, candSig, ferr})
				if len(failedList) >= 3 && !crossChecked {
					crossChecked = true
					cr := pr.crossCheckSite(roundCtx, cur, failedList, deadline, fullScan)
					if cr.canceled {
						return
					}
					if cr.curOK {
						// Current exit still reaches secondary target -> genuine primary-site outage;
						// discard staged candidate failures and keep current exit with backoff.
						pr.mu.Lock()
						pr.backoffWait = true
						pr.stateText = "检测站点异常，已保留原出口"
						pr.mu.Unlock()
						pr.app.events.record(warnEvent, "自动检测", "主测速站异常，已保留原出口")
						return
					}
					if cr.anyOtherOK {
						// Current exit failed BOTH primary and secondary (dead), while another candidate
						// reached secondary: keep probing remaining candidates in budget without cooling them down!
						partialSite = true
						stagedFails = nil
						pr.app.events.record(warnEvent, "自动检测", "主测速站局部异常，继续寻找可用出口")
					} else {
						flushFails(stagedFails)
						stagedFails = nil
					}
				} else if crossChecked && !partialSite {
					flushFails(stagedFails)
					stagedFails = nil
				}
			}
			if !recovered {
				if roundCtx.Err() != nil || pr.isStopped() {
					return
				}
				if !partialSite {
					flushFails(stagedFails)
				}
				pr.mu.Lock()
				pr.backoffWait = true
				if partialSite {
					pr.stateText = "检测站点异常，已保留原出口"
				} else {
					pr.stateText = "多个节点检测失败，已保留原出口"
				}
				pr.mu.Unlock()
				if !partialSite {
					pr.app.events.record(errorEvent, "自动检测", "多个节点检测失败，已保留原出口")
				}
				return
			}
		}
	} else {
		pr.recordSampleWithSig(curSig, cur, curMS, true, "", round, false)
	}
	_ = curErr
	pr.publishHealth()

	if len(candidates) <= 1 {
		return
	}

	// Step 2: Build candidate batch to probe in this round.
	// If a previous slow round found a faster candidate that ran out of budget before
	// re-verification, prioritize probing it first (requiring fresh samples under the same sig).
	pr.mu.Lock()
	carriedCand, carriedSig := pr.pendingCand, pr.pendingSig
	pr.pendingCand, pr.pendingSig = pick{}, ""
	pr.mu.Unlock()

	batch, isRot := pr.selectBatchWithKinds(cur, fullScan)
	hasCarried := carriedCand != (pick{}) && carriedCand != cur && slices.Contains(candidates, carriedCand) && nodeConfigSig(s, carriedCand) == carriedSig
	if hasCarried {
		batch = slices.DeleteFunc(batch, func(v pick) bool { return v == carriedCand })
		batch = append([]pick{carriedCand}, batch...)
	}

	var bestCand pick
	var bestSig string
	var bestMS int64 = -1
	var failedInRound []pick
	var stagedFails []pendingFail

	for _, cand := range batch {
		if alreadyProbed[cand] {
			continue
		}
		if roundCtx.Err() != nil || pr.isStopped() || budgetExceeded() {
			break
		}
		alreadyProbed[cand] = true
		ms, ok, cxl, skp, ferr, candSig := pr.probeCandidate(roundCtx, cand, false, deadline, fullScan)
		if cxl {
			return
		}
		if skp {
			continue
		}
		if isRot[cand] {
			pr.advanceCursorAfter(cand)
		}
		if ok {
			pr.recordSampleWithSig(candSig, cand, ms, true, "", round, false)
			if bestMS < 0 || ms < bestMS {
				bestCand, bestSig, bestMS = cand, candSig, ms
			}
			// If a carried-over winner from the prior round still leads by >= 50ms on a fresh
			// probe, immediately proceed to both-ends re-verification before slow siblings eat the budget.
			if !fullScan && hasCarried && cand == carriedCand && candSig == carriedSig && ms+poolToleranceMS <= curMS {
				break
			}
			// Reserve budget for both-ends re-verification once a significantly faster
			// candidate is discovered during regular patrol so slow siblings cannot starve it.
			if !fullScan && bestMS+poolToleranceMS <= curMS && deadline.Sub(pr.now()) <= pr.budget/2 {
				break
			}
		} else {
			failedInRound = append(failedInRound, cand)
			stagedFails = append(stagedFails, pendingFail{cand, candSig, ferr})
			if len(failedInRound) >= 3 && !crossChecked {
				crossChecked = true
				cr := pr.crossCheckSite(roundCtx, cur, failedInRound, deadline, fullScan)
				if cr.canceled {
					return
				}
				if cr.anyOtherOK || cr.curOK {
					// Primary test site anomaly: discard staged candidate failures so none enter cooldown.
					pr.mu.Lock()
					pr.backoffWait = true
					pr.stateText = "检测站点异常，已保留原出口"
					pr.mu.Unlock()
					pr.app.events.record(warnEvent, "自动检测", "主测速站异常，已保留原出口")
					return
				}
				flushFails(stagedFails)
				stagedFails = nil
			} else if crossChecked {
				flushFails(stagedFails)
				stagedFails = nil
			}
			// Also check remaining budget after a timeout/failure so slow timeouts cannot
			// starve re-verification of an already discovered fast candidate!
			if !fullScan && bestCand != (pick{}) && bestMS+poolToleranceMS <= curMS && deadline.Sub(pr.now()) <= pr.budget/2 {
				break
			}
		}
		pr.publishHealth()
	}
	if roundCtx.Err() != nil || pr.isStopped() {
		return
	}
	flushFails(stagedFails)

	// Update initial coverage completion flag.
	pr.mu.Lock()
	allTested := true
	for _, v := range pr.candidates {
		if ent := pr.entries[v]; ent == nil || !ent.Tested {
			allTested = false
			break
		}
	}
	if allTested {
		pr.initialDone = true
	}
	inCooldown := !pr.lastSwitchLatencyAt.IsZero() && pr.now().Sub(pr.lastSwitchLatencyAt) < pr.cooldown
	pr.mu.Unlock()

	// Step 3: Evaluate normal latency switch with 50ms tolerance + double-check + 5m cooldown.
	if bestCand == (pick{}) || bestMS < 0 || inCooldown || bestMS+poolToleranceMS > curMS {
		return
	}
	if budgetExceeded() {
		// Carry forward the promising candidate for fresh re-verification on the next round.
		pr.mu.Lock()
		pr.pendingCand, pr.pendingSig = bestCand, bestSig
		pr.mu.Unlock()
		return
	}
	// Snapshot latest config before re-verification and reject if candidate changed since first probe.
	latestS, valid := pr.stillValid(0, bestCand)
	if !valid || nodeConfigSig(latestS, bestCand) != bestSig {
		return
	}
	// Re-verify BOTH candidate and current before switching.
	candMS2, candOK2, cxl1, skp1, ferr1, candSig2 := pr.probeCandidate(roundCtx, bestCand, false, deadline, fullScan)
	if cxl1 {
		pr.mu.Lock()
		pr.pendingCand, pr.pendingSig = bestCand, bestSig
		pr.mu.Unlock()
		return
	}
	if skp1 || candSig2 != bestSig {
		return
	}
	pr.recordSampleWithSig(bestSig, bestCand, candMS2, candOK2, ferr1, round, true)
	if !candOK2 {
		return
	}
	if budgetExceeded() {
		pr.mu.Lock()
		pr.pendingCand, pr.pendingSig = bestCand, bestSig
		pr.mu.Unlock()
		return
	}
	// Re-check candidate config did not change during the 2nd probe either!
	afterCandS, validAfterCand := pr.stillValid(0, bestCand)
	if !validAfterCand || nodeConfigSig(afterCandS, bestCand) != bestSig {
		return
	}
	curMS2, curOK2, cxl2, skp2, ferr2, _ := pr.probeCandidate(roundCtx, cur, false, deadline, fullScan)
	if cxl2 {
		pr.mu.Lock()
		pr.pendingCand, pr.pendingSig = bestCand, bestSig
		pr.mu.Unlock()
		return
	}
	if skp2 {
		return
	}
	if !curOK2 {
		// Current succeeded earlier in this round; a single re-verify failure neither
		// confirms the latency delta nor reaches two consecutive failures for failover.
		pr.recordSampleWithSig(curSig, cur, -1, false, ferr2, round, false)
		return
	}
	pr.recordSampleWithSig(curSig, cur, curMS2, true, "", round, false)
	if candMS2+poolToleranceMS <= curMS2 {
		pr.trySwitchWithSig(roundCtx, bestCand, bestSig, candMS2, false, "发现更低延迟节点", round)
	}
}

func (pr *poolRunner) failoverOrder(cur pick, limit int) []pick {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	n := len(pr.candidates)
	var okList, untested, rest []pick
	for _, v := range pr.candidates {
		if v == cur {
			continue
		}
		ent := pr.entries[v]
		if ent != nil && ent.Tested && ent.OK && !pr.isStaleLocked(ent) {
			okList = append(okList, v)
		}
	}
	sort.SliceStable(okList, func(i, j int) bool {
		return pr.entries[okList[i]].Millis < pr.entries[okList[j]].Millis
	})
	start := pr.rotCursor
	seen := make(map[pick]bool, len(okList)+1)
	seen[cur] = true
	for _, v := range okList {
		seen[v] = true
	}
	for i := 0; i < n; i++ {
		idx := (start + i) % n
		v := pr.candidates[idx]
		if seen[v] {
			continue
		}
		ent := pr.entries[v]
		if ent == nil || !ent.Tested {
			untested = append(untested, v)
		} else {
			rest = append(rest, v)
		}
	}
	out := make([]pick, 0, min(limit, n))
	for _, grp := range [][]pick{okList, untested, rest} {
		for _, v := range grp {
			if limit > 0 && len(out) >= limit {
				return out
			}
			out = append(out, v)
		}
	}
	return out
}

func (pr *poolRunner) selectBatch(cur pick, fullScan bool) []pick {
	batch, _ := pr.selectBatchWithKinds(cur, fullScan)
	return batch
}

func (pr *poolRunner) selectBatchWithKinds(cur pick, fullScan bool) ([]pick, map[pick]bool) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	isRot := make(map[pick]bool)
	n := len(pr.candidates)
	if n <= 1 {
		return nil, isRot
	}
	if fullScan {
		out := make([]pick, 0, n-1)
		for _, v := range pr.candidates {
			if v != cur {
				out = append(out, v)
			}
		}
		return out, isRot
	}
	start := pr.rotCursor
	if !pr.initialDone {
		var out []pick
		for i := 0; i < n; i++ {
			v := pr.candidates[(start+i)%n]
			if v == cur {
				continue
			}
			if ent := pr.entries[v]; ent == nil || !ent.Tested {
				out = append(out, v)
				isRot[v] = true
				if len(out) >= poolBatchLimit {
					break
				}
			}
		}
		if len(out) > 0 {
			return out, isRot
		}
		pr.initialDone = true
	}
	if n <= poolSmallLimit {
		var out []pick
		for i := 0; i < n; i++ {
			v := pr.candidates[(start+i)%n]
			if v == cur {
				continue
			}
			if ent := pr.entries[v]; ent != nil && ent.CooldownUntilRound >= pr.round {
				continue
			}
			out = append(out, v)
			isRot[v] = true
		}
		return out, isRot
	}

	// Large pool (> 16): place untested + rotating slots FIRST so slow top-ranked nodes
	// can never starve rotation, then fill remaining slots up to poolMaxPerRound-1 with
	// top 5 recent fastest. Only rotating slots advance rotCursor!
	seen := map[pick]bool{cur: true}
	var out []pick
	// 1. Reserve first slice for an untested node if any exist.
	for i := 0; i < n && len(out) < poolMaxPerRound-1; i++ {
		v := pr.candidates[(start+i)%n]
		if seen[v] {
			continue
		}
		if ent := pr.entries[v]; ent == nil || !ent.Tested {
			seen[v] = true
			isRot[v] = true
			out = append(out, v)
			break
		}
	}
	// 2. Put leading rotating candidates up front so slow networks always explore the pool.
	const leadingRot = 2
	rotAdded := 0
	for i := 0; i < n && rotAdded < leadingRot && len(out) < poolMaxPerRound-1; i++ {
		v := pr.candidates[(start+i)%n]
		if seen[v] {
			continue
		}
		if ent := pr.entries[v]; ent != nil && ent.CooldownUntilRound >= pr.round {
			continue
		}
		seen[v] = true
		isRot[v] = true
		out = append(out, v)
		rotAdded++
	}
	// 3. Add up to poolTopK recent fastest candidates (do NOT mark isRot so they never reset rotCursor).
	var ranked []pick
	for _, v := range pr.candidates {
		if seen[v] {
			continue
		}
		ent := pr.entries[v]
		if ent != nil && ent.Tested && ent.OK && ent.CooldownUntilRound < pr.round {
			ranked = append(ranked, v)
		}
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		return pr.entries[ranked[i]].Millis < pr.entries[ranked[j]].Millis
	})
	topAdded := 0
	for _, v := range ranked {
		if topAdded >= poolTopK || len(out) >= poolMaxPerRound-1 {
			break
		}
		seen[v] = true
		out = append(out, v)
		topAdded++
	}
	// 4. Fill remaining rotating slots up to poolRotateCount.
	for i := 0; i < n && rotAdded < poolRotateCount && len(out) < poolMaxPerRound-1; i++ {
		v := pr.candidates[(start+i)%n]
		if seen[v] {
			continue
		}
		if ent := pr.entries[v]; ent != nil && ent.CooldownUntilRound >= pr.round {
			continue
		}
		seen[v] = true
		isRot[v] = true
		out = append(out, v)
		rotAdded++
	}
	return out, isRot
}

func (pr *poolRunner) run(ctx context.Context) {
	first := true
	forced := false
	full := false
	for {
		if ctx.Err() != nil {
			return
		}
		if !first && !forced {
			// Check idle sleep condition in a loop so a stale buffered wakeCh token from
			// an earlier completed request cannot trigger an unnecessary extra patrol round.
			for {
				busy, idle := pr.eng.defaultIdle()
				if busy > 0 || idle < pr.idleLimit {
					break
				}
				pr.mu.Lock()
				pr.sleeping = true
				pr.stateText = "自动检测已休眠"
				h := pr.buildHealthLocked(pr.currentPick())
				pr.mu.Unlock()
				pr.eng.status.Store(&h)
				select {
				case <-ctx.Done():
					return
				case full = <-pr.scanReq:
					forced = true
				case <-pr.eng.wakeCh:
					continue
				}
				break
			}
		}
		first = false
		forced = false
		if ctx.Err() != nil {
			return
		}
		pr.runRound(ctx, full)
		full = false
		if ctx.Err() != nil {
			return
		}
		// During initial scan of a large pool, pace batches softly while yielding resources;
		// after initial scan (or if stopped or in site-anomaly/all-fail backoff), wait full interval.
		pr.mu.Lock()
		wait := pr.interval
		if !pr.initialDone && !pr.stopped && !pr.backoffWait && len(pr.candidates) > 1 {
			wait = 2 * time.Second
		}
		pr.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case full = <-pr.scanReq:
			timer.Stop()
			forced = true
		case <-timer.C:
		}
	}
}
