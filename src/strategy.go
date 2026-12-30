package main

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

// A display name is unique only within its subscription.
type pick struct{ Source, Name string }
type plan struct {
	Groups       map[string]pick
	Devices      map[string]pick
	Auto         string
	Minutes      int
	Backup       pick
	ManualExit   pick
	Pool         *autoPool `json:",omitempty"`
	UnifiedDelay bool      `json:",omitempty"`
}
type category struct{ ID, Title, Domains string }

// Domain strings are frozen for configurations with the legacy empty Mode.
var categories = []category{
	{"google", "Google", "google.com googleapis.com googleusercontent.com gstatic.com ggpht.com googlesyndication.com google.co.jp google.com.hk google.dev googleblog.com googleadservices.com gmail.com goo.gl g.co withgoogle.com android.com android.dev blogspot.com blogger.com firebaseio.com firebaseapp.com web.app"},
	{"ai", "AI 服务", "openai.com chatgpt.com oaistatic.com oaiusercontent.com openai.org anthropic.com claude.ai claude.com claudeusercontent.com perplexity.ai poe.com cursor.com cursor.sh x.ai grok.com gemini.google gemini.google.com aistudio.google.com generativelanguage.googleapis.com githubcopilot.com huggingface.co hf.co huggingfaceusercontent.com"},
	{"media", "影音娱乐", "youtube.com youtube-nocookie.com youtu.be ytimg.com yt.be googlevideo.com youtubei.googleapis.com youtube.googleapis.com netflix.com netflix.net nflxso.net nflxvideo.net nflximg.net nflxext.com nflximg.com disneyplus.com disney-plus.net dssott.com bamgrid.com spotify.com scdn.co spotifycdn.com soundcloud.com sndcdn.com twitch.tv ttvnw.net vimeo.com vimeocdn.com"},
	{"games", "游戏平台", "steampowered.com steamcommunity.com steamstatic.com steamcontent.com steamgames.com epicgames.com unrealengine.com xboxlive.com xbox.com playstation.com playstation.net nintendo.com battle.net blizzard.com"},
	{"dev", "开发工具", "github.com github.io githubassets.com githubusercontent.com ghcr.io github.dev gitlab.com docker.io docker.com dockerstatic.com registry.k8s.io pkg.go.dev golang.org go.dev stackoverflow.com stackexchange.com npmjs.com jsdelivr.net"},
	{"social", "社交消息", "x.com twitter.com t.co twimg.com facebook.com fbcdn.net fb.com instagram.com cdninstagram.com threads.net threads.com whatsapp.net whatsapp.com messenger.com discord.com discord.gg discordapp.com discordapp.net reddit.com redd.it redditmedia.com redditstatic.com telegram.org t.me telegra.ph telegram.me telesco.pe signal.org"},
	{"telegram", "Telegram", telegramDomains},
}

func (s settings) primary() pick { return pick{s.ID, s.Policy.Choice} }
func (s settings) lookup(p pick) node {
	if p.Source == "" || p.Name == "" {
		return nil
	}
	src, ok := s.find(p.Source)
	if !ok {
		return nil
	}
	return src.get(p.Name)
}
func (p plan) targets() map[pick]bool {
	out := map[pick]bool{}
	for _, v := range p.Groups {
		out[v] = true
	}
	for _, v := range p.Devices {
		if v != (pick{}) {
			out[v] = true
		}
	}
	if p.ManualExit != (pick{}) {
		out[p.ManualExit] = true
	}
	if p.Auto != "" && !p.isPool() {
		out[p.Backup] = true
	}
	return out
}
func (p plan) references(id string) bool {
	for k := range p.targets() {
		if k.Source == id {
			return true
		}
	}
	return false
}
func (s settings) validatePlan() error {
	p := s.Plan
	if len(p.Devices) > 32 {
		return errors.New("设备规则最多 32 条")
	}
	for ip := range p.Devices {
		a, e := netip.ParseAddr(ip)
		if (e != nil || !a.Is4() || !a.IsPrivate()) && !macKey(ip) {
			return errors.New("请填写局域网 IPv4 或用冒号、短横线分隔的 MAC 地址")
		}
	}
	for id := range p.Groups {
		found := false
		for _, g := range categories {
			if id == g.ID {
				found = true
				break
			}
		}
		if !found {
			return errors.New("未知应用分组")
		}
	}
	if p.Minutes != 0 && p.Minutes != 1 && p.Minutes != 3 && p.Minutes != 5 && p.Minutes != 15 {
		return errors.New("请选择有效的检测间隔")
	}
	if p.Auto != "" {
		if p.isPool() {
			if p.Backup != (pick{}) {
				return errors.New("多节点延迟优选模式无需设置单个备用节点")
			}
			if s.Policy.Choice == "" {
				return errors.New("请先选定候选池内的启动节点")
			}
			if len(p.Pool.Include) > poolKeywordMaxBytes || len(p.Pool.Exclude) > poolKeywordMaxBytes ||
				strings.ContainsRune(p.Pool.Include, 0) || strings.ContainsRune(p.Pool.Exclude, 0) {
				return errors.New("筛选关键词过长或包含无效字符")
			}
			switch p.Pool.Mode {
			case "picks":
				for _, v := range p.Pool.Picks {
					if s.lookup(v) == nil {
						return errors.New("策略引用的节点将不可用，请先调整应用、设备、手动代理或优选池设置")
					}
				}
			case "favorites":
			case "source":
				if p.Pool.Source == "" {
					return errors.New("请选择要用于延迟优选的订阅来源")
				}
				if _, ok := s.find(p.Pool.Source); !ok {
					return errors.New("策略引用的来源已不存在，请先调整优选池设置")
				}
			default:
				return errors.New("不支持的延迟优选候选范围")
			}
			cands := s.poolCandidates(p)
			if len(cands) == 0 {
				return errors.New("自动优选候选池为空，请调整筛选条件或选择节点")
			}
			if !slices.Contains(cands, s.primary()) {
				return errors.New("启动节点必须在延迟优选候选池内")
			}
		} else if p.Pool != nil {
			return errors.New("只有延迟优选模式支持多节点候选池")
		} else if (p.Auto != "fallback" && p.Auto != "fastest") || s.Policy.Choice == "" || s.primary() == p.Backup {
			return errors.New("请为自动选择配置不同的主节点和备用节点")
		}
	} else {
		if p.Backup != (pick{}) {
			return errors.New("关闭自动选择后请清空备用节点")
		}
		if p.Pool != nil {
			return errors.New("关闭自动选择后请清空候选池")
		}
	}
	targets := p.targets()
	if s.lookup(s.primary()) != nil {
		delete(targets, s.primary())
	}
	if len(targets) > 8 {
		return errors.New("为控制内存，策略最多引用 8 个不同的额外节点")
	}
	for v := range targets {
		if s.lookup(v) == nil {
			return errors.New("策略引用的节点将不可用，请先调整应用、设备、手动代理或备用节点设置")
		}
	}
	return nil
}

type matcher struct {
	rules      ruleset
	categories map[string]string
}

func compile(p policy, plan plan) (matcher, error) {
	return compilePolicy(p, plan, true)
}

// A paused configuration still validates mode and user input. An explicit
// /check preview always uses real indexes even while routing is paused.
func compilePolicy(p policy, plan plan, active bool) (matcher, error) {
	r, e := rules(p.Mode == "" && p.Builtin, p.More, p.Except)
	if e != nil {
		return matcher{}, e
	}
	r.directTelegram = p.DirectTelegram
	switch p.Mode {
	case "community", "outside", "global":
		if !active {
			return matcher{rules: r}, nil
		}
		catalog, err := embeddedCatalog()
		if err != nil {
			return matcher{}, err
		}
		index, err := catalog.selectSets(p, plan.Groups)
		if err != nil {
			return matcher{}, err
		}
		r.mode, r.builtin, r.groups, r.geo = p.Mode, p.Builtin, plan.Groups, index
		r.directGames = p.DirectGames
		return matcher{rules: r}, nil
	case "":
	default:
		return matcher{}, errors.New("不支持的分流模式")
	}
	out := matcher{r, map[string]string{}}
	for _, group := range categories {
		if _, ok := plan.Groups[group.ID]; !ok {
			continue
		}
		for _, domain := range strings.Fields(group.Domains) {
			out.categories[domain] = group.ID
			if _, set := r.overrides[domain]; !set {
				r.overrides[domain] = true
			}
		}
	}
	return out, nil
}
func (m matcher) group(name string) string {
	if m.rules.geo != nil {
		group, _ := m.rules.communityGroup(name)
		return group
	}
	for name != "" {
		if id, ok := m.categories[name]; ok {
			return id
		}
		_, name, _ = strings.Cut(name, ".")
	}
	return ""
}

// A device override takes effect only after a domain has matched the DNS policy.
func (p plan) route(client, group string, fallback pick) (pick, string) {
	if dst, ok := p.Devices[client]; ok {
		return dst, "设备规则"
	}
	if dst, ok := p.Groups[group]; ok {
		for _, g := range categories {
			if g.ID == group {
				return dst, g.Title
			}
		}
	}
	return fallback, "默认出口"
}

type health struct {
	Selected                     pick
	Checked, PrimaryMS, BackupMS int64
	Reason                       string
	PoolMode                     string `json:",omitempty"`
	PoolTotal                    int    `json:",omitempty"`
	PoolTested                   int    `json:",omitempty"`
	PoolAlive                    int    `json:",omitempty"`
	PoolCooling                  int    `json:",omitempty"`
	PoolState                    string `json:",omitempty"`
	Probing                      bool   `json:",omitempty"`
	InitialDone                  bool   `json:",omitempty"`
	LastSwitchAt                 int64  `json:",omitempty"`
	LastSwitchReason             string `json:",omitempty"`
	RetiredExits                 int    `json:",omitempty"`
}
type engine struct {
	primary     pick
	plan        plan
	matcher     matcher
	adapters    map[pick]C.ProxyAdapter
	status      atomic.Pointer[health]
	stop        context.CancelFunc
	slotMu      sync.Mutex
	activeExit  *exitRef
	retired     []*exitRef
	defaultBusy int64
	lastUse     int64
	wakeCh      chan struct{}
	clock       func() time.Time
	pool        *poolRunner
}

func (e *engine) close() {
	if e == nil {
		return
	}
	if e.stop != nil {
		e.stop()
	}
	e.closeDynamic()
	for _, proxy := range e.adapters {
		_ = proxy.Close()
	}
}
func (s *live) close() {
	if s == nil {
		return
	}
	if s.engine != nil {
		s.engine.close()
	} else if s.proxy != nil {
		_ = s.proxy.Close()
	}
}
func (a *app) build(s settings) (*live, error) {
	m, err := compilePolicy(s.Policy, s.Plan, s.Policy.Enabled)
	if err != nil {
		return nil, err
	}
	next := &live{routes: m.rules}
	hasProxy := m.rules.geo != nil && (m.rules.mode != "community" || m.rules.builtin)
	for id := range m.rules.groups {
		if id != "games" || !m.rules.directGames {
			hasProxy = true
			break
		}
	}
	for _, v := range m.rules.overrides {
		hasProxy = hasProxy || v
	}
	if s.Policy.Enabled && !hasProxy {
		return nil, errors.New("请先选择分流域名")
	}
	if (s.Policy.Enabled || s.Manual.Enabled) && s.Policy.Choice == "" {
		return nil, errors.New("请先导入并选择节点")
	}
	e := &engine{
		primary:  s.primary(),
		plan:     s.Plan,
		matcher:  m,
		adapters: make(map[pick]C.ProxyAdapter),
		wakeCh:   make(chan struct{}, 1),
		clock:    a.now,
		lastUse:  a.now().UnixNano(),
	}
	e.status.Store(&health{Selected: e.primary, Reason: "使用主节点"})
	next.engine = e
	targets := s.Plan.targets()
	if s.Policy.Choice != "" {
		targets[e.primary] = true
	}
	for v := range targets {
		n := s.lookup(v)
		if n == nil {
			e.close()
			return nil, errors.New("请先选择可用节点")
		}
		d := a.dial
		if src, ok := s.find(v.Source); ok {
			d.family = src.Options.Family
		}
		proxy, err := a.buildPoolAdapter(n, d)
		if err != nil {
			e.close()
			return nil, err
		}
		if s.Policy.Enabled || s.Manual.Enabled && (v == e.primary || v == s.Plan.Backup || v == s.Plan.ManualExit) {
			e.adapters[v] = proxy
		} else {
			_ = proxy.Close()
		}
	}
	if s.Plan.isPool() && (s.Policy.Enabled || s.Manual.Enabled) {
		if p := e.adapters[e.primary]; p != nil {
			e.activeExit = &exitRef{pick: e.primary, proxy: p, owned: false}
		}
		e.pool = newPoolRunner(a, e, s)
		h := e.pool.buildHealthLocked(e.primary)
		e.status.Store(&h)
	}
	if s.Policy.Enabled {
		next.proxy = e.adapters[e.primary]
	}
	return next, nil
}
func decide(mode string, main, backup pick, old pick, x, y int64) health {
	h := health{Selected: main, Checked: time.Now().Unix(), PrimaryMS: x, BackupMS: y, Reason: "使用主节点"}
	switch {
	case x < 0 && y < 0:
		h.Selected = old
		h.Reason = "两端检测均失败，保留上次出口"
	case x < 0:
		h.Selected = backup
		h.Reason = "主节点检测失败，已用备用"
	case y < 0:
		h.Reason = "备用节点检测失败，使用主节点"
	case mode == "fastest":
		if (old == backup && x+50 > y) || y+50 <= x {
			h.Selected = backup
		}
		h.Reason = "延迟优选 · " + map[bool]string{true: "备用节点", false: "主节点"}[h.Selected == backup]
	}
	return h
}
func (s settings) probeContext(ctx context.Context, p pick) context.Context {
	src, _ := s.find(p.Source)
	return s.Plan.probeContext(ctx, src.Options.Family)
}
func (s settings) familyContext(ctx context.Context, p pick) context.Context {
	src, _ := s.find(p.Source)
	return (plan{}).probeContext(ctx, src.Options.Family)
}
func (p plan) probeContext(ctx context.Context, family string) context.Context {
	return context.WithValue(ctx, probeOptionsKey{}, probeOptions{family: family, unifiedDelay: p.UnifiedDelay})
}
func (a *app) watch(ctx context.Context, e *engine, s settings) {
	if e.plan.isPool() && e.pool != nil {
		e.pool.run(ctx)
		return
	}
	interval := e.plan.Minutes
	if interval == 0 {
		interval = 3
	}
	// Probe copies use their own adapters and share the global probe gate.
	// Never publish a result after cancellation or preemption.
	measure := func(p pick) (int64, bool) {
		probeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		release, err := a.probeGate.acquire(probeCtx, false, cancel)
		if err != nil {
			return -1, true
		}
		defer release()
		r, err := a.monitorProbe(s.probeContext(probeCtx, p), s.lookup(p))
		if err != nil {
			if ctx.Err() != nil || probeCtx.Err() != nil || errors.Is(err, context.Canceled) {
				return -1, true
			}
			return -1, false
		}
		return r["Millis"], false
	}
	for {
		if ctx.Err() != nil {
			return
		}
		x, canceled := measure(e.primary)
		if ctx.Err() != nil {
			return
		}
		if !canceled {
			y, canceled2 := measure(e.plan.Backup)
			if ctx.Err() != nil {
				return
			}
			if !canceled2 {
				old := e.status.Load().Selected
				next := decide(e.plan.Auto, e.primary, e.plan.Backup, old, x, y)
				e.status.Store(&next)
				a.events.switched(old, next, e.plan.Backup)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(interval) * time.Minute):
		}
	}
}
func (a *app) health() *health {
	st := a.current.Load()
	if st == nil || st.engine == nil || st.engine.adapters[st.engine.primary] == nil || st.engine.plan.Auto == "" {
		return nil
	}
	return st.engine.status.Load()
}
func (a *app) connect(ctx context.Context, s *live, client, host string, port uint16) (net.Conn, string, string, bool, error) {
	c, node, via, direct, release, err := a.connectManaged(ctx, s, client, host, port)
	release()
	return c, node, via, direct, err
}

func (a *app) connectManaged(ctx context.Context, s *live, client, host string, port uint16) (net.Conn, string, string, bool, func(), error) {
	proxy := s.proxy
	route := "默认出口"
	release := func() {}
	if e := s.engine; e != nil {
		dst, kind := a.deviceRoute(e.plan, client, e.matcher.group(host), e.status.Load().Selected)
		route = kind
		if dst == (pick{}) {
			c, err := a.dial.DialContext(ctx, "tcp4", net.JoinHostPort(host, strconv.Itoa(int(port))))
			return c, "直连", route, true, release, err
		}
		if kind == "默认出口" {
			_, proxy, release = e.acquireDefault()
		} else {
			proxy = e.adapters[dst]
		}
	}
	if proxy == nil {
		release()
		return nil, "", route, false, func() {}, errors.New("出口不可用")
	}
	c, err := proxy.DialContext(ctx, &C.Metadata{Host: host, DstPort: port, NetWork: C.TCP, Type: C.REDIR})
	if err != nil {
		release()
		return nil, "", route, false, func() {}, err
	}
	return c, proxy.Name(), route, false, release, nil
}
