package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	C "github.com/metacubex/mihomo/constant"
	M "github.com/metacubex/mihomo/log"
	"github.com/miekg/dns"
)

const webAddr = "127.0.0.1:9187"
const dnsAddr = "127.0.0.1:1157"

type policy struct {
	Mode                                          string
	Enabled, Builtin, DirectGames, DirectTelegram bool
	More, Except, Choice                          string
}
type live struct {
	users  int // protected by app.life
	engine *engine
	proxy  C.ProxyAdapter
	routes ruleset
}
type app struct {
	reports                                    atomic.Int32
	events                                     eventLog
	lan                                        string
	manual                                     *manualServer
	rootsLoaded                                bool
	probeGate                                  *probeGate
	monitorProbe                               func(context.Context, node) (map[string]int64, error)
	crossProbe                                 func(context.Context, node) (map[string]int64, error)
	poolBuilder                                func(node, C.Dialer) (C.ProxyAdapter, error)
	nowFunc                                    func() time.Time
	poolIdleTimeout                            time.Duration
	poolSwitchCooldown                         time.Duration
	poolRoundBudget                            time.Duration
	current                                    atomic.Pointer[live]
	pool                                       pool
	hits, bypass, failed, opened, active       atomic.Int64
	neighbors                                  arpCache
	profile                                    string
	mu                                         sync.Mutex
	life                                       sync.Mutex
	draining                                   []*live
	refused, idleClosed, dnsRetried, dnsFailed atomic.Int64
	telegramDirectFailed                       atomic.Int64
	slots, lookups, slow                       chan struct{}
	upstream, file                             string
	dial                                       serverDialer
	saved                                      settings
	draft                                      *source
	meter                                      meter
	started                                    time.Time
	serial                                     atomic.Int64
	issues                                     map[string]string
	retryAt                                    map[string]time.Time
	ticket                                     string
	expires                                    time.Time
	warning                                    string
	stopping                                   bool
}

func (a *app) now() time.Time {
	if a != nil && a.nowFunc != nil {
		return a.nowFunc()
	}
	return time.Now()
}

func (a *app) buildPoolAdapter(n node, d C.Dialer) (C.ProxyAdapter, error) {
	if a != nil && a.poolBuilder != nil {
		return a.poolBuilder(n, d)
	}
	return makeProxy(n, d)
}

func (a *app) syncPool(s settings) {
	st := a.current.Load()
	if st != nil && st.engine != nil && st.engine.pool != nil {
		st.engine.pool.sync(s)
	}
}

func (a *app) poolView() poolSnapshot {
	a.mu.Lock()
	s := a.saved
	a.mu.Unlock()
	st := a.current.Load()
	if st == nil || st.engine == nil || st.engine.pool == nil {
		return poolSnapshot{Active: false}
	}
	return st.engine.pool.snapshot(s)
}

func newApp(upstream, file string) *app {
	a := &app{upstream: upstream, file: file, probeGate: newProbeGate(), slots: make(chan struct{}, fallbackSlots), lookups: make(chan struct{}, 64), slow: make(chan struct{}, 1)}
	a.dial = serverDialer{resolver: &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, upstream)
	}}}
	a.profile = "标准"
	a.saved.Policy.Builtin = true
	a.saved.Policy.Mode = "community"
	a.monitorProbe = a.probe
	a.crossProbe = a.probeCross
	a.poolBuilder = makeProxy
	a.started = time.Now()
	// Do not accept a stale tab's serial after a service restart.
	a.serial.Store(a.started.UnixMilli())
	a.meter.sample(a.started)
	a.events.version = uint64(a.started.UnixMilli())
	a.issues = make(map[string]string)
	a.retryAt = make(map[string]time.Time)
	return a
}
func (a *app) apply(s settings, save bool) error {
	if len(s.Catalog.Items) > 0 && s.ID == "" {
		s.ID = "original"
		s.Title = "原有配置"
	}
	if err := normalizeDevices(&s.Plan); err != nil {
		return err
	}
	if err := s.valid(); err != nil {
		return err
	}
	s.cleanStars()
	next, err := a.build(s)
	if err != nil {
		return err
	}
	listener, err := a.prepareManual(s.Manual)
	if err != nil {
		next.close()
		return err
	}
	if save {
		if err := persist(a.file, s); err != nil {
			next.close()
			if listener != nil {
				listener.Close()
			}
			return err
		}
	}
	var monitor context.Context
	if (next.proxy != nil || s.Manual.Enabled) && s.Plan.Auto != "" {
		if !s.Plan.isPool() {
			if prior := a.current.Load(); prior != nil && prior.engine != nil && prior.engine.adapters[prior.engine.primary] != nil && prior.engine.primary == s.primary() && prior.engine.plan.Backup == s.Plan.Backup && !prior.engine.plan.isPool() {
				previous := prior.engine.status.Load()
				next.engine.status.Store(&health{Selected: previous.Selected, Reason: "重新检测中"})
			}
		}
		monitor, next.engine.stop = context.WithCancel(context.Background())
	}
	a.publish(next)
	a.updateManual(s.Manual, listener)
	if monitor != nil {
		go a.watch(monitor, next.engine, s)
	}
	a.saved = s
	a.serial.Add(1)
	a.draft = nil
	a.ticket = ""
	a.expires = time.Time{}
	a.warning = ""

	return nil
}
func persist(file string, s settings) error {
	fail := errors.New("未保存，请检查配置大小和插件分区剩余空间")
	data, e := json.Marshal(s)
	if e != nil || len(data) > 512<<10 || !spaceOK(filepath.Dir(file), len(data)) {
		return fail
	}
	tmp, e := os.CreateTemp(filepath.Dir(file), ".route-")
	if e != nil {
		return fail
	}
	defer os.Remove(tmp.Name())
	_, e = tmp.Write(data)
	if e == nil {
		e = tmp.Sync()
	}
	ec := tmp.Close()
	if e != nil || ec != nil || os.Rename(tmp.Name(), file) != nil {
		return fail
	}
	return nil
}
func (a *app) load() {
	a.mu.Lock()
	defer a.mu.Unlock()
	raw, e := os.ReadFile(a.file)
	if os.IsNotExist(e) {
		return
	}
	var st settings
	if e == nil && len(raw) <= 512<<10 && json.Unmarshal(raw, &st) == nil {
		st.upgradeLocalPins()
		if err := a.apply(st, false); err == nil {
			return
		} else if st.Manual.Enabled {
			st.Manual.Enabled = false
			if a.apply(st, false) == nil {
				a.warning = "手动代理启动失败，已停用该入口。请检查设备 IP 和 7890 端口后重新开启。"
				return
			}
		}
	}
	a.warning = "上次配置未成功加载，现保持直连。请重新导入。"
}

type label struct {
	TLS                string `json:",omitempty"`
	TLSName            string `json:",omitempty"`
	Pinned             bool   `json:",omitempty"`
	PinRev             int    `json:",omitempty"`
	Insecure           bool   `json:",omitempty"`
	CanSetName         bool   `json:",omitempty"`
	PortHopping        bool   `json:",omitempty"`
	Name, Kind, Family string
	VerifyRequired     bool `json:",omitempty"`
}

func labels(cat catalog) []label {
	r := []label{}
	for i, n := range cat.Items {
		name, _ := n["name"].(string)
		kind, _ := n["type"].(string)
		if n["network"] == "xhttp" {
			kind += " + xhttp"
		}
		family := "域名"
		if ip, e := netip.ParseAddr(fmt.Sprint(n["server"])); e == nil {
			family = "IPv4"
			if ip.Is6() {
				family = "IPv6"
			}
		}
		l := label{Name: name, Kind: kind, Family: family, VerifyRequired: slices.Contains(cat.VerifyRequired, i)}
		l.describeTLS(n)
		l.PortHopping = n["type"] == "hysteria2" && n["ports"] != nil
		r = append(r, l)
	}
	return r
}

type request struct {
	CertName                                 string
	Fingerprint                              string
	ClearPin                                 bool
	AllowInsecure                            *bool
	Enable, Rotate                           bool
	Options                                  *downloadOptions
	Plan                                     *plan
	Start                                    *pick
	Client                                   string
	Connection                               int64
	URL, YAML, Ticket, Domain, Title, Source string
	Interval                                 int
	Serial                                   int64
	Refresh                                  bool
	Policy                                   policy
}

func (a *app) action(r *http.Request) (any, error) {
	if r.URL.Path == "/status" && r.Method == "GET" {
		catalog, err := embeddedCatalog()
		a.mu.Lock()
		defer a.mu.Unlock()
		groups := categories
		var info *ruleInfo
		if err == nil {
			info = &catalog.info
			if a.saved.Policy.Mode != "" {
				groups = catalog.details
			}
		}
		return map[string]any{"Manual": a.manualView(), "Community": info, "Categories": groups, "Plan": a.saved.Plan, "Favorites": a.saved.Favorites, "Sources": a.saved.views(a.issues), "Current": a.saved.ID, "Serial": a.serial.Load(), "Nodes": a.saved.source.labels(), "Policy": a.saved.Policy, "HasURL": a.saved.URL != "", "Warning": a.warning,
			"Hits": a.hits.Load(), "Bypass": a.bypass.Load(), "Failed": a.failed.Load(), "Opened": a.opened.Load(), "Active": a.active.Load(), "Domains": len(legacyProxy)}, nil
	}
	if r.Method != "POST" || r.Header.Get("X-LanRoute") != "1" || r.Header.Get("Origin") != "http://"+webAddr {
		return nil, errors.New("请从面板打开插件")
	}
	// Bound large preview requests before decoding their contents. Slow calls
	// only access configuration via snapshots and cannot block pause or status.
	slow := false
	switch r.URL.Path {
	case "/preview", "/probe", "/diagnose":
		slow = true
		select {
		case a.slow <- struct{}{}:
			defer func() { <-a.slow }()
		default:
			return nil, errTesting
		}
	}
	var in request
	limit := int64(256 << 10)
	if r.URL.Path == "/preview" {
		limit = 3 << 20
	}
	if json.NewDecoder(io.LimitReader(r.Body, limit)).Decode(&in) != nil {
		return nil, errors.New("请求过大或格式无效")
	}
	if slow {
		result, err := a.networkAction(r.Context(), r.URL.Path, in)
		if r.Context().Err() == nil && r.URL.Path != "/diagnose" {
			stage := "节点测速"
			if r.URL.Path == "/preview" {
				stage = "订阅预览"
			}
			a.events.operation(stage, err)
		}
		return result, err
	}
	switch r.URL.Path {
	case "/events/clear":
		a.sampleEvents(time.Now(), true)
		return map[string]bool{"OK": true}, nil
	case "/events/detail":
		a.events.detail(in.Enable, time.Now())
		return map[string]bool{"OK": true}, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopping {
		return nil, net.ErrClosed
	}
	if in.Serial != 0 && in.Serial != a.serial.Load() && r.URL.Path != "/pause" && r.URL.Path != "/cancel" {
		return nil, errors.New("配置有更新，请刷新后再操作")
	}
	switch r.URL.Path {
	case "/cancel":
		if in.Ticket != "" && a.draft != nil && a.ticket == in.Ticket {
			a.draft = nil
			a.ticket = ""
			a.expires = time.Time{}
		}
	case "/pin":
		if err := a.setPin(in); err != nil {
			return nil, err
		}
	case "/manual":
		return a.setManual(in)
	case "/plan":
		if in.Plan == nil {
			return nil, errors.New("缺少策略设置")
		}
		s := a.saved
		if in.Start != nil && in.Start.Name != "" {
			var err error
			s, err = s.activate(in.Start.Source, in.Start.Name)
			if err != nil {
				return nil, err
			}
		}
		s.Plan = *in.Plan
		if s.Plan.isPool() && len(s.poolCandidates(s.Plan)) < 2 {
			return nil, errors.New("启用多节点延迟优选至少需要 2 个候选节点")
		}
		if err := a.apply(s, true); err != nil {
			return nil, err
		}
	case "/pool/scan":
		st := a.current.Load()
		if st == nil || st.engine == nil || st.engine.pool == nil {
			return nil, errors.New("当前未启用多节点延迟优选")
		}
		st.engine.pool.requestScan(in.Enable)
	case "/pool/stop":
		st := a.current.Load()
		if st != nil && st.engine != nil && st.engine.pool != nil {
			st.engine.pool.stopRound()
		}
	case "/favorite":
		s := a.saved
		v := pick{in.Source, in.Policy.Choice}
		if s.lookup(v) == nil {
			return nil, errors.New("找不到节点")
		}
		s.Favorites = slices.Clone(s.Favorites)
		removed := false
		if i := slices.Index(s.Favorites, v); i >= 0 {
			s.Favorites = slices.Delete(s.Favorites, i, i+1)
			removed = true
		} else {
			s.Favorites = append(s.Favorites, v)
		}
		if s.Plan.isPool() && s.Plan.Pool.Mode == "favorites" {
			cands := s.poolCandidates(s.Plan)
			if len(cands) == 0 {
				return nil, errors.New("移除最后一个候选前，请先切回固定出口或补选节点")
			}
			needApply := false
			if removed && v == s.primary() {
				var err error
				s, err = s.activate(cands[0].Source, cands[0].Name)
				if err != nil {
					return nil, err
				}
				needApply = true
			} else if removed {
				if h := a.health(); h != nil && h.Selected == v {
					needApply = true
				}
			}
			if needApply {
				if err := a.apply(s, true); err != nil {
					return nil, err
				}
				break
			}
		}
		if err := a.storeOnly(s); err != nil {
			return nil, err
		}
	case "/disconnect":
		if !a.meter.disconnect(in.Connection) {
			return nil, errors.New("该连接已结束")
		}
	case "/select", "/edit", "/remove":
		if err := a.sourceAction(r.URL.Path, in); err != nil {
			return nil, err
		}
	case "/save", "/import":
		s := a.saved
		var src source
		if in.Ticket != "" {
			if a.draft == nil || a.ticket != in.Ticket || time.Now().After(a.expires) {
				return nil, errors.New("预览过期，请重新解析")
			}
			src = *a.draft
		}
		if r.URL.Path == "/import" {
			if in.Ticket == "" {
				return nil, errors.New("请先预览")
			}
			if err := a.commitSource(src, in.Policy.Choice); err != nil {
				return nil, err
			}
			delete(a.issues, src.ID)
			delete(a.retryAt, src.ID)
		} else {
			if in.Ticket != "" {
				s = s.put(src)
				var e error
				s, e = s.activate(src.ID, in.Policy.Choice)
				if e != nil {
					return nil, e
				}
			}
			s.Policy = in.Policy
			if err := a.apply(s, true); err != nil {
				return nil, err
			}
		}
	case "/pause":
		// Pausing must not depend on reconstructing any adapter, or on
		// persistent storage having enough free space for the next config.
		a.probeGate.cancelBackground()
		if a.saved.Policy.Enabled || a.saved.Manual.Enabled {
			a.saved.Manual.Enabled = false
			a.updateManual(a.saved.Manual, nil)
			a.publish(&live{})
			a.saved.Policy.Enabled = false
			a.draft = nil
			a.ticket = ""
			a.expires = time.Time{}
			a.serial.Add(1)
			if err := persist(a.file, a.saved); err != nil {
				a.events.record(errorEvent, "暂停", "已暂停但写入失败，重启可能恢复")
				a.warning = "本次已暂停，但未能写入配置。重启后可能重新开启代理，请检查剩余空间。"
				return map[string]bool{"OK": true}, nil
			}
		}
		a.events.operation("暂停", nil)
	case "/check":
		m, e := compile(in.Policy, a.saved.Plan)
		if e != nil {
			return nil, e
		}
		host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(in.Domain), "."))
		ip, ipErr := netip.ParseAddr(host)
		if !ruleDomain(host) && ipErr != nil {
			return nil, errors.New("请输入域名或 IP 地址")
		}
		in.Client = deviceKey(in.Client)
		if in.Client != "" {
			addr, e := netip.ParseAddr(in.Client)
			if (e != nil || !addr.Is4() || !addr.IsPrivate()) && !macKey(in.Client) {
				return nil, errors.New("请填写设备 IPv4 或 MAC 地址")
			}
		}
		routeVia, rule := m.rules.classify(host)
		group := m.group(host)
		if ipErr == nil {
			if ip.Is4() && ip.As4()[0] == 198 && ip.As4()[1] == 18 {
				return nil, errors.New("这是动态分配的 Fake-IP，请输入原域名查询")
			}
			if !telegramIP(ip) {
				return map[string]any{"Proxy": false, "Via": "未接管", "Rule": "仅支持 Telegram 官方 IPv4 网段"}, nil
			}
			routeVia, group = m.telegramRoute()
			rule = "Telegram IPv4 TCP"
			if !routeVia {
				return map[string]any{"Proxy": false, "Via": "IP 直连", "Rule": rule}, nil
			}
		}
		if !routeVia {
			return map[string]any{"Proxy": false, "Via": "域名直连", "Rule": rule}, nil
		}
		primary := a.saved.primary()
		if h := a.health(); h != nil {
			primary = h.Selected
		}
		v, via := a.deviceRoute(a.saved.Plan, in.Client, group, primary)
		return map[string]any{"Proxy": v != (pick{}) || via != "设备规则", "Via": via, "Target": v, "Rule": rule}, nil
	default:
		return nil, errors.New("请求无效")
	}
	return map[string]bool{"OK": true}, nil
}

var errTesting = errors.New("正在测速、诊断或解析订阅，请稍后重试")

func (a *app) networkAction(ctx context.Context, path string, in request) (any, error) {
	a.mu.Lock()
	version := a.serial.Load()
	saved, warning := a.saved, a.warning
	selected := saved.primary()
	if h := a.health(); h != nil {
		selected = h.Selected
	}
	src, ok := saved.find(in.Source)
	if in.Ticket != "" {
		ok = a.draft != nil && a.ticket == in.Ticket && time.Now().Before(a.expires)
		if ok {
			src = *a.draft
		}
	}
	a.mu.Unlock()
	if in.Serial != 0 && in.Serial != version {
		return nil, errors.New("配置有更新，请刷新后再操作")
	}
	switch path {
	case "/diagnose":
		return a.diagnose(saved.familyContext(ctx, selected), saved.Policy.Enabled, saved.Manual.Enabled, warning, saved.lookup(selected), version, selected != (pick{}) && selected == saved.Plan.Backup), nil
	case "/preview":
		return a.preview(ctx, in, saved, version)
	default:
		if !ok || src.get(in.Policy.Choice) == nil {
			return nil, errors.New("请先选择要测试的节点")
		}
		release, err := a.probeGate.acquire(ctx, true, nil)
		if err != nil {
			return nil, err
		}
		defer release()
		result, err := a.monitorProbe(saved.Plan.probeContext(ctx, src.Options.Family), src.get(in.Policy.Choice))
		if err != nil {
			return nil, err
		}
		a.mu.Lock()
		modeChanged := a.saved.Plan.UnifiedDelay != saved.Plan.UnifiedDelay
		a.mu.Unlock()
		if modeChanged {
			return nil, errors.New("测试方式已更新，请重新测试")
		}
		return result, nil
	}
}

func (a *app) web(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Host != webAddr {
		http.Error(w, "Forbidden", 403)
		return
	}
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/", "/app.js", "/style.css":
			name := strings.TrimPrefix(r.URL.Path, "/")
			if name == "" {
				name = "index.html"
			}
			http.ServeFile(w, r, filepath.Join(os.Getenv("RPKG_PKG_DIR"), "assets", name))
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Method == "GET" && r.URL.Path == "/metrics" {
		_ = json.NewEncoder(w).Encode(a.metrics(r.URL.Query().Get("details") == "1"))
		return
	}
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/events":
			since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
			page, _ := a.events.read(time.Now(), since)
			_ = json.NewEncoder(w).Encode(page)
			return
		case "/pool":
			_ = json.NewEncoder(w).Encode(a.poolView())
			return
		case "/support":
			defer a.reports.Add(-1)
			if a.reports.Add(1) > 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "正在生成报告，请稍后重试"})
				return
			}
			_ = json.NewEncoder(w).Encode(a.support())
			return
		}
	}
	out, err := a.action(r)
	if r.Method == "POST" && r.Header.Get("Origin") == "http://"+webAddr && r.Header.Get("X-LanRoute") == "1" {
		switch r.URL.Path {
		case "/save", "/select", "/plan", "/pin", "/manual", "/import", "/edit", "/remove":
			a.events.operation("配置变更", err)
		case "/pause":
			// Successful runtime pauses log their own persistence outcome.
			if err != nil {
				a.events.operation("暂停", err)
			}
		}
	}
	if err != nil {
		if errors.Is(err, errTesting) {
			w.WriteHeader(http.StatusTooManyRequests)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		out = map[string]string{"error": err.Error()}
	}
	_ = json.NewEncoder(w).Encode(out)
}
func main() {
	M.SetLevel(M.SILENT)
	// Initialise the shared Mihomo trust pool before any TLS clients or nodes.
	loaded := loadRouterRoots(os.Getenv("RPKG_DATA_DIR"))
	if loaded {
		log.Print("已加载 ZTEPlus 根证书")
	} else {
		log.Print("未加载 ZTEPlus 根证书，仅使用现有信任库")
	}
	lan := os.Getenv("RPKG_LAN_IP")
	addr, e := netip.ParseAddr(lan)
	if e != nil || !addr.Is4() || !(addr.IsPrivate() || addr.IsLoopback()) {
		log.Fatal("未取得私有 LAN 地址")
	}
	upstream := os.Getenv("RPKG_UPSTREAM_DNS")
	if upstream == "" {
		upstream = net.JoinHostPort(lan, "53")
	}
	dst, e := netip.ParseAddrPort(upstream)
	stock := dst.Addr() == addr && dst.Port() == 53
	if e != nil || (!dst.Addr().IsLoopback() && !stock) || dst.Port() == 0 || dst.Port() == 1157 || dst.Port() == 1054 {
		log.Fatal("宿主上游 DNS 地址无效")
	}
	dir := os.Getenv("RPKG_DATA_DIR")
	if dir == "" {
		log.Fatal("缺少数据目录")
	}
	a := newApp(upstream, filepath.Join(dir, "routes.json"))
	a.lan = lan
	a.rootsLoaded = loaded
	a.configureResources()
	a.load()
	if a.warning != "" {
		a.events.record(warnEvent, "启动", "加载配置出现警告，请检查总览")
	}
	if !loaded {
		a.events.record(warnEvent, "启动", "未读取到宿主根证书")
	}
	listener, e := net.Listen("tcp4", net.JoinHostPort(lan, "17943"))
	if e != nil {
		log.Fatal(e)
	}
	web := &http.Server{Addr: webAddr, Handler: http.HandlerFunc(a.web), ReadTimeout: 20 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	done := make(chan error, 4)
	servers := []*dns.Server{{Addr: dnsAddr, Net: "udp", Handler: a, UDPSize: 4096}, {Addr: dnsAddr, Net: "tcp", Handler: a}}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	for _, s := range servers {
		go func() { done <- s.ListenAndServe() }()
	}
	go a.background(ctx)
	go func() { done <- a.listen(listener) }()
	go func() { done <- web.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case e = <-done:
		cancel()
	}
	listener.Close()
	web.Close()
	for _, s := range servers {
		_ = s.Shutdown()
	}
	a.shutdown()
	if e != nil {
		log.Fatal(e)
	}
}
