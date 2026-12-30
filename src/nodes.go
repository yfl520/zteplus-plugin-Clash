package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	O "github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/structure"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
)

const maxSource = 2 << 20

// Manual or opt-in scheduled HTTPS checks use a separate, short-lived adapter.
func (a *app) probe(ctx context.Context, n node) (map[string]int64, error) {
	return a.probeTarget(ctx, n, "www.gstatic.com", "/generate_204")
}
func (a *app) probeCross(ctx context.Context, n node) (map[string]int64, error) {
	return a.probeTarget(ctx, n, crossCheckTargetHost, "/generate_204")
}
func (a *app) probeTarget(ctx context.Context, n node, target, path string) (map[string]int64, error) {
	d := a.dial
	options, _ := ctx.Value(probeOptionsKey{}).(probeOptions)
	d.family = options.family
	var observed atomic.Int32
	d.observed = &observed
	p, e := makeProxy(n, d)
	if e != nil {
		return nil, e
	}
	defer p.Close()
	return probeAdapterTarget(ctx, p, &observed, target, path)
}
func probeAdapter(ctx context.Context, p C.ProxyAdapter, observed *atomic.Int32) (map[string]int64, error) {
	return probeAdapterTarget(ctx, p, observed, "www.gstatic.com", "/generate_204")
}
func probeAdapterTarget(ctx context.Context, p C.ProxyAdapter, observed *atomic.Int32, target, path string) (result map[string]int64, err error) {
	options, _ := ctx.Value(probeOptionsKey{}).(probeOptions)
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	defer func() {
		if cause := ctx.Err(); cause != nil {
			result, err = nil, cause
		} else if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			result, err = nil, context.DeadlineExceeded
		}
	}()
	started := time.Now()
	c, e := p.DialContext(probeCtx, &C.Metadata{Host: target, DstPort: 443, NetWork: C.TCP, Type: C.REDIR})
	if e != nil {
		return nil, fmt.Errorf("连接节点 · %w", transportError(e, "节点连接或认证失败，请检查节点参数与网络"))
	}
	connected := time.Since(started).Milliseconds()
	defer c.Close()
	stop := context.AfterFunc(probeCtx, func() { _ = c.Close() })
	defer stop()
	deadline, _ := probeCtx.Deadline()
	_ = c.SetDeadline(deadline)
	link := tls.Client(c, &tls.Config{ServerName: target, RootCAs: ca.GetCertPool(), MinVersion: tls.VersionTLS12})
	if e = link.HandshakeContext(probeCtx); e != nil {
		return nil, fmt.Errorf("经节点访问 %s · %w", target, transportError(e, "TLS 握手失败，请检查出口连通性"))
	}
	request := "GET " + path + " HTTP/1.1\r\nHost: " + target + "\r\n"
	closeRequest := request + "Connection: close\r\n\r\n"
	firstRequest := closeRequest
	if options.unifiedDelay {
		firstRequest = request + "\r\n"
	}
	if _, e = io.WriteString(link, firstRequest); e != nil {
		return nil, errors.New("测试请求未发送成功")
	}
	invalidResponse := errors.New("测试站点未返回 204，请尝试其他节点")
	timings := func() map[string]int64 {
		first := time.Since(started).Milliseconds()
		return map[string]int64{"ConnectMillis": connected, "FirstMillis": first, "Millis": first, "IPVersion": int64(observed.Load())}
	}
	if !options.unifiedDelay {
		var prefix [13]byte
		if _, e = io.ReadFull(link, prefix[:]); e != nil || !strings.HasPrefix(string(prefix[:]), "HTTP/1.1 204 ") {
			return nil, invalidResponse
		}
		return timings(), nil
	}

	const maxHeaderBytes = 32 << 10
	limit := &io.LimitedReader{R: link, N: maxHeaderBytes}
	reader := bufio.NewReader(limit)
	first, e := http.ReadResponse(reader, nil)
	if e != nil || first.ProtoMajor != 1 || first.StatusCode != http.StatusNoContent {
		return nil, invalidResponse
	}
	result = timings()
	// A 204 has no body. Refuse reuse if the server signals a body or has
	// already sent extra bytes before the next request.
	if !first.Close && len(first.TransferEncoding) == 0 &&
		(first.Header.Get("Content-Length") == "" || first.Header.Get("Content-Length") == "0") &&
		reader.Buffered() == 0 {
		limit.N = maxHeaderBytes
		warmStarted := time.Now()
		if _, e = io.WriteString(link, closeRequest); e == nil {
			warm, e := http.ReadResponse(reader, nil)
			if e == nil && warm.ProtoMajor == 1 && warm.StatusCode == http.StatusNoContent {
				ms := time.Since(warmStarted).Milliseconds()
				result["Millis"], result["UnifiedMillis"] = ms, ms
				return result, nil
			}
		}
	}
	result["UnifiedFallback"] = 1
	return result, nil
}

type node = map[string]any
type catalog struct {
	VerifyRequired []int `json:",omitempty"`
	SingBox        bool  `json:",omitempty"`
	Items          []node
	Skipped        int
	Notes          map[string]int `json:",omitempty"`
}
type probeOptionsKey struct{}
type probeOptions struct {
	family       string
	unifiedDelay bool
}
type serverDialer struct {
	packets  *packetSet
	observed *atomic.Int32
	resolver *net.Resolver
	// Optional subscription-only route. Never passed into an outbound adapter.
	singBoxUA bool
	via       C.ProxyAdapter
	redirect  string
	family    string
}

var internet6 = netip.MustParsePrefix("2000::/3")
var blocked = []netip.Prefix{
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
}

func public(a netip.Addr) bool {
	a = a.Unmap()
	if !a.IsGlobalUnicast() || a.IsPrivate() || a.Zone() != "" || (a.Is6() && !internet6.Contains(a)) {
		return false
	}
	for _, p := range blocked {
		if p.Contains(a) {
			return false
		}
	}
	return true
}
func redirectPolicy(origin, extra string) func(*http.Request, []*http.Request) error {
	return func(r *http.Request, via []*http.Request) error {
		if len(via) > 3 || r.URL.Scheme != "https" || r.URL.User != nil || (!strings.EqualFold(r.URL.Host, origin) && (extra == "" || !strings.EqualFold(r.URL.Host, extra))) {
			return http.ErrUseLastResponse
		}
		r.Header.Del("Referer")
		return nil
	}
}
func fetch(ctx context.Context, addr string, d serverDialer, quota *usage) ([]byte, error) {
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || len(addr) > 4096 || u.Fragment != "" {
		return nil, errors.New("仅支持 HTTPS 订阅地址")
	}
	tr := &http.Transport{DialContext: d.DialContext, TLSClientConfig: &tls.Config{RootCAs: ca.GetCertPool(), MinVersion: tls.VersionTLS12}, DisableKeepAlives: true, MaxResponseHeaderBytes: 32768}
	client := http.Client{Transport: tr, Timeout: 16 * time.Second, CheckRedirect: redirectPolicy(u.Host, d.redirect)}
	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, errors.New("订阅地址格式错误")
	}
	agent := "clash.meta/1.19.35 (LanRoute)"
	if d.singBoxUA {
		agent = "sing-box (LanRoute)"
	}
	req.Header.Set("User-Agent", agent)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("下载订阅 · %w", transportError(err, "订阅下载失败，请检查更新路径、HTTPS 服务或改用本地文件"))
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("订阅返回 HTTP %d，请改用最终 HTTPS 地址或导入文件", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSource+1))
	if err != nil {
		return nil, errors.New("订阅读取失败")
	}
	if quota != nil {
		*quota = readUsage(resp.Header.Get("Subscription-Userinfo"))
	}
	return data, nil
}

var allowed = map[string]bool{}

func init() {
	for _, key := range []string{"ports", "hop-interval", "name-cert-verify"} {
		allowed[key] = true
	}
	for _, key := range strings.Fields("name type server port username password cipher uuid alterId global-padding authenticated-length tls servername sni alpn flow encryption network client-fingerprint fingerprint ws-opts grpc-opts reality-opts http-opts h2-opts xhttp-opts plugin plugin-opts headers obfs obfs-password up down token congestion-controller udp-relay-mode") {
		allowed[key] = true
	}
}
func validTree(v any, level int) bool {
	if level > 6 {
		return false
	}
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			k = strings.ToLower(strings.ReplaceAll(k, "_", "-"))
			if strings.Contains(k, "certificate") || strings.Contains(k, "private-key") || strings.Contains(k, "skip-cert") || strings.Contains(k, "file") || !validTree(val, level+1) {
				return false
			}
		}
	case []string:
		for _, item := range x {
			if !validTree(item, level+1) {
				return false
			}
		}
	case map[string]string:
		for k, item := range x {
			if !validTree(k, level+1) || !validTree(item, level+1) {
				return false
			}
		}
	case []any:
		for _, item := range x {
			if !validTree(item, level+1) {
				return false
			}
		}
	case string:
		return len(x) <= 4096 && !strings.ContainsAny(x, "\r\n\x00")
	case bool, int, uint64, float64, nil:
		return true
	default:
		return false
	}
	return true
}
func parseCatalog(raw []byte) (catalog, error) {
	out := catalog{Notes: map[string]int{}}
	if len(raw) > maxSource {
		return out, errors.New("订阅超过 2 MiB")
	}
	entries, lost, err := decodeSource(raw, &out)
	if err != nil {
		return out, err
	}
	if lost > 0 {
		out.Skipped = lost
		out.Notes["无法解析的链接"] = lost
	}
	if len(entries) > maxNodes {
		return out, errors.New("节点超过 512 个，请先精简")
	}
	seen := map[string]bool{}
	for _, n := range entries {
		out.Skipped++
		out.Notes["字段无效或不兼容"]++
		kind, _ := n["type"].(string)
		name, _ := n["name"].(string)
		server, _ := n["server"].(string)
		port, err := strconv.Atoi(fmt.Sprint(n["port"]))
		adjustedInterval := false
		if kind == "hysteria2" {
			ports, interval, first, ok := hopSettings(n)
			if !ok {
				out.Notes["字段无效或不兼容"]--
				out.Notes[badHops]++
				continue
			}
			delete(n, "ports")
			delete(n, "hop-interval")
			if ports != "" {
				n["ports"] = ports
				if interval != "" {
					n["hop-interval"], adjustedInterval = effectiveHopInterval(interval)
				}
				if n["port"] == nil || err == nil && port == 0 {
					port, err = first, nil
				}
			}
		} else if kind != "tuic" {
			delete(n, "ports")
			delete(n, "hop-interval")
		}
		if name == "" || len(name) > 180 || err != nil || port < 1 || port > 65535 {
			continue
		}
		if seen[name] {
			out.Notes["字段无效或不兼容"]--
			out.Notes["名称重复"]++
			continue
		}
		if strings.HasPrefix(server, "[") && strings.HasSuffix(server, "]") {
			server = server[1 : len(server)-1]
		}
		if ip, e := netip.ParseAddr(server); e == nil {
			if !public(ip) {
				out.Notes["字段无效或不兼容"]--
				out.Notes["非公网地址"]++
				continue
			}
			n["server"] = ip.Unmap().String()
		} else if !hostname(server) || n["server"] != server {
			continue
		}
		switch kind {
		case "ss", "trojan", "vmess", "vless", "http", "socks5", "anytls":
		case "hysteria2", "tuic":
			if !validQUIC(n) {
				continue
			}
		default:
			out.Notes["字段无效或不兼容"]--
			out.Notes["不支持的协议"]++
			continue
		}
		if plug := n["plugin"]; plug != nil && plug != "" && plug != "obfs" && plug != "v2ray-plugin" {
			out.Notes["字段无效或不兼容"]--
			out.Notes["不支持的插件"]++
			continue
		}
		if network := n["network"]; network == "xhttp" || n["xhttp-opts"] != nil {
			if reason := checkXHTTP(n); reason != "" {
				out.Notes["字段无效或不兼容"]--
				out.Notes[reason]++
				continue
			}
		} else if network != nil && network != "" && network != "ws" && network != "tcp" && network != "grpc" && network != "http" && network != "h2" {
			out.Notes["字段无效或不兼容"]--
			out.Notes["不支持的传输方式"]++
			continue
		}
		if n["dialer-proxy"] != nil {
			out.Notes["字段无效或不兼容"]--
			out.Notes["不支持链式出站"]++
			continue
		}
		if n["private-key"] != nil || n["certificate"] != nil {
			out.Notes["字段无效或不兼容"]--
			out.Notes["不兼容的 TLS 或证书配置"]++
			continue
		}
		verifyRequired := strings.EqualFold(fmt.Sprint(n["skip-cert-verify"]), "true")
		if v := n["name-cert-verify"]; v == nil || v == "" {
			delete(n, "name-cert-verify")
		} else if name, ok := v.(string); !ok || !supportsPin(n) || !validCertName(name) {
			out.Notes["字段无效或不兼容"]--
			out.Notes[badCertName]++
			continue
		}
		for k := range n {
			if !allowed[k] {
				delete(n, k)
			}
		}
		if !validTree(n, 0) {
			continue
		}
		n["port"] = port
		if supportsPin(n) && n["fingerprint"] != nil && n["fingerprint"] != "" {
			fp, _ := n["fingerprint"].(string)
			if _, err := fingerprint(fp); err != nil {
				out.Notes["字段无效或不兼容"]--
				out.Notes[errFingerprint.Error()]++
				continue
			}
		}
		if kind == "vmess" {
			if n["alterId"] == nil {
				n["alterId"] = 0
			}
			if n["cipher"] == nil {
				n["cipher"] = "auto"
			}
		}
		if adjustedInterval {
			out.Notes[hopIntervalNotice]++
		}
		if verifyRequired {
			out.VerifyRequired = append(out.VerifyRequired, len(out.Items))
			out.Notes["已忽略跳过证书校验的请求"]++
		}
		out.Items = append(out.Items, n)
		seen[name] = true
		out.Skipped--
		out.Notes["字段无效或不兼容"]--
	}
	if out.Notes["字段无效或不兼容"] == 0 {
		delete(out.Notes, "字段无效或不兼容")
	}
	if len(out.Items) == 0 {
		for reason, count := range out.Notes {
			if count == out.Skipped && (strings.HasPrefix(reason, "XHTTP") || reason == errFingerprint.Error() || reason == badCertName || reason == badHops) {
				return out, fmt.Errorf("%s（共 %d 个）", reason, count)
			}
		}
		if detail := skipSummary(out.Notes); detail != "" {
			return out, errors.New("未找到支持的节点：" + detail)
		}
		return out, errors.New("未找到支持的节点，请检查协议、名称、服务器和端口")
	}
	return out, nil
}

func skipSummary(notes map[string]int) string {
	grouped := make(map[string]int, len(notes))
	for k, n := range notes {
		if n > 0 {
			grouped[noteName(k)] += n
		}
	}
	if len(grouped) == 0 {
		return ""
	}
	keys := make([]string, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s %d 个", k, grouped[k]))
	}
	return strings.Join(parts, "、")
}

func makeProxy(n node, d C.Dialer) (proxy C.ProxyAdapter, err error) {
	bad := errors.New("节点参数无效或传输方式不兼容，请换一个节点")
	defer func() {
		if recover() != nil {
			proxy = nil
			err = bad
		}
	}()
	n = tlsNode(n)
	b := O.BasicOption{DialerForAPI: d}
	decoder := structure.NewDecoder(structure.Option{TagName: "proxy", WeaklyTypedInput: true, KeyReplacer: structure.DefaultKeyReplacer})
	switch n["type"] {
	case "hysteria2", "tuic":
		return newQUIC(n, d)
	case "ss":
		var v O.ShadowSocksOption
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewShadowSocks(v)
	case "trojan":
		var v O.TrojanOption
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewTrojan(v)
	case "vmess":
		var v O.VmessOption
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewVmess(v)
	case "vless":
		var v O.VlessOption
		if n["network"] == "xhttp" && checkXHTTP(n) != "" {
			return nil, bad
		}
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		if v.Network == "xhttp" {
			limitXHTTP(&v.XHTTPOpts)
		}
		v.BasicOption = b
		proxy, err = O.NewVless(v)
	case "socks5":
		var v O.Socks5Option
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewSocks5(v)
	case "http":
		var v O.HttpOption
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewHttp(v)
	case "anytls":
		var v O.AnyTLSOption
		if decoder.Decode(n, &v) != nil {
			return nil, bad
		}
		v.BasicOption = b
		proxy, err = O.NewAnyTLS(v)
	default:
		return nil, bad
	}
	if err != nil {
		return nil, bad
	}
	return proxy, nil
}
