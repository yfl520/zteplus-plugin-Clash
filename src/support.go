package main

import (
	"encoding/json"
	"runtime"
	"strconv"
	"time"
)

// Strict projection. Even keys in parsed configuration may contain private text.
type section = map[string]any

func protocolName(n node) string {
	kind, _ := n["type"].(string)
	switch kind {
	case "ss", "vmess", "vless", "http", "socks5", "trojan", "anytls", "tuic", "hysteria2":
		if n["network"] == "xhttp" {
			return kind + " + XHTTP"
		}
		return kind
	}
	return "其他"
}

func noteName(s string) string {
	switch s {
	case badHops, hopIntervalNotice, badCertName, "无法解析的链接", "字段无效或不兼容", "名称重复", "非公网地址", "不支持的协议", "已忽略跳过证书校验的请求",
		"不支持的插件", "不支持的传输方式", "不支持链式出站",
		"已跳过策略组或内置出站", "不支持链式出站 detour", "不支持启用 multiplex 的出站", "出站未启用 TCP", "仅支持 SOCKS5",
		"不兼容的 TLS 或证书配置", "不兼容的传输方式", "出站格式无效或超过 16 KiB", sbInvalid, sbUnsupported:
		return s
	case xhttpInvalid, xhttpTransport, xhttpALPN, xhttpSplit, "XHTTP 模式不支持，请使用 auto、packet-up、stream-up 或 stream-one":
		return "XHTTP 配置不兼容"
	case errFingerprint.Error():
		return "证书指纹无效"
	}
	return "其他"
}

func (a *app) support() section {
	a.mu.Lock()
	s, serial, warning := a.saved, a.serial.Load(), a.warning != ""
	h := a.health()
	failed := make(map[string]bool)
	for id := range a.issues {
		failed[id] = true
	}
	a.mu.Unlock()

	now := time.Now()
	page, last := a.events.read(now, 0)
	var version struct {
		Version  string
		Revision int
	}
	_ = json.Unmarshal(networkManifest, &version)
	env := section{
		"岚路":       version.Version,
		"修订号":      version.Revision,
		"平台":       runtime.GOOS + "/" + runtime.GOARCH,
		"Go":       runtime.Version(),
		"逻辑处理器上限":  runtime.GOMAXPROCS(0),
		"已加载宿主根证书": a.rootsLoaded,
		"配置有警告":    warning,
	}
	if cat, err := embeddedCatalog(); err == nil {
		env["规则快照"] = cat.info.Date
		env["规则提交"] = cat.info.Commit
	}
	m := a.metrics(false)
	resources := section{}
	for key, title := range map[string]string{
		"Uptime":               "运行秒数",
		"RSS":                  "常驻字节",
		"PeakRSS":              "峰值常驻字节",
		"Heap":                 "堆字节",
		"GoLimit":              "Go 软目标字节",
		"GC":                   "GC 次数",
		"Slots":                "已占槽位",
		"Capacity":             "槽位上限",
		"Active":               "活跃连接",
		"Opened":               "已建立连接",
		"Refused":              "满槽拒绝",
		"Failed":               "接入失败（含满槽拒绝）",
		"TelegramDirectFailed": "Telegram IP 直连失败（单独统计）",
		"IdleClosed":           "空闲回收",
		"Mappings":             "映射数",
		"MappingLimit":         "映射上限",
		"PoolFull":             "映射池满",
		"DNSRetried":           "DNS 重试",
		"DNSFailed":            "DNS 失败",
		"Hits":                 "合成应答",
		"Bypass":               "上游查询",
	} {
		resources[title] = m[key]
	}
	mode := map[string]string{"": "旧版", "community": "社区规则", "global": "全域名代理", "outside": "国内域名直连"}[s.Policy.Mode]
	auto := map[string]string{"": "关闭", "fallback": "故障切换", "fastest": "延迟优选"}[s.Plan.Auto]
	if s.Plan.isPool() {
		poolKind := map[string]string{"picks": "手动勾选", "favorites": "跟随收藏", "source": "指定订阅"}[s.Plan.Pool.Mode]
		auto = "多节点延迟优选（" + poolKind + "）"
	}
	backup := h != nil && !s.Plan.isPool() && h.Selected == s.Plan.Backup
	choice := "主节点"
	if s.Policy.Choice == "" {
		choice = "未选择"
	} else if s.Plan.isPool() {
		if h != nil && h.Selected != s.primary() {
			choice = "候选池节点"
		} else {
			choice = "启动节点"
		}
	} else if backup {
		choice = "备用节点"
	}
	policy := section{
		"分流模式":             mode,
		"全屋启用":             s.Policy.Enabled,
		"手动启用":             s.Manual.Enabled,
		"手动固定出口":           s.Plan.ManualExit != (pick{}),
		"设备规则数":            len(s.Plan.Devices),
		"应用策略数":            len(s.Plan.Groups),
		"自动选择":             auto,
		"统一延迟":             s.Plan.UnifiedDelay,
		"默认出口":             choice,
		"Telegram IP 代理开关": !s.Policy.DirectTelegram,
	}
	if s.Plan.isPool() {
		poolInfo := section{
			"候选数": len(s.poolCandidates(s.Plan)),
		}
		if h != nil {
			poolInfo["已测数"] = h.PoolTested
			poolInfo["近期可用数"] = h.PoolAlive
			poolInfo["冷却中数"] = h.PoolCooling
			poolInfo["状态"] = h.PoolState
			poolInfo["等待回收旧出口数"] = h.RetiredExits
			if h.LastSwitchReason != "" {
				poolInfo["上次切换原因"] = h.LastSwitchReason
			}
		}
		policy["自动优选"] = poolInfo
	}
	sources := section{}
	var summary []string
	target := s.primary()
	if s.Plan.isPool() && h != nil && h.Selected != (pick{}) {
		target = h.Selected
	} else if backup {
		target = s.Plan.Backup
	}
	if n := s.lookup(target); n != nil {
		policy["默认协议"] = protocolName(n)
	}
	for _, e := range page.Events {
		if e.Level == errorEvent {
			summary = append(summary, "最近错误（"+time.Unix(e.At, 0).UTC().Format(time.RFC3339)+"） "+e.Stage+" · "+e.Message+"。")
			break
		}
	}
	if warning {
		summary = append(summary, "存在配置警告，请检查总览。")
	}
	if !a.rootsLoaded {
		summary = append(summary, "未加载宿主根证书，仍会尝试现有信任库。")
	}
	if m["Refused"].(int64) > 0 {
		summary = append(summary, "启动后曾因满槽拒绝新连接，已有连接不受此限制影响。")
	}
	if m["Failed"].(int64) > m["Refused"].(int64) {
		summary = append(summary, "启动后曾出现满槽以外的接入失败。")
	}
	if m["DNSFailed"].(int64) > 0 {
		summary = append(summary, "启动后曾有上游 DNS 查询失败。")
	}
	if m["PoolFull"].(int64) > 0 {
		summary = append(summary, "启动后曾有 Fake-IP 映射分配失败。")
	}
	anyInsecure := false
	for i, src := range s.all() {
		id := "来源 " + strconv.Itoa(i+1)
		kinds, notes := map[string]int{}, map[string]int{}
		hopping, names := 0, 0
		for _, n := range src.Catalog.Items {
			kinds[protocolName(n)]++
			if n["ports"] != nil {
				hopping++
			}
			if n["name-cert-verify"] != nil || src.Pins[sbString(n["name"])].CertName != "" {
				names++
			}
		}
		for key, n := range src.Catalog.Notes {
			if n > 0 {
				notes[noteName(key)] += n
			}
		}
		if failed[src.ID] {
			summary = append(summary, id+" 定时更新失败，保留原配置。")
		}
		if src.AllowInsecure {
			anyInsecure = true
		}
		item := section{
			"在线":         src.URL != "",
			"经出口更新":      src.Options.Via,
			"更新间隔小时":     src.Interval,
			"更新失败":       failed[src.ID],
			"节点数":        len(src.Catalog.Items),
			"协议":         kinds,
			"跳过数":        src.Catalog.Skipped,
			"导入提示":       notes,
			"手动证书绑定数":    len(src.Pins),
			"指定证书校验名称数":  names,
			"端口跳跃节点数":    hopping,
			"允许跳过节点证书校验": src.AllowInsecure,
		}
		if src.Updated > 0 {
			item["上次更新"] = time.Unix(src.Updated, 0).UTC().Format(time.RFC3339)
		}
		sources[id] = item
	}
	if anyInsecure {
		summary = append(summary, "有来源已在本机开启跳过节点证书校验，仅影响该来源未绑定证书的节点，不用于订阅与测速站。")
	}
	policy["来源数"] = len(sources)
	check := section{"状态": "暂无当前配置的检测结果"}
	if last != nil && last.serial == serial && last.backup == backup {
		check = section{"检测时间": time.Unix(last.At, 0).UTC().Format(time.RFC3339), "上游 DNS": last.DNS, "默认出口": last.Exit}
		if last.Exit == "HTTPS 204" {
			check["取得连接毫秒"] = last.ConnectMS
			check["首次 HTTPS 204 总耗时毫秒"] = last.TotalMS
			if last.IPVersion == 4 || last.IPVersion == 6 {
				check["节点地址族"] = "IPv" + strconv.FormatInt(last.IPVersion, 10)
			}
		} else if last.Exit != "未选择" {
			summary = append(summary, "上次出口检测失败，"+last.Exit+"。")
		}
		if last.DNS == "未取得公网地址" {
			summary = append(summary, "上次 DNS 检测未取得公网地址。")
		}
	}
	if len(summary) == 0 {
		summary = append(summary, "摘要未发现异常。请结合事件和检测时间判断，未验证终端接管。")
	}
	return section{
		"生成时间": now.UTC().Format(time.RFC3339),
		"摘要":   summary,
		"环境":   env,
		"运行统计": resources,
		"策略":   policy,
		"来源":   sources,
		"最近检测": check,
		"事件":   page.Events,
	}
}
