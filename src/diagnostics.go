package main

import (
	"context"
	"time"
)

// Fixed destinations only. Never include subscription URLs or raw network errors.
type checkResult struct {
	Title, Detail string
	State         string
}

func (a *app) diagnose(ctx context.Context, enabled, manual bool, warning string, n node, serial int64, backup bool) any {
	l := &a.events
	l.mu.Lock()
	epoch := l.epoch
	l.mu.Unlock()
	sample := diagnosticSample{serial: serial, backup: backup, Exit: "未选择"}
	var checks []checkResult
	add := func(title, state, detail string) { checks = append(checks, checkResult{title, detail, state}) }
	if enabled {
		add("分流开关", "ok", "分流已启用，实际设备范围由宿主决定")
	} else {
		add("分流开关", "info", "全屋分流关闭，仍可手动检测节点")
	}
	if manual {
		add("手动代理", "ok", "仅允许指定设备使用，出口见策略页")
	}
	if a.rootsLoaded {
		add("宿主根证书", "ok", "启动时已读取可解析的证书，仍需验证节点和测速站的证书链")
	} else {
		add("宿主根证书", "warn", "启动时未从宿主证书文件加载根证书，仍会使用现有信任库")
	}
	if warning != "" {
		add("配置加载", "warn", warning)
	}
	dnsCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	ips, err := a.dial.resolver.LookupNetIP(dnsCtx, "ip", "www.gstatic.com")
	cancel()
	v4, v6 := false, false
	for _, ip := range ips {
		if public(ip) {
			if ip.Unmap().Is4() {
				v4 = true
			} else {
				v6 = true
			}
		}
	}
	switch {
	case err != nil || (!v4 && !v6):
		sample.DNS = "未取得公网地址"
		add("上游 DNS", "warn", "未取得公网地址，请检查宿主 DNS")
	case v4 && v6:
		sample.DNS = "IPv4 + IPv6"
		add("上游 DNS", "ok", "测试域名返回公网 IPv4 和 IPv6 地址")
	case v6:
		sample.DNS = "仅 IPv6"
		add("上游 DNS", "info", "测试域名仅返回公网 IPv6 地址")
	default:
		sample.DNS = "仅 IPv4"
		add("上游 DNS", "info", "测试域名仅返回公网 IPv4 地址")
	}
	var ms int64
	if n != nil {
		release, gateErr := a.probeGate.acquire(ctx, true, nil)
		var r map[string]int64
		var err error
		if gateErr != nil {
			err = gateErr
		} else {
			r, err = a.monitorProbe(ctx, n)
			release()
		}
		if err != nil {
			sample.Exit = failureStage("检测", err) + " · " + failureLabel(err)
			add("默认出口", "warn", sample.Exit)
		} else {
			ms = r["Millis"]
			if first, ok := r["FirstMillis"]; ok {
				ms = first
			}
			sample.Exit = "HTTPS 204"
			sample.TotalMS, sample.ConnectMS, sample.IPVersion = ms, r["ConnectMillis"], r["IPVersion"]
			add("默认出口", "ok", "通过所选出口访问 HTTPS 测试站点，返回 204")
		}
	} else {
		add("默认出口", "info", "尚未选择节点")
	}
	if a.failed.Load() > 0 {
		add("历史接入", "info", "曾出现接入失败或连接槽满，请结合总览和当前检测结果判断")
	}
	if ctx.Err() == nil && serial == a.serial.Load() {
		now := time.Now()
		sample.At = now.Unix()
		l.mu.Lock()
		defer l.mu.Unlock()
		if epoch != l.epoch {
			return map[string]any{"Checks": []checkResult{{"检测已过期", "日志已清空或出口发生切换，请重新检测", "info"}}}
		}
		l.last = &sample
		if sample.DNS == "未取得公网地址" {
			l.append(now, warnEvent, "DNS 检测", sample.DNS, 1)
		} else {
			l.append(now, infoEvent, "DNS 检测", sample.DNS, 1)
		}
		if sample.Exit != "未选择" {
			level := infoEvent
			if sample.Exit != "HTTPS 204" {
				level = errorEvent
			}
			l.append(now, level, "出口检测", sample.Exit, 1)
		}
	}
	return map[string]any{"Checks": checks, "Millis": ms}
}
