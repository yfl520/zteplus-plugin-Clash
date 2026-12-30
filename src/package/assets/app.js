"use strict";
const $ = (id) => document.getElementById(id);
const all = (q) => Array.from(document.querySelectorAll(q));
const set = (id, t) => ($(id).textContent = t);
const esc = (x) =>
  String(x ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
const paths = {
  strategy:
    "M3 5h3c6 0 6 14 12 14h3m-3-3 3 3-3 3M3 19h3c2 0 3-2 4-4m4-7c1-2 2-3 4-3h3m-3-3 3 3-3 3",
  check: "M21 12a9 9 0 1 1-4-7M8 11l4 4 9-11",
  add: "M12 5v14M5 12h14",
  home: "M3 3h7v10H3zM14 3h7v6h-7zM3 17h7v4H3zM14 13h7v8h-7z",
  node: "M9 3h6v6H9zM3 16h6v5H3zM15 16h6v5h-6zM12 9v4M6 16v-3h12v3",
  rss: "M4 4a16 16 0 0 1 16 16M4 10a10 10 0 0 1 10 10M4 16a2 2 0 1 1 0 4a2 2 0 1 1 0-4",
  rules: "M3 7h5m4 0h9M3 17h10m4 0h4M8 5h4v4H8zM13 15h4v4h-4z",
  flows:
    "M9 15l6-6M8 10l-3 3a4.25 4.25 0 0 0 6 6l3-3M10 8l3-3a4.25 4.25 0 0 1 6 6l-3 3",
  activity: "M2 12h5l3-9 4 18 3-9h5",
  transfer: "M7 20V4L3 8M7 4l4 4m6-4v16l-4-4m4 4 4-4",
  down: "M12 4v16m-6-6 6 6 6-6",
  up: "M12 20V4m-6 6 6-6 6 6",
  swap: "M3 8h17l-4-4M21 16H4l4 4",
  signal: "M4 20v-3m5 3v-7m5 7V9m5 11V4",
  pause: "M8 5v14M16 5v14",
  play: "M6 4v16l13-8z",
  file: "M14 2H5v20h14V7zM14 2v5h5M9 12h6M9 16h6",
};
function icon(k) {
  return (
    '<svg class="ico" aria-hidden="true" viewBox="0 0 24 24"><path d="' +
    paths[k] +
    '"/></svg>'
  );
}
all("[data-icon]").forEach((el) =>
  el.insertAdjacentHTML("afterbegin", icon(el.dataset.icon)),
);
const bytes = (n) => {
  let i = 0;
  while (n >= 1024 && i < 5) {
    i++;
    n /= 1024;
  }
  return (
    Number(n.toFixed(i && n < 100 ? 2 : 0)) +
    " " +
    ["B", "KiB", "MiB", "GiB", "TiB", "PiB"][i]
  );
};
const date = (n) =>
  n
    ? new Date(n * 1000).toLocaleString("zh-CN", {
        year: "numeric",
        month: "numeric",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      })
    : "暂无记录";
const duration = (n) =>
  n < 60
    ? n + " 秒"
    : n < 3600
      ? Math.floor(n / 60) + " 分钟"
      : Math.floor(n / 3600) + " 小时 " + Math.floor((n % 3600) / 60) + " 分";
const count = (n) => n.toLocaleString("zh-CN");
const tag = (value, color = "muted") =>
  '<span class="badge ' + color + '">' + esc(value) + "</span>";
const metric = (b) => {
  const [v, u] = bytes(b).split(" ");
  return v + " <small>" + u + "</small>";
};
let state,
  stats,
  busy = false,
  pausing = false,
  pendingNetwork,
  polling = false,
  dirty = false,
  page = "home",
  span = 150,
  timer,
  kind = "url",
  replacement = "",
  draft,
  batch = false,
  stop = false;
let matched = [],
  nodes = [],
  filtered = [],
  probeResults = new Map(), failures = new Map(),
  probeModeRevision = 0;
const active = () => nodes.find((n) => n.current);
const key = (n) =>
  JSON.stringify([
    n.src.ID,
    n.src.Updated,
    n.Name,
    n.TLS || "",
    n.TLSName || "",
    !!n.Pinned,
    n.PinRev || 0,
    !!n.Insecure,
    n.src.Options?.Family || "",
  ]);
const api = async (url, data) => {
  const slow = ["preview", "probe", "diagnose"].includes(url);
  const controller = slow ? new AbortController() : null;
  if (slow) pendingNetwork = controller;
  try {
    return await window.ZTEPlusSDK.api(
      url,
      data
        ? {
            method: "POST",
            signal: controller?.signal,
            headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
            body: JSON.stringify({ Serial: state.Serial, ...data }),
          }
        : { cache: "no-store" },
    );
  } finally {
    if (slow && pendingNetwork === controller) pendingNetwork = null;
  }
};
function notice(msg, err = false) {
  clearTimeout(timer);
  set("notice", msg);
  $("notice").hidden = !msg;
  $("notice").className = "hint " + (err ? "amber" : "good");
  if (msg && !err) timer = setTimeout(() => notice(""), 4800);
}
async function task(fn) {
  if (busy || pausing || !state) return;
  busy = true;
  document.body.classList.add("working");
  try {
    notice("");
    await fn();
  } catch (e) {
    if (e.name !== "AbortError") notice(e.message, true);
  } finally {
    busy = false;
    document.body.classList.remove("working");
  }
}
function pressed(group, btn) {
  all("#" + group + " button").forEach((b) =>
    b.setAttribute("aria-pressed", String(b === btn)),
  );
}
function navigate(id) {
  if (page === "nodes" && id !== "nodes") { stop = true; closePin(); }
  if (page === "flows" && id !== "flows") {
    if (stats) stats.Connections = null;
    $("sessions").replaceChildren();
    $("query").value = "";
    $("closePanel").hidden = true;
  }
  if (id !== "home") hidePassword();
  if (page === "logs" && id !== page) {
    resetExport();
    $("clearPanel").hidden = true;
  }
  page = id;
  if (id === "logs") loadEvents();
  pressed("nav", document.querySelector('#nav [data-tab="' + id + '"]'));
  all("main>section").forEach((s) => (s.hidden = s.id !== page));
  if (page === "flows") poll();
  if (page === "nodes") renderList();
  if (page === "home" && stats) renderStats();
}
all("[data-tab]").forEach((b) => (b.onclick = () => navigate(b.dataset.tab)));
all("[data-span]").forEach(
  (b) =>
    (b.onclick = () => {
      span = Number(b.dataset.span);
      pressed("range", b);
      if (stats) renderStats();
    }),
);
function chart(history) {
  const h = history.slice(-span),
    max = Math.max(1024, ...h.map((p) => Math.max(p.Up, p.Down)));
  const peak = Math.ceil(max / 1024) * 1024;
  const x = (i) => (600 * (span - h.length + i)) / (span - 1);
  let svg =
    '<svg viewBox="0 0 600 144" preserveAspectRatio="none" aria-hidden="true">';
  for (let i = 0; i <= 4; i++)
    svg +=
      '<path d="M0 ' +
      (6 + 33 * i) +
      'h600" stroke="var(--line)" stroke-dasharray="4 4"/>';
  for (const [k, color] of [
    ["Down", "var(--primary)"],
    ["Up", "var(--accent)"],
  ]) {
    if (!h.length) break;
    const pts = h.map(
      (p, i) => x(i).toFixed(1) + " " + (138 - (132 * p[k]) / peak).toFixed(1),
    );
    svg +=
      '<defs><linearGradient x1="0" y1="0" x2="0" y2="1" id="grad' +
      k +
      '"><stop stop-color="' +
      color +
      '" stop-opacity=".24"/><stop offset="1" stop-color="' +
      color +
      '" stop-opacity=".015"/></linearGradient></defs>';
    const line = "M" + pts.join(" L");
    svg +=
      '<path d="' +
      line +
      " V138 H" +
      x(0) +
      'Z" fill="url(#grad' +
      k +
      ')"/><path d="' +
      line +
      '" fill="none" stroke="' +
      color +
      '" stroke-linejoin="round" vector-effect="non-scaling-stroke" stroke-width="2.2"/>';
  }
  $("chart").innerHTML = svg + "</svg><small>" + bytes(peak) + "/s</small>";
  set("spanLabel", span === 30 ? "1 分钟前" : "5 分钟前");
}
function renderStats() {
  const m = stats;
  renderHealth();
  set("uptime", "已运行 " + duration(m.Uptime));
  if (page === "flows") return renderFlows();
  if (page !== "home") return;
  const p = m.History.at(-1) || { Up: 0, Down: 0 };
  for (const k of ["Up", "Down"]) {
    const id = k.toLowerCase();
    $(id + "Rate").innerHTML = metric(p[k]).replace("</small>", "/s</small>");
    set(id + "Total", (k === "Up" ? "↑ 上传 " : "↓ 下载 ") + bytes(m[k]));
  }
  chart(m.History);
  $("total").innerHTML = metric(m.Up + m.Down);
  set("active", count(m.Active));
  set("opened", "累计接入 " + count(m.Opened));
  set("failed", "接入失败 " + count(m.Failed));
  $("resources").hidden = !m.Capacity;
  if (m.Capacity) {
    set("profile", m.Profile ? m.Profile + "档" : "");
    set("slotUsage", count(m.Slots) + " / " + count(m.Capacity));
    set("heapUsage", bytes(m.Heap));
    set("rss", m.RSS ? bytes(m.RSS) : "—");
    set("peakRSS", m.PeakRSS ? bytes(m.PeakRSS) : "—");
    set("goLimit", m.GoLimit && m.GoLimit < 2 ** 60 ? bytes(m.GoLimit) : "未设置");
    set("poolUsage", count(m.Mappings) + " / " + count(m.MappingLimit));
    set("reaped", count(m.IdleClosed));
    set("refusals", count(m.Refused));
    set("poolErrors", count(m.PoolFull));
    set("dnsRetries", count(m.DNSRetried));
    set("dnsFailures", count(m.DNSFailed));
    set("collections", count(m.GC));
  }
  const sum = m.Hits + m.Bypass,
    pct = sum ? Math.round((1000 * m.Hits) / sum) / 10 : 0;
  $("hits").innerHTML = sum ? pct + " <small>% 代理</small>" : "—";
  $("ring").setAttribute("stroke-dasharray", pct + " 100");
  set("proxyDNS", "代理 " + count(m.Hits));
  set("directDNS", "上游 " + count(m.Bypass));
}
function quota(s) {
  const u = s.Usage,
    used = u.Upload + u.Download;
  return (
    (u.Total
      ? '<div class="quota"><div class="row between tiny"><span>' +
        bytes(used) +
        " / " +
        bytes(u.Total) +
        "</span><span>" +
        Math.round((100 * used) / u.Total) +
        '%</span></div><progress value="' +
        Math.min(used, u.Total) +
        '" max="' +
        u.Total +
        '"></progress></div>'
      : "") +
    "<small>" +
    (u.Expire
      ? date(u.Expire) + " 到期"
      : (s.Remote ? "更新于 " : "导入于 ") + date(s.Updated)) +
    "</small>"
  );
}
function hidePassword() {
  $("manualConfirm").hidden = true;
  $("manualPassword").value = "";
  $("manualSecret").hidden = true;
}
$("hidePassword").onclick = hidePassword;
window.addEventListener("pagehide", hidePassword);
function renderManual() {
  const m = state.Manual;
  const field = $("manualClient");
  if (!m.Enabled || field.dataset.saved !== m.Client) hidePassword();
  if (field.dataset.saved !== m.Client) {
    field.value = m.Client;
    field.dataset.saved = m.Client;
  }
  set("manualAddr", m.Host + " · 端口 " + m.Port);
  const exit = state.Plan.ManualExit;
  const manualNode = exit?.Name ? fromPick(exit) : actual();
  set("manualTarget", exit?.Name ? "固定出口 · " + targetLabel(exit) : "跟随默认出口");
  set("manualRisk", exit?.Name ? "固定出口未校验节点证书" : "跟随的默认出口未校验节点证书");
  $("manualRisk").hidden = !manualNode?.Insecure;
  set("manualUser", "SOCKS5 / HTTP　用户名 " + m.User);
  set("manualState", m.Enabled ? "已开启 · " + m.Client : "未开启");
  $("manualState").className = "badge " + (m.Enabled ? "green" : "muted");
  set("manualSave", m.Enabled ? "更新允许设备" : m.Configured ? "开启并沿用原密码" : "开启手动代理");
  $("manualSave").disabled = !active();
  $("manualOff").hidden = $("changeAuto").hidden = !m.Enabled;
  $("manualRotate").hidden = !m.Enabled;
  set("changeAuto", state.Policy.Enabled ? "仅关闭全屋分流" : "同时开启全屋分流");
}
function manualChange(Enable, Rotate = false) {
  return task(async () => {
    const Client = Rotate ? state.Manual.Client : $("manualClient").value.trim();
    if (Enable && !Client) return notice("请先填写使用代理的手机或电脑的 IPv4", true);
    const r = await api("manual", { Enable, Rotate, Client });
    if (r.Password || !Enable) hidePassword();
    if (Rotate || !Enable) $("manualClient").value = state.Manual.Client;
    if (draft) closeImport();
    try {
      await refresh();
    } finally {
      if (r.Password && page === "home" && !pausing) {
        $("manualPassword").value = r.Password;
        $("manualSecret").hidden = false;
      }
    }
    notice(!Enable ? "已关闭手动代理" : r.Password ? "请保存新密码，离开总览后不再显示" : "手动代理已开启，密码保持不变");
  });
}
$("manualSave").onclick = () => manualChange(true);
$("manualRotate").onclick = () => { $("manualConfirm").hidden = false; };
$("cancelRotate").onclick = () => { $("manualConfirm").hidden = true; };
$("confirmRotate").onclick = () => manualChange(true, true);
$("manualOff").onclick = () => manualChange(false);
$("changeAuto").onclick = () => task(() => write("save", {
  Policy: { ...state.Policy, Enabled: !state.Policy.Enabled },
}, state.Policy.Enabled ? "全屋分流已关闭，手动代理继续运行" : "已同时启用全屋分流"));
function renderState() {
  const p = state.Policy,
    s = state.Sources.find((s) => s.ID === state.Current);
  nodes = state.Sources.flatMap((src) =>
    src.Nodes.map((n) => ({
      ...n,
      src,
      starred: (state.Favorites || []).some(
        (p) => p.Source === src.ID && p.Name === n.Name,
      ),
      region: guess(n.Name),
      current: src.ID === state.Current && p.Choice === n.Name,
    })),
  );
  const n = active();
  renderExtras();
  const currentKeys = new Set(nodes.map(key));
  for (const cache of [probeResults, failures])
    for (const k of cache.keys()) if (!currentKeys.has(k)) cache.delete(k);
  renderManual();
  const manual = state.Manual.Enabled, running = manual || p.Enabled;
  $("mode").className = "badge " + (running ? "green" : "muted");
  set("mode", manual ? (p.Enabled ? "全屋 + 手动" : "仅手动代理") : p.Enabled ? "分流中" : "直连中");
  $("toggle").className = "btn" + (running ? "" : " primary");
  $("toggle").innerHTML = running
    ? icon("pause") + (manual ? "暂停全部" : "暂停分流")
    : icon("play") + "启用分流";
  $("toggle").disabled = pausing || (!running && !n);
  $("toggle").dataset.pause = String(running);
  $("welcome").hidden = !!nodes.length;
  const w = [
    state.Warning,
    ...state.Sources.filter((x) => x.LastError).map(
      (x) => x.Title + " · " + x.LastError,
    ),
  ]
    .filter(Boolean)
    .join("　");
  set("warning", w);
  $("warning").hidden = !w;
  renderHealth();
  if (!dirty) {
    $("ruleMode").value = p.Mode || "";
    updateModeHelp();
    $("builtin").checked = p.Builtin;
    $("telegramIP").checked = !p.DirectTelegram;
    $("directGames").checked = !!p.DirectGames;
    $("more").value = p.More;
    $("except").value = p.Except;
    $("saveRules").disabled = true;
  } else renderRuleSource();
  const old = $("filter").value;
  $("filter").replaceChildren(
    new Option("全部来源", ""),
    ...state.Sources.map((s) => new Option(s.Title, s.ID)),
  );
  if (state.Sources.some((s) => s.ID === old)) $("filter").value = old;
  renderList();
  renderLibrary();
  document.querySelector("main").hidden = false;
}
let refreshSequence = 0;
async function refresh() {
  const sequence = ++refreshSequence;
  const next = await api("status");
  if (sequence !== refreshSequence) return;
  if (state && state.Serial !== next.Serial) hideChecks();
  if (state && !!state.Plan.UnifiedDelay !== !!next.Plan.UnifiedDelay) {
    if (batch) stop = true;
    probeModeRevision++;
    probeResults.clear();
    failures.clear();
    $("poolRankPanel").hidden = true;
    if ($("trial")) set("trial", "");
  }
  state = next;
  renderState();
}
async function poll() {
  if (document.hidden || polling) return;
  polling = true;
  try {
    const details = page === "flows";
    const m = await api(details ? "metrics?details=1" : "metrics");
    if (!busy && !pausing && (!state || state.Serial !== m.Serial)) await refresh();
    if (page !== "flows") m.Connections = null;
    if (stats && JSON.stringify(stats.Health?.Selected) !== JSON.stringify(m.Health?.Selected)) hideChecks();
    stats = m;
    renderStats();
    $("offline").hidden = true;
  } catch (e) {
    $("offline").hidden = false;
  } finally {
    polling = false;
  }
}
async function write(path, data, msg, fromRules = false) {
  await api(path, data);
  if (path === "pin") {
    const node = nodes.find(n => n.src.ID === data.Source && n.Name === data.Policy.Choice);
    if (node) for (const cache of [probeResults, failures]) cache.delete(key(node));
  }
  if (fromRules) { dirty = false; set("ruleImportResult", ""); }
  if (draft) closeImport();
  await refresh();
  notice(msg);
}
$("toggle").onclick = async () => {
  if (!state || pausing) return;
  if (!state.Policy.Enabled && !state.Manual.Enabled) {
    return task(() => write(
      "save",
      { Policy: { ...state.Policy, Enabled: true } },
      "分流已启用",
    ));
  }
  // Pause stays available during a slow request, including batch testing.
  pausing = true;
  $("toggle").disabled = true;
  stop = true;
  pendingNetwork?.abort();
  try {
    await write("pause", {}, state.Manual.Enabled
      ? "手动连接已断开，请在应用内关闭代理。全屋新连接分流已暂停，已有分流连接可在连接页断开。"
      : "已暂停新连接分流，已有连接可在连接页断开");
    if (state.Warning) notice(state.Warning, true);
  } catch (e) {
    notice(e.message, true);
  } finally {
    pausing = false;
    $("toggle").disabled = !state.Policy.Enabled && !active();
  }
};
const probeMetric = (unified) => unified ? "优先使用统一延迟（失败时使用首次耗时）" : "首次 HTTPS 204 总耗时";
function probeLabel(r, labelFirst = false) {
  if (Number.isFinite(r.UnifiedMillis)) return "统一延迟 " + r.UnifiedMillis + " ms";
  const prefix = r.UnifiedFallback ? "已回退至首次 HTTPS 204 " : labelFirst ? "首次 HTTPS 204 " : "";
  return prefix + r.Millis + " ms";
}
function probeDetails(r) {
  const parts = [];
  if (Number.isFinite(r?.ConnectMillis)) parts.push("取得出站连接 " + r.ConnectMillis + " ms");
  if (Number.isFinite(r?.UnifiedMillis)) parts.push("首次 HTTPS 204 " + r.FirstMillis + " ms");
  return parts.join(" · ");
}
function result(n) {
  const r = probeResults.get(key(n));
  if (Number.isFinite(r?.Millis)) return probeLabel(r) + (r.IPVersion ? " · IPv" + r.IPVersion : "");
  return r || "尚未测试";
}
let index = 0;
const pageSize = 12;
function renderList() {
  const q = $("search").value.trim().toLowerCase(),
    id = $("filter").value;
  filtered = nodes.filter(
    (n) =>
      (!id || n.src.ID === id) &&
      (!$("familyFilter").value || $("familyFilter").value === n.Family) &&
      (!$("region").value || $("region").value === n.region) &&
      (!$("starsOnly").checked || n.starred) &&
      [n.Name, n.Kind, n.src.Title].some((v) => v.toLowerCase().includes(q)),
  );
  const score = (n) => probeResults.get(key(n))?.Millis ?? Infinity;
  if ($("sort").value === "latency")
    filtered.sort((a, b) => score(a) - score(b));
  if ($("sort").value === "name")
    filtered.sort((a, b) => a.Name.localeCompare(b.Name, "zh-CN"));
  set("nodeCount", filtered.length + " / " + nodes.length);
  const pages = Math.max(1, Math.ceil(filtered.length / pageSize));
  index = Math.max(0, Math.min(index, pages - 1));
  $("pager").hidden = pages === 1;
  $("prev").disabled = index === 0;
  $("next").disabled = index === pages - 1;
  set("pageNo", "第 " + (index + 1) + " / " + pages + " 页");
  matched = filtered;
  filtered = filtered.slice(index * pageSize, (index + 1) * pageSize);
  $("batch").disabled = !batch && !filtered.length;
  $("list").innerHTML =
    filtered
      .map(
        (n, i) => {
          const r = probeResults.get(key(n));
          const details = probeDetails(r);
          return '<article class="card nodeCard ' +
          (n.current ? "selected" : "") +
          '"><div class="row between"><b>' +
          esc(n.Name) +
          "</b>" +
          '<div class="row">' +
          (n.current ? tag("主节点", "blue") : "") +
          '<button type="button" class="star" aria-label="收藏节点" aria-pressed="' +
          n.starred +
          '" data-star="' +
          i +
          '">' +
          (n.starred ? "★" : "☆") +
          "</button></div>" +
          '</div><div class="row wrap">' +
          tag(n.Kind.toUpperCase(), "teal") +
          (n.PortHopping ? tag("端口跳跃") : "") +
          (n.Insecure ? tag("未校验节点证书", "amber") : "") +
          (n.Family ? tag(n.Family) : "") +
          "<small>" +
          esc(n.region) +
          " · " +
          esc(n.src.Title) +
          "</small></div>" +
          (n.TLS ? '<div class="row between wrap"><small>' + esc(n.TLS) + ' · ' + esc(n.TLSName) + '</small><button class="text" data-pin="' + i + '">证书设置</button></div>' : "") +
          (details ? "<small>" + esc(details) + "</small>" : "") +
          (n.VerifyRequired && !n.Insecure ? '<small class="amber">该节点要求跳过校验，岚路仍会验证证书</small>' : "") +
          (failures.has(key(n)) ? '<small class="hint amber probeError">' + esc(failures.get(key(n))) + "</small>" : "") +
          '<div class="row between"><span class="tiny ' +
          tone(n) +
          '">' +
          esc(result(n)) +
          '</span><div class="row"><button class="btn" data-test="' +
          i +
          '">测试</button><button class="btn" data-select="' +
          i +
          '" ' +
          (n.current ? "disabled" : "") +
          ">选用</button></div></div></article>";
        },
      )
      .join("") || '<div class="card empty">没有匹配的节点</div>';
}
$("prev").onclick = () => {
  index--;
  renderList();
};
$("next").onclick = () => {
  index++;
  renderList();
};
for (const id of ["search", "filter", "sort", "starsOnly", "region", "familyFilter"])
  $(id).oninput = () => {
    index = 0;
    renderList();
  };
async function handleProbeChange(error, probeKey) {
  // The host SDK exposes only the plugin's error message.
  if (error.message !== "配置有更新，请刷新后再操作" && error.message !== "测试方式已更新，请重新测试") return;
  if (batch) stop = true;
  if (probeKey) probeResults.delete(probeKey);
  else if ($("trial")) set("trial", "");
  renderList();
  renderHealth();
  try {
    await refresh();
  } catch {
    throw Error("配置已更新，请刷新页面后重新测试");
  }
  throw Error(probeKey ? "配置已更新，请重新测试" : "配置已更新，请重新预览后测试");
}
async function test(n) {
  const revision = probeModeRevision;
  const probeKey = key(n);
  const show = (value) => {
    probeResults.set(probeKey, value);
    const selected = actual();
    if (selected && probeKey === key(selected)) set("latency", result(n));
    renderList();
  };
  failures.delete(probeKey);
  show("测试中…");
  try {
    const r = await api("probe", {
      Source: n.src.ID,
      Policy: { Choice: n.Name },
    });
    if (revision === probeModeRevision) show(r);
  } catch (e) {
    await handleProbeChange(e, probeKey);
    if (revision !== probeModeRevision) return;
    if (e.name !== "AbortError") {
      let message = e.message || "节点测试未完成";
      if (!n.Insecure && n.CanSetName && message.startsWith("连接节点 · TLS 证书与域名不匹配"))
        message += "。若服务商确认校验名称与 SNI 不同，可在「证书设置」填写已核实的名称，或核实风险后在「订阅 → 设置」仅对此来源允许跳过节点证书校验。";
      else if (!n.Insecure && message.startsWith("连接节点 · TLS 证书链不受信任"))
        message += "。若确认服务商使用自签证书，可在核实风险后前往「订阅 → 设置」仅对此来源允许跳过节点证书校验。";
      failures.set(probeKey, message);
    }
    show(e.name === "AbortError" ? "已取消" : "测试失败");
    if (!batch) throw e;
  }
}
$("testCurrent").onclick = () => task(() => test(actual()));
let pinEdit;
function closePin() {
  pinEdit = null;
  $("certName").value = "";
  $("pinValue").value = "";
  $("pinPanel").hidden = true;
}
function savePin(clear) {
  return task(async () => {
    if (!pinEdit || pinEdit.Serial !== state.Serial)
      throw Error("配置有更新，请重新打开证书设置");
    const Fingerprint = clear ? "" : $("pinValue").value.trim();
    const CertName = clear || $("certNameRow").hidden ? "" : $("certName").value.trim();
    if (!clear && !Fingerprint && !CertName) throw Error("请填写已核实的证书信息");
    if (Fingerprint && CertName) throw Error("证书校验名称和指纹只能填写一项");
    await write("pin", { ...pinEdit, Fingerprint, CertName, ClearPin: clear },
      clear ? "已恢复来源的证书设置" : "证书设置已保存，对新连接生效。请重新测试节点");
    closePin();
  });
}
$("pinSave").onclick = () => savePin(false);
$("pinClear").onclick = () => savePin(true);
$("pinCancel").onclick = closePin;
$("list").onclick = (e) => {
  const b = e.target.closest("button");
  if (!b) return;
  if (b.dataset.pin != null) {
    const n = filtered[b.dataset.pin];
    closePin();
    pinEdit = { Serial: state.Serial, Source: n.src.ID, Policy: { Choice: n.Name } };
    set("pinName", n.src.Title + " / " + n.Name);
    set("pinMode", n.TLS + " · " + n.TLSName);
    $("certNameRow").hidden = !n.CanSetName;
    $("pinClear").hidden = !n.Pinned;
    $("pinPanel").hidden = false;
    $(n.CanSetName ? "certName" : "pinValue").focus();
    return;
  }
  if (b.dataset.star != null) {
    const n = filtered[b.dataset.star];
    return task(() =>
      write(
        "favorite",
        { Source: n.src.ID, Policy: { Choice: n.Name } },
        n.starred ? "已取消收藏" : "已收藏节点",
      ),
    );
  }
  if (b.dataset.test != null) return task(() => test(filtered[b.dataset.test]));
  const n = filtered[b.dataset.select];
  task(() =>
    write(
      "select",
      { Source: n.src.ID, Policy: { Choice: n.Name } },
      "已选用 " + n.Name + (state.Policy.Enabled || state.Manual.Enabled ? "" : "，当前仍为直连"),
    ),
  );
};
$("batch").onclick = () => {
  if (batch) {
    stop = true;
    if (pendingNetwork) pendingNetwork.abort();
    set("batch", "正在停止");
    return;
  }
  task(async () => {
    const size = Number($("batchRange").value);
    const group = (size === 10 ? filtered : matched).slice(0, size);
    batch = true;
    stop = false;
    try {
      for (const [i, n] of group.entries()) {
        if (stop) break;
        set("batch", "停止测试 " + (i + 1) + " / " + group.length);
        await test(n);
      }
    } finally {
      batch = false;
      $("batch").innerHTML = icon("signal") + "批量测试";
      renderList();
    }
  });
};

function importNotes(s) {
  const entries = Object.entries(s.Notes || {});
  if (!entries.length) return "";
  return '<small class="hint amber">' +
    entries.map(([reason, count]) => esc(reason) + " " + Number(count) + " 个").join(" · ") +
    "</small>";
}
function downloadForm(root, options = {}, local = false) {
  root.innerHTML =
    '<label>地址偏好<select class="family">' +
    '<option value="">双栈自动，IPv4 先试</option><option value="prefer6">双栈自动，IPv6 先试</option>' +
    '<option value="4">仅 IPv4</option><option value="6">仅 IPv6</option></select></label>' +
    '<small>用于节点连接和直连下载。经出口下载时，订阅域名的地址族由出口选择。</small>' +
    (local ? "" : '<label>订阅请求标识<select class="singBoxUA"><option value="">Clash / Mihomo（默认）</option><option value="1">sing-box</option></select></label>' +
    '<small>响应格式自动识别。服务商按客户端区分订阅时，可选择 sing-box。</small>' +
    '<label>更新路径<select class="via"><option value="">路由器直连</option><option value="1">当前默认出口</option></select></label>' +
    '<label>额外允许跳转的 HTTPS 域名<input class="redirect" maxlength="259" placeholder="可选，例如 cdn.example.org" autocomplete="off"></label>' +
    '<small>只填写可信域名，可带端口。经默认出口更新时，由出口解析订阅域名，路由器无法核验解析结果。暂停后不会改用直连。</small>');
  root.querySelector(".family").value = options.Family || "";
  if (local) return;
  root.querySelector(".singBoxUA").value = options.SingBoxUA ? "1" : "";
  root.querySelector(".via").value = options.Via ? "1" : "";
  root.querySelector(".redirect").value = options.Redirect || "";
}
function readOptions(root) {
  return {
    Family: root.querySelector(".family").value,
    SingBoxUA: root.querySelector(".singBoxUA")?.value === "1",
    Via: root.querySelector(".via")?.value === "1",
    Redirect: root.querySelector(".redirect")?.value.trim() || "",
  };
}
function renderLibrary() {
  set(
    "capacity",
    state.Sources.length + " / 8 个来源　·　" + nodes.length + " / 512 个节点",
  );
  $("library").innerHTML =
    state.Sources.map((s, i) => {
      const interval = s.Interval
        ? "每 " + s.Interval + " 小时更新"
        : "手动更新";
      return (
        '<article class="card stack" data-index="' +
        i +
        '"><div class="row wrap between"><div class="row wrap"><h2>' +
        icon(s.Remote ? "rss" : "file") +
        esc(s.Title) +
        "</h2>" +
        tag(s.Remote ? "在线订阅" : "本地导入", "teal") +
        (s.SingBox ? tag("sing-box JSON", "blue") : "") +
        (s.AllowInsecure ? tag("未校验节点证书", "amber") : "") +
        (s.ID === state.Current ? tag("当前来源", "blue") : "") +
        "</div><small>" +
        s.Nodes.length +
        " 个节点　·　" +
        interval +
        "</small></div>" +
        '<div class="meta">' +
        quota(s) + importNotes(s) +
        '</div><div class="row wrap"><button class="btn" data-action="browse">查看节点</button><button class="btn" data-action="renew">' +
        (s.Remote ? "更新订阅" : "重新导入") +
        '</button><button class="btn" data-action="edit">设置</button><button class="btn ghost" data-action="remove">删除</button></div><div class="editor stack" hidden></div></article>'
      );
    }).join("") ||
    '<div class="empty card">暂无订阅，点击上方「添加订阅」开始。</div>';
}
function closeImport(release = false) {
  const ticket = release ? draft?.Ticket : "";
  draft = null;
  replacement = "";
  $("importer").hidden = true;
  $("candidate").replaceChildren();
  for (const id of ["url", "yaml", "file", "title"]) $(id).value = "";
  if (ticket && state) api("cancel", { Ticket: ticket }).catch(() => {});
}
function chooseKind(k) {
  kind = k;
  pressed("kind", document.querySelector('[data-kind="' + k + '"]'));
  $("remote").hidden = k !== "url";
  $("local").hidden = k !== "yaml";
  downloadForm($("newOptions"), state.Sources.find((s) => s.ID === replacement)?.Options, k === "yaml");
}
for (const b of all("[data-kind]"))
  b.onclick = () => chooseKind(b.dataset.kind);
function addSource(src) {
  closeImport(true);
  navigate("sources");
  notice("");
  replacement = src?.ID || "";
  $("title").value = src?.Title || "";
  $("transport").open = false;
  set("importTitle", src ? "更新来源" : "添加订阅");
  $("importer").hidden = false;
  $("candidate").hidden = true;
  $("entry").hidden = false;
  $("kind").hidden = !!src;
  chooseKind(src ? "yaml" : "url");
  $("title").focus();
}
for (const b of all("[data-add]"))
  b.onclick = () => {
    if (!busy && state) addSource();
  };
$("cancel").onclick = () => closeImport(true);
$("file").onchange = async () => {
  const f = $("file").files[0];
  if (!f) return;
  $("yaml").value = "";
  if (f.size > 2 * 1024 * 1024) return notice("文件超过 2 MiB", true);
  try {
    const value = await f.text();
    if (f === $("file").files[0]) $("yaml").value = value;
  } catch {
    notice("无法读取文件", true);
  }
};
async function preview(data) {
  const d = await api("preview", data);
  closeImport();
  draft = d;
  const s = d.Preview,
    select = !state.Current || state.Current === s.ID;
  const prev = state.Policy.Choice,
    missing = select && prev && !s.Nodes.some((n) => n.Name === prev);
  $("entry").hidden = true;
  $("importer").hidden = false;
  $("candidate").hidden = false;
  set("importTitle", "确认导入 · " + s.Title);
  $("candidate").innerHTML =
    '<div class="row wrap">' +
    (s.SingBox ? tag("sing-box JSON", "blue") : "") +
    tag(s.Nodes.length + " 个已识别节点", "green") +
    tag("跳过 " + s.Skipped + " 个") +
    "</div>" + importNotes(s) +
    (missing
      ? '<div class="hint amber">原节点已不在订阅中，请选择新的出口，或取消并保留原配置。</div>'
      : "") +
    "<label>" +
    (select ? "出站节点" : "预览节点") +
    '<select id="choice"></select></label>' +
    "<small>" +
    (select
      ? state.Policy.Enabled || state.Manual.Enabled
        ? "确认后将更新正在使用的出口。"
        : "保存后继续直连，可在顶部启用分流。"
      : "本次只保存来源，不切换当前出口。") +
    " 测试会访问 www.gstatic.com。</small>" +
    '<div class="row wrap"><button class="btn primary" id="commit">确认导入</button><button class="btn" id="tryNode">测试节点</button><span id="trial"></span></div>';
  const choice = $("choice");
  choice.replaceChildren(
    ...s.Nodes.map(
      (n) => new Option(n.Name + " · " + n.Kind.toUpperCase() + (n.PortHopping ? " · 端口跳跃" : "") + (n.TLS ? " · " + n.TLS + " · " + n.TLSName : "") + (n.VerifyRequired ? " · 强制验证证书" : ""), n.Name),
    ),
  );
  if (missing) choice.add(new Option("请手动选定新节点", ""), 0);
  if (select && prev) choice.value = missing ? "" : prev;
  choice.onchange = () => {
    set("trial", "");
    $("commit").disabled = $("tryNode").disabled = !choice.value;
  };
  choice.onchange();
  const payload = () => ({
    Ticket: d.Ticket,
    Policy: { Choice: choice.value },
  });
  $("tryNode").onclick = () =>
    task(async () => {
      const name = choice.value;
      const revision = probeModeRevision;
      set("trial", "测试中…");
      try {
        const r = await api("probe", payload());
        if (revision === probeModeRevision && choice.value === name)
          set("trial", [probeDetails(r), probeLabel(r, true)].filter(Boolean).join(" · "));
      } catch (e) {
        await handleProbeChange(e);
        if (revision !== probeModeRevision) return;
        if (choice.value === name) set("trial", e.name === "AbortError" ? "已取消" : e.message || "测试失败");
        throw e;
      }
    });
  $("commit").onclick = () =>
    task(async () => {
      await write(
        "import",
        payload(),
        select ? "已导入 " + s.Title : "已添加备用来源，当前出口未变",
      );
      if (select) navigate("home");
    });
  $("importTitle").scrollIntoView({ block: "nearest" });
}
$("preview").onclick = () =>
  task(() =>
    preview({
      Source: replacement,
      Options: readOptions($("newOptions")),
      Title: $("title").value.trim(),
      [kind === "url" ? "URL" : "YAML"]: $(kind).value.trim(),
    }),
  );
$("library").onclick = (e) => {
  const b = e.target.closest("[data-action]");
  if (!b || busy) return;
  const card = b.closest("article"),
    s = state.Sources[card.dataset.index],
    box = card.querySelector(".editor");
  const Source = s.ID;
  switch (b.dataset.action) {
    case "browse":
      $("filter").value = Source;
      $("region").value = "";
      $("starsOnly").checked = false;
      $("familyFilter").value = "";
      index = 0;
      $("search").value = "";
      navigate("nodes");
      return;
    case "renew":
      if (!s.Remote) return addSource(s);
      return task(() => preview({ Source, Refresh: true }));
    case "edit":
      all(".editor").forEach((el) => {
        el.hidden = true;
        el.replaceChildren();
      });
      box.hidden = false;
      box.innerHTML =
        '<div class="pair"><label>名称<input maxlength="40" id="rename"></label>' +
        (s.Remote
          ? '<label>自动更新<select id="interval"><option value="0">关闭</option><option value="12">每 12 小时</option><option value="24">每 24 小时</option><option value="72">每 72 小时</option></select></label>'
          : "") +
        '</div><div id="editOptions" class="stack"></div>' +
        '<label class="row between inset"><span>允许跳过节点证书校验（仅此来源）</span><input class="toggle" type="checkbox" id="allowInsecure"></label>' +
        '<small>默认关闭，不跟随订阅设置。仅作用于此来源未单独绑定证书或校验名称的节点；订阅下载与测速站仍强制校验。开启后不再验证节点身份，存在中间人风险。</small>' +
        '<div class="inset stack" id="insecureConfirm" hidden>' +
        '<small class="amber">确认开启后，全屋经此来源出站的新连接将跳过节点 TLS 证书校验。仅建议在确认节点使用自签或中转错配证书时开启。</small>' +
        '<div class="row wrap"><button class="btn danger" data-action="applyInsecure">确认开启并保存</button><button class="btn" data-action="cancelInsecure">取消</button></div>' +
        '</div>' +
        '<div class="row"><button class="btn primary" data-action="apply">保存设置</button><button class="btn" data-action="cancel">取消</button></div>';
      downloadForm($("editOptions"), s.Options, !s.Remote);
      $("rename").value = s.Title;
      if (s.Remote) $("interval").value = s.Interval;
      $("allowInsecure").checked = !!s.AllowInsecure;
      $("allowInsecure").onchange = () => {
        if (!$("allowInsecure").checked) $("insecureConfirm").hidden = true;
      };
      return;
    case "apply":
      if (!s.AllowInsecure && $("allowInsecure").checked) {
        $("insecureConfirm").hidden = false;
        return;
      }
      return task(() =>
        write(
          "edit",
          {
            Source,
            Title: $("rename").value,
            Options: readOptions($("editOptions")),
            AllowInsecure: $("allowInsecure").checked,
            Interval: s.Remote ? Number($("interval").value) : 0,
          },
          "已保存来源设置",
        ),
      );
    case "applyInsecure":
      return task(() =>
        write(
          "edit",
          {
            Source,
            Title: $("rename").value,
            Options: readOptions($("editOptions")),
            AllowInsecure: true,
            Interval: s.Remote ? Number($("interval").value) : 0,
          },
          "已保存设置（此来源节点已允许跳过证书校验）",
        ),
      );
    case "cancelInsecure":
      $("allowInsecure").checked = false;
      $("insecureConfirm").hidden = true;
      return;
    case "remove":
      if (state.Current === Source && (state.Policy.Enabled || state.Manual.Enabled))
        return notice("请先切换到其他来源或暂停所有代理", true);
      box.hidden = false;
      box.innerHTML =
        '<div class="row wrap"><span>确认删除此来源和全部节点？</span><button class="btn danger" data-action="confirm">确认删除</button><button class="btn" data-action="cancel">取消</button></div>';
      return;
    case "confirm":
      return task(() => write("remove", { Source }, "已删除来源"));
    case "cancel":
      box.hidden = true;
      box.replaceChildren();
  }
};
function rules() {
  return {
    ...state.Policy,
    Mode: $("ruleMode").value,
    Builtin: $("builtin").checked,
    DirectTelegram: !$("telegramIP").checked,
    DirectGames: $("ruleMode").value !== "" && $("directGames").checked,
    More: $("more").value,
    Except: $("except").value,
  };
}
function renderRuleSource() {
  const info = state.Community;
  const legacy = $("ruleMode").value === "";
  $("useCommunity").hidden = !legacy || !info;
  $("ruleVersion").className = "badge " + (info ? "teal" : "amber");
  set("ruleVersion", info ? info.Date + " · " + info.Commit.slice(0, 7) : "规则不可用");
  $("ruleCounts").replaceChildren();
  if (info) {
    for (const [label,key] of [["国内","cn"],["代理","proxy"],["私有","private"]]) {
      const chip = document.createElement("span");
      chip.className = "badge blue";
      chip.textContent = label + " " + count(info.Counts[key]);
      $("ruleCounts").append(chip);
    }
  }
  set("ruleDetail", info
    ? (legacy ? "当前表单沿用旧版，切换后请先测试匹配并保存。" : "随插件离线更新，无需另行下载。") +
      " 共 " + Object.keys(info.Counts).length + " 份规则集，压缩后 " + bytes(info.Bytes) + "。"
    : "社区规则未通过校验，请检查安装包。仍可使用旧版模式。");
  $("gamesRow").hidden = legacy;
  set("domains", legacy ? count(state.Domains) + " 条" : "含旧版补充");
  set("builtinName", legacy ? "旧版指定域名" : "社区代理列表");
  $("builtinRow").hidden = !legacy && $("ruleMode").value !== "community";
}
function updateModeHelp() {
  const mode = $("ruleMode").value;
  set("modeHelp", mode === "global"
    ? "除本地、私有域名和自定义直连外全部代理。自建内网域名请加入直连。"
    : mode === "outside"
      ? "按 cn.mrs 国内域名库直连，其他域名会消耗代理流量。未按 IP 归属地判断，建议先测试常用站点。"
      : mode === "community"
        ? "精简代理列表兼容旧版常用域名。未收录的海外站点默认直连，可添加额外代理或选择「国内域名直连，其他代理」。"
        : "兼容原有分流范围。切换到社区规则后，应用组也将使用社区分类。");
  renderRuleSource();
}
$("useCommunity").onclick = () => {
  $("ruleMode").value = "community";
  $("builtin").checked = true;
  $("ruleMode").dispatchEvent(new Event("input"));
};
$("ruleFile").onchange = async () => {
  const f = $("ruleFile").files[0];
  if (!f) return;
  try {
    if (f.size > 512 * 1024) throw Error("规则文件超过 512 KiB");
    const text = await f.text();
    if ($("ruleFile").files[0] !== f) return;
    const dest = $($("ruleTarget").value);
    const list = new Set(dest.value.split(/[\s,，]+/).filter(Boolean));
    const count = list.size;
    let skipped = 0;
    for (const raw of text.split(/\r?\n/)) {
      if (!raw.trim() || /^\s*(?:#|payload:)/.test(raw)) continue;
      const line = raw.trim().replace(/^-\s+/, "").replace(/^['"]|['"]$/g, "");
      const [type, domain] = line.split(",").map(v => v.trim());
      if (domain !== undefined && !["DOMAIN","DOMAIN-SUFFIX"].includes(type)) { skipped++; continue; }
      const name = (domain ?? type).toLowerCase().replace(/^(?:\+|\*)\./, "").replace(/\.$/, "");
      if (!/^(?:[a-z0-9-]+\.)+[a-z0-9-]+$/.test(name) || /^[\d.]+$/.test(name)) { skipped++; continue; }
      list.add((type === "DOMAIN" ? "=" : "") + name);
    }
    const result = [...list].join("\n");
    if (new TextEncoder().encode(result).length > 65536) throw Error("合并后超过 64 KiB，原规则已保留");
    dest.value = result;
    dest.dispatchEvent(new Event("input"));
    set("ruleImportResult", "新增 " + (list.size - count) + " 条，跳过 " + skipped + " 条。尚未保存。");
  } catch(e) { notice(e.message, true); }
  finally { $("ruleFile").value = ""; }
};
for (const id of ["ruleMode", "more", "except", "builtin", "directGames", "telegramIP", "domain", "testIP"])
  $(id).oninput = () => {
    if (id === "ruleMode") updateModeHelp();
    set("match", "");
    if (id !== "domain" && id !== "testIP") {
      dirty = true;
      $("saveRules").disabled = false;
    }
  };
$("saveRules").onclick = () =>
  task(() => write("save", { Policy: rules() }, "规则已保存", true));
$("check").onclick = () =>
  task(async () => {
    const r = await api("check", {
      Policy: rules(),
      Domain: $("domain").value.trim(),
      Client: $("testIP").value.trim().toLowerCase().replaceAll("-", ":"),
    });
    $("match").innerHTML =
      "当前表单规则　" +
      (r.Proxy ? tag("走代理", "blue") : tag("直连", "teal")) +
      "　" +
      esc(r.Via) + (r.Rule ? " · " + esc(r.Rule) : "") +
      (r.Target?.Name ? " · " + esc(targetLabel(r.Target)) : "");
  });
function renderFlows() {
  const q = $("query").value.trim().toLowerCase();
  const rows = (stats?.Connections || []).filter((f) =>
    [f.Client, f.Host, f.Node].some((v) => v.toLowerCase().includes(q)),
  );
  set("flowCount", rows.length);
  $("sessions").innerHTML =
    rows
      .map(
        (f) =>
          '<div class="session"><div><b>' +
          esc(f.Host) +
          ":" +
          f.Port +
          "</b><small>" +
          esc(f.Client) +
          "　→　" +
          esc(f.Node) +
          " · " +
          esc(f.Via) +
          '</small></div><div class="tiny">' +
          duration(f.Age) +
          '</div><div class="tiny">↓ ' +
          bytes(f.Down) +
          "　↑ " +
          bytes(f.Up) +
          ' <button class="text disconnect" data-close="' +
          f.ID +
          '">断开</button></div></div>',
      )
      .join("") ||
    '<div class="empty">' +
      (q ? "没有匹配的连接" : "暂无正在转发的连接") +
      "</div>";
}
$("query").oninput = renderFlows;
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) poll();
});
poll();
setInterval(() => {
  poll();
  if (page === "logs" && !document.hidden) loadEvents();
}, 2000);
const areas = [
  ["香港", /🇭🇰|香港|港岛|九龙|hong\s*kong|\bhk[g]?\d*\b/i],
  ["台湾", /🇹🇼|台湾|台灣|台北|taiwan|\btw\d*\b/i],
  ["日本", /🇯🇵|日本|东京|東京|大阪|japan|\bjp\d*\b/i],
  ["新加坡", /🇸🇬|新加坡|狮城|singapore|\bsg\d*\b/i],
  ["美国", /🇺🇸|美国|美國|洛杉矶|西雅图|纽约|硅谷|\busa?\d*\b/i],
  ["韩国", /🇰🇷|韩国|首尔|korea|\bkr\d*\b/i],
  ["英国", /🇬🇧|英国|伦敦|london|\b(uk|gb)\d*\b/i],
  ["德国", /🇩🇪|德国|法兰克福|germany|\bde\d*\b/i],
  ["加拿大", /🇨🇦|加拿大|canada|\bca\d*\b/i],
  ["澳大利亚", /🇦🇺|澳大利亚|澳洲|悉尼|\bau\d*\b/i],
];
function guess(name) {
  return areas.find(([, r]) => r.test(name))?.[0] || "其他";
}
function tone(n) {
  const cached = probeResults.get(key(n));
  const x = typeof cached === "string" ? cached : cached?.Millis;
  return typeof x === "number"
    ? x < 150
      ? "fast"
      : x < 350
        ? "medium"
        : "slow"
    : x === "测试失败"
      ? "slow"
      : "";
}
const toPick = (n) => ({ Source: n.src.ID, Name: n.Name });
const fromPick = (p) =>
  p?.Source
    ? nodes.find((n) => n.src.ID === p.Source && n.Name === p.Name)
    : null;
const actual = () =>
  (stats?.Serial === state.Serial &&
    state.Plan.Auto &&
    fromPick(stats.Health?.Selected)) ||
  active();
const targetLabel = (p) => {
  const n = fromPick(p);
  return n ? n.src.Title + " / " + n.Name : "未选择";
};
const autoText = { "": "手动选择", fallback: "故障切换", fastest: "延迟优选" };
const poolModeText = { picks: "手动勾选", favorites: "跟随收藏", source: "指定订阅" };
function splitKeywordsJS(raw) {
  const seen = new Set();
  const out = [];
  for (const tok of String(raw || "").replace(/[,，|;；\r\n\t]+/g, " ").split(/\s+/)) {
    const k = tok.trim().toLowerCase();
    if (k && !seen.has(k)) {
      seen.add(k);
      out.push(k);
    }
  }
  return out;
}
function matchPoolNameJS(name, inc, exc) {
  const lower = String(name || "").toLowerCase();
  for (const ex of exc) if (lower.includes(ex)) return false;
  if (!inc.length) return true;
  return inc.some((k) => lower.includes(k));
}
const pickKey = (srcID, name) => JSON.stringify([srcID, name]);
function resolvePoolNodes(poolCfg) {
  if (!poolCfg) return { included: [], excluded: [] };
  if (poolCfg.Mode === "picks") {
    const set = new Set((poolCfg.Picks || []).map((p) => pickKey(p.Source, p.Name)));
    return {
      included: nodes.filter((n) => set.has(pickKey(n.src.ID, n.Name))),
      excluded: [],
    };
  }
  if (poolCfg.Mode === "favorites") {
    return {
      included: nodes.filter((n) => n.starred),
      excluded: [],
    };
  }
  if (poolCfg.Mode === "source") {
    const allSrc = nodes.filter((n) => n.src.ID === poolCfg.Source);
    const inc = splitKeywordsJS(poolCfg.Include);
    const exc = splitKeywordsJS(poolCfg.Exclude);
    const included = [];
    const excluded = [];
    for (const n of allSrc) {
      if (matchPoolNameJS(n.Name, inc, exc)) included.push(n);
      else excluded.push(n);
    }
    return { included, excluded };
  }
  return { included: [], excluded: [] };
}
const symbols = {
  google: "G",
  ai: "AI",
  games: "▦",
  media: "▶",
  dev: "{ }",
  social: "@",
  telegram: "TG",
};
const mark = (g) =>
  '<i class="appIcon ' + esc(g.ID) + '">' + esc(symbols[g.ID]) + "</i>";
let planDirty = false,
  basePlan = "";
function renderExtras() {
  $("report").hidden = true;
  state.Plan ??= {};
  state.Plan.Groups ??= {};
  state.Plan.Devices ??= {};
  state.Plan.Auto ??= "";
  state.Categories ??= [];
  const region = $("region"),
    prior = region.value;
  region.replaceChildren(
    new Option("全部地区", ""),
    ...Array.from(new Set(nodes.map((n) => n.region))).map(
      (x) => new Option(x, x),
    ),
  );
  if (nodes.some((n) => n.region === prior)) region.value = prior;
  const p = state.Plan;
  $("routeStrip").innerHTML = state.Categories.map(
    (g) => {
      const grpNode = fromPick(p.Groups[g.ID]);
      return (
        '<button data-edit="' +
        esc(g.ID) +
        '">' +
        mark(g) +
        "<span><b>" +
        esc(g.Title) +
        "</b><small>" +
        esc(p.Groups[g.ID]?.Name || "跟随默认") +
        (grpNode?.Insecure ? " · 未校验证书" : "") +
        "</small></span></button>"
      );
    },
  ).join("");
  set(
    "primaryRoute",
    "主节点　" + (active() ? targetLabel(toPick(active())) : "尚未选择"),
  );
  const insecureDevices = Object.values(p.Devices).filter(
    (v) => fromPick(v)?.Insecure,
  ).length;
  set(
    "summary",
    (p.Auto === "fastest" && p.Pool ? "多节点延迟优选（" + (poolModeText[p.Pool.Mode] || "") + "）" : autoText[p.Auto]) +
      "　·　" +
      Object.keys(p.Groups).length +
      " 个独立策略组　·　" +
      Object.keys(p.Devices).length +
      " 台指定设备" +
      (insecureDevices ? "　·　" + insecureDevices + " 台设备出口未校验证书" : ""),
  );
  if (!planDirty) resetPlan();
  else if (basePlan !== JSON.stringify(p))
    set("unsaved", "已保存策略有变更，请还原后重新编辑");
  const alerts = [];
  for (const s of state.Sources) {
    const u = s.Usage;
    if (!u) continue;
    if (u.Total && u.Upload + u.Download >= u.Total * 0.9)
      alerts.push(
        s.Title +
          " 已使用 " +
          Math.floor((100 * (u.Upload + u.Download)) / u.Total) +
          "% 流量",
      );
    if (u.Expire && u.Expire - Date.now() / 1000 < 7 * 86400)
      alerts.push(
        s.Title +
          (u.Expire <= Date.now() / 1000
            ? " 已到期"
            : " 将于 " + date(u.Expire) + " 到期"),
      );
  }
  $("alerts").hidden = !alerts.length;
  set("alerts", alerts.join("　·　"));
}
function renderHealth() {
  if (!state) return;
  const n = actual(),
    s = n?.src || state.Sources[0],
    p = state.Policy;
  $("exit").innerHTML = n
    ? "<h3>" +
      esc(n.Name) +
      '</h3><div class="row wrap">' +
      tag(n.Kind.toUpperCase(), "teal") +
      (n.Insecure ? tag("未校验节点证书", "amber") : "") +
      tag(n.Family || "域名") +
      tag(p.Enabled ? ({global:"全域名代理",outside:"国内直连",community:"社区代理列表"}[p.Mode] || "旧版指定域名") : state.Manual.Enabled ? "手动代理" : "待启用", p.Enabled || state.Manual.Enabled ? "blue" : "muted") +
      "</div>"
    : "<h3>尚未选择节点</h3>";
  $("testCurrent").disabled = !n;
  set("latency", n ? result(n) : "—");
  $("usage").innerHTML = s
    ? "<b>" + esc(s.Title) + "</b> · " + s.Nodes.length + " 个节点" + quota(s)
    : "<small>尚未导入</small>";

  const h = stats?.Serial === state.Serial ? stats?.Health : null;
  const isPool = state.Plan.Auto === "fastest" && !!state.Plan.Pool;
  $("poolSummary").hidden = !isPool;
  if (!isPool) $("poolRankPanel").hidden = true;
  $("autoResult").hidden = !state.Plan.Auto;
  if (isPool) {
    const running = p.Enabled || state.Manual.Enabled;
    const poolRes = resolvePoolNodes(state.Plan.Pool);
    const total = h?.PoolTotal ?? poolRes.included.length;
    const tested = h?.PoolTested ?? 0;
    const alive = h?.PoolAlive ?? 0;
    const stateLabel = !running
      ? "全屋分流已暂停"
      : h?.PoolState || "等待首次检测";
    set("poolStateLabel", "延迟优选 · " + stateLabel);
    set(
      "poolCounts",
      "候选 " + total + " · 已测 " + tested + " · 近期可用 " + alive,
    );
    const noteParts = [];
    if (h?.PrimaryMS >= 0) noteParts.push("当前出口 " + h.PrimaryMS + " ms · " + probeMetric(state.Plan.UnifiedDelay));
    if (h?.LastSwitchAt && h?.LastSwitchReason)
      noteParts.push("最近切换 " + date(h.LastSwitchAt) + "（" + h.LastSwitchReason + "）");
    else if (running && h && !h.InitialDone && total > 1)
      noteParts.push("首次检测未完成，当前仅在已测节点中优选");
    set("poolSwitchNote", noteParts.join("　·　") || "自动检测仅影响默认出口新连接");
    $("poolScanNow").disabled = !running;
    $("poolStopBtn").hidden = !running || !h?.Probing;
    const msg = !running
      ? "分流暂停，自动检测已停止"
      : stateLabel +
        "　·　候选 " +
        total +
        " · 已测 " +
        tested +
        " · 近期可用 " +
        alive +
        (h?.Checked ? "　·　" + date(h.Checked) : "");
    set("autoResult", msg);
  } else if (state.Plan.Auto) {
    const timing = (x) => (x < 0 ? "失败" : x + " ms");
    const msg = !p.Enabled && !state.Manual.Enabled
      ? "分流暂停，自动检测已停止"
      : h?.Checked
        ? h.Reason +
          "　·　主 " +
          timing(h.PrimaryMS) +
          "　备 " +
          timing(h.BackupMS) +
          " · " +
          probeMetric(state.Plan.UnifiedDelay) +
          "　·　" +
          date(h.Checked)
        : "等待首次检测";
    set("autoResult", msg);
    $("exit").insertAdjacentHTML(
      "beforeend",
      '<small class="health">' +
        esc(msg.split("　·　").slice(0, 2).join("　·　")) +
        "</small>",
    );
  }
  renderRisk();
}
function renderRisk() {
  const el = $("riskAlert");
  if (!state) {
    el.hidden = true;
    return;
  }
  const insecureSources = state.Sources.filter((s) => s.AllowInsecure);
  if (!insecureSources.length) {
    el.hidden = true;
    el.textContent = "";
    return;
  }
  const p = state.Policy;
  const plan = state.Plan || {};
  const groups = plan.Groups || {};
  const devices = plan.Devices || {};
  const mainNode = actual();
  const manualNode = plan.ManualExit?.Name ? fromPick(plan.ManualExit) : mainNode;
  set("manualRisk", plan.ManualExit?.Name ? "固定出口未校验节点证书" : "跟随的默认出口未校验节点证书");
  $("manualRisk").hidden = !manualNode?.Insecure;
  const groupHits = (state.Categories || []).filter((g) => fromPick(groups[g.ID])?.Insecure).length;
  const deviceHits = Object.values(devices).filter((v) => fromPick(v)?.Insecure).length;
  const poolInsecureCount =
    plan.Auto === "fastest" && plan.Pool
      ? resolvePoolNodes(plan.Pool).included.filter((n) => n.Insecure).length
      : 0;
  const activeHits = [];
  const configuredHits = [];
  if (mainNode?.Insecure) (p.Enabled ? activeHits : configuredHits).push("默认出口");
  if (groupHits) (p.Enabled ? activeHits : configuredHits).push(groupHits + " 个策略组");
  if (deviceHits) (p.Enabled ? activeHits : configuredHits).push(deviceHits + " 台指定设备");
  if (manualNode?.Insecure && (state.Manual.Enabled || plan.ManualExit?.Name))
    (state.Manual.Enabled ? activeHits : configuredHits).push(plan.ManualExit?.Name ? "手动固定出口" : "手动代理出口");
  const lines = ["风险提示：" + insecureSources.length + " 个来源已开启跳过节点证书校验。"];
  if (activeHits.length) lines.push("当前已启用出口配置命中：" + activeHits.join("、") + "。");
  if (configuredHits.length) lines.push("未启用出口配置另已选：" + configuredHits.join("、") + "。");
  if (poolInsecureCount > 0)
    lines.push("延迟优选候选范围包含 " + poolInsecureCount + " 个未校验节点证书的候选（仅当切换至对应节点时生效）。");
  if (!activeHits.length && !configuredHits.length && !poolInsecureCount)
    lines.push("当前使用中的出口均未命中该配置。");
  el.innerHTML = lines.map((line) => "<div>" + esc(line) + "</div>").join("");
  el.hidden = false;
}
async function loadPoolRank() {
  const revision = probeModeRevision;
  const data = await api("pool");
  if (revision !== probeModeRevision) return;
  if (!data.Active) {
    $("poolRankPanel").hidden = true;
    return;
  }
  $("poolRankPanel").hidden = false;
  set(
    "poolRankMeta",
    "状态：" +
      (data.State || "—") +
      "　·　候选 " +
      data.Total +
      " · 已测 " +
      data.Tested +
      " · 近期可用 " +
      data.Alive +
      (data.Cooling ? " · 冷却 " + data.Cooling : "") +
      (data.Checked ? "　·　最近检测 " + date(data.Checked) : "") +
      "　·　" + probeMetric(data.UnifiedDelay),
  );
  const statusMap = {
    current: ["当前", "blue"],
    ok: ["可用", "green"],
    stale: ["已过期", "muted"],
    cooldown: ["冷却中", "amber"],
    failed: ["失败", "amber"],
    untested: ["未测", "muted"],
  };
  $("poolRankList").innerHTML =
    (data.Rows || [])
      .map((r) => {
        const [label, color] = statusMap[r.Status] || ["未知", "muted"];
        const metricText =
          r.Millis >= 0
            ? r.Millis + " ms"
            : r.Status === "cooldown"
              ? "跳过 " + r.CooldownLeft + " 轮"
              : r.FailReason || "尚未测试";
        return (
          '<div class="poolRow"><div><b>' +
          esc(r.Name) +
          '</b> <small class="muted">' +
          esc(r.SourceTitle || "") +
          "</small>" +
          (r.Insecure ? " " + tag("未校验证书", "amber") : "") +
          '</div><div class="row wrap">' +
          tag(label, color) +
          "<small>" +
          esc(metricText) +
          (r.Checked ? " · " + esc(date(r.Checked)) : "") +
          "</small></div></div>"
        );
      })
      .join("") || '<small class="muted">暂无候选节点</small>';
}
$("poolScanNow").onclick = () =>
  task(async () => {
    await api("pool/scan", { Enable: false });
    await poll();
    if (!$("poolRankPanel").hidden) await loadPoolRank();
    notice("已触发立即检测");
  });
$("poolFullScan").onclick = () =>
  task(async () => {
    await api("pool/scan", { Enable: true });
    await poll();
    await loadPoolRank();
    notice("已开始全量检测");
  });
$("poolStopBtn").onclick = () =>
  task(async () => {
    await api("pool/stop", {});
    await poll();
    if (!$("poolRankPanel").hidden) await loadPoolRank();
    notice("已停止本轮检测");
  });
$("poolRankBtn").onclick = () =>
  task(async () => {
    await loadPoolRank();
    $("poolRankPanel").scrollIntoView({ block: "nearest" });
  });
$("poolRankRefresh").onclick = () => task(loadPoolRank);
$("poolRankClose").onclick = () => {
  $("poolRankPanel").hidden = true;
};
function options(el, p, empty, excludeMain = false) {
  el.replaceChildren(new Option(empty, ""));
  for (const n of nodes) {
    if (excludeMain && n.current) continue;
    const v = toPick(n);
    el.add(
      new Option(
        (n.starred ? "★ " : "") + n.src.Title + " / " + n.Name,
        JSON.stringify(v),
      ),
    );
  }
  if (p?.Name) {
    const val = JSON.stringify({ Source: p.Source, Name: p.Name });
    if (!Array.from(el.options).some((o) => o.value === val))
      el.add(new Option("节点不可用，请重新选择", val));
    el.value = val;
  }
}
function addDevice(ip = "", p = null) {
  const row = document.createElement("div");
  row.className = "device";
  row.innerHTML =
    '<input aria-label="设备 IPv4 或 MAC" placeholder="IPv4 或 MAC" autocomplete="off" maxlength="17"><select aria-label="设备出口"></select><button class="btn ghost">移除</button>';
  row.querySelector("input").value = ip;
  options(row.querySelector("select"), p, "直连");
  row.querySelector("button").onclick = () => {
    row.remove();
    markDirty();
  };
  $("devices").append(row);
}
function resetPlan() {
  const p = state.Plan;
  basePlan = JSON.stringify(p);
  $("groups").innerHTML = state.Categories.map(
    (g) =>
      '<article class="group"><div class="row">' +
      mark(g) +
      "<b>" +
      esc(g.Title) +
      '</b></div><select id="group-' +
      esc(g.ID) +
      '" aria-label="' +
      esc(g.Title) +
      '"></select><details><summary>' +
      (g.ID === "telegram" ? "专组域名" : state.Policy.Mode ? "社区规则来源" : g.Domains.split(" ").length + " 个域名") +
      "</summary><small>" +
      esc(state.Policy.Mode ? g.Domains : g.Domains.split(" ").join(" · ")) +
      "</small></details></article>",
  ).join("");
  for (const g of state.Categories)
    options($("group-" + g.ID), p.Groups[g.ID], "跟随默认");
  if (state.Policy.Mode && state.Policy.DirectGames) {
    const hint = document.createElement("small");
    hint.textContent = "已开启游戏平台域名直连，优先于此处的节点选择。";
    $("group-games").closest("article").append(hint);
  }
  $("devices").replaceChildren();
  for (const [ip, v] of Object.entries(p.Devices)) addDevice(ip, v);
  $("autoMode").value = p.Auto;
  $("minutes").value = p.Minutes || 3;
  $("unifiedDelay").checked = !!p.UnifiedDelay;
  $("poolScope").value = p.Auto === "fastest" && p.Pool ? p.Pool.Mode : "two";
  $("poolSource").replaceChildren(
    ...state.Sources.map((s) => new Option(s.Title + "（" + s.Nodes.length + "）", s.ID)),
  );
  if (p.Pool?.Source && state.Sources.some((s) => s.ID === p.Pool.Source)) {
    $("poolSource").value = p.Pool.Source;
  } else if (state.Current) {
    $("poolSource").value = state.Current;
  }
  $("poolInclude").value = p.Pool?.Include || "";
  $("poolExclude").value = p.Pool?.Exclude || "";
  $("poolPickSearch").value = "";
  poolSelectedSet = new Set(
    (p.Pool?.Mode === "picks" ? p.Pool.Picks || [] : []).map((x) =>
      pickKey(x.Source, x.Name),
    ),
  );
  options($("manualExit"), p.ManualExit, "跟随默认出口");
  options($("backup"), p.Backup, "请选择备用节点", true);
  renderPoolPickList();
  updatePoolEditor();
  markDirty(false);
}
let poolSelectedSet = new Set();
function readDraftPool() {
  if ($("autoMode").value !== "fastest") return null;
  const scope = $("poolScope").value;
  if (scope === "two") return null;
  if (scope === "picks") {
    const Picks = nodes
      .filter((n) => poolSelectedSet.has(pickKey(n.src.ID, n.Name)))
      .map(toPick);
    return { Mode: "picks", Picks };
  }
  if (scope === "favorites") return { Mode: "favorites" };
  return {
    Mode: "source",
    Source: $("poolSource").value,
    Include: $("poolInclude").value.trim(),
    Exclude: $("poolExclude").value.trim(),
  };
}
function renderPoolPickList() {
  const q = $("poolPickSearch").value.trim().toLowerCase();
  const list = nodes.filter(
    (n) =>
      !q ||
      n.Name.toLowerCase().includes(q) ||
      n.src.Title.toLowerCase().includes(q),
  );
  $("poolPickList").innerHTML =
    list
      .map((n) => {
        const id = pickKey(n.src.ID, n.Name);
        return (
          '<label><input type="checkbox" data-pool-pick="' +
          esc(id) +
          '"' +
          (poolSelectedSet.has(id) ? " checked" : "") +
          " /><span>" +
          esc(n.src.Title + " / " + n.Name) +
          (n.Insecure ? " · 未校验证书" : "") +
          "</span></label>"
        );
      })
      .join("") || '<small class="muted">没有匹配的节点</small>';
  set("poolPicksCount", "已选 " + poolSelectedSet.size + " 个");
}
function updatePoolEditor() {
  const mode = $("autoMode").value;
  const isFastest = mode === "fastest";
  $("poolScopeRow").hidden = !isFastest;
  const scope = isFastest ? $("poolScope").value : "two";
  const isMulti = isFastest && scope !== "two";
  $("backupRow").hidden = isMulti;
  $("poolConfig").hidden = !isMulti;
  $("poolPicksBox").hidden = scope !== "picks";
  $("poolFavBox").hidden = scope !== "favorites";
  $("poolSourceBox").hidden = scope !== "source";
  if (!isMulti) return;
  const draftPool = readDraftPool();
  const { included, excluded } = resolvePoolNodes(draftPool);
  set("poolPicksCount", "已选 " + poolSelectedSet.size + " 个");
  set(
    "poolPreviewSummary",
    "候选预览：入选 " + included.length + " 个" + (excluded.length ? "，排除 " + excluded.length + " 个" : ""),
  );
  const sampleNames = (arr) =>
    arr
      .slice(0, 12)
      .map((n) => n.src.Title + " / " + n.Name)
      .join("、") + (arr.length > 12 ? " 等共 " + arr.length + " 个" : "");
  set(
    "poolPreviewIncluded",
    included.length ? "入选：" + sampleNames(included) : "入选：暂无符合条件的节点（至少需要 2 个）",
  );
  set(
    "poolPreviewExcluded",
    excluded.length ? "排除：" + sampleNames(excluded) : "",
  );
  const startEl = $("poolStart");
  const prevVal = startEl.value;
  startEl.replaceChildren();
  for (const n of included) {
    startEl.add(
      new Option(n.src.Title + " / " + n.Name, JSON.stringify(toPick(n))),
    );
  }
  const curPick = active() ? JSON.stringify(toPick(active())) : "";
  if (prevVal && Array.from(startEl.options).some((o) => o.value === prevVal)) {
    startEl.value = prevVal;
  } else if (curPick && Array.from(startEl.options).some((o) => o.value === curPick)) {
    startEl.value = curPick;
  } else if (startEl.options.length > 0) {
    startEl.selectedIndex = 0;
  }
}
$("poolPickSearch").oninput = () => renderPoolPickList();
$("poolPickList").onchange = (e) => {
  const cb = e.target.closest("[data-pool-pick]");
  if (!cb) return;
  const id = cb.dataset.poolPick;
  if (cb.checked) poolSelectedSet.add(id);
  else poolSelectedSet.delete(id);
  updatePoolEditor();
  markDirty();
};
$("poolFillExclude").onclick = () => {
  $("poolExclude").value = "剩余 流量 到期 官网 公告 倍率";
  updatePoolEditor();
  markDirty();
};
function markDirty(value = true) {
  planDirty = value;
  const mode = $("autoMode").value;
  const isMulti = mode === "fastest" && $("poolScope").value !== "two";
  $("minutes").disabled = !mode;
  $("backup").disabled = !mode || isMulti;
  updatePoolEditor();
  $("savePlan").disabled = !value;
  set("unsaved", value ? "修改尚未生效" : "设置已保存");
  set(
    "customCount",
    all("#groups select").filter((s) => s.value).length +
      " / " +
      state.Categories.length +
      " 组已指定节点",
  );
}
$("strategy").oninput = (e) => {
  if (e.target.id === "poolPickSearch") return;
  markDirty();
};
$("addDevice").onclick = () => {
  if ($("devices").childElementCount >= 32)
    return notice("最多 32 台设备", true);
  addDevice();
  markDirty();
  $("devices").lastElementChild.firstElementChild.focus();
};
$("resetPlan").onclick = resetPlan;
$("savePlan").onclick = () =>
  task(async () => {
    if (basePlan !== JSON.stringify(state.Plan))
      throw Error("策略已在其他页面更新，请点击还原后重新编辑");
    const p = { Auto: $("autoMode").value, Minutes: Number($("minutes").value), UnifiedDelay: $("unifiedDelay").checked, Groups: {}, Devices: {} };
    if ($("manualExit").value) p.ManualExit = JSON.parse($("manualExit").value);
    let Start;
    if (p.Auto === "fastest" && $("poolScope").value !== "two") {
      p.Pool = readDraftPool();
      const { included } = resolvePoolNodes(p.Pool);
      if (included.length < 2) throw Error("启用多节点延迟优选至少需要 2 个候选节点");
      if (!$("poolStart").value) throw Error("请先指定候选池内的启动节点");
      Start = JSON.parse($("poolStart").value);
    } else if (p.Auto) {
      if (!$("backup").value) throw Error("请选择备用节点");
      p.Backup = JSON.parse($("backup").value);
    }
    for (const g of state.Categories) {
      const v = $("group-" + g.ID).value;
      if (v) p.Groups[g.ID] = JSON.parse(v);
    }
    for (const row of all(".device")) {
      const ip = row.querySelector("input").value.trim().toLowerCase().replaceAll("-", ":");
      if (!/^(?:\d{1,3}(?:\.\d{1,3}){3}|(?:[a-f0-9]{2}:){5}[a-f0-9]{2})$/.test(ip) || ip in p.Devices)
        throw Error("请检查设备地址是否有效或重复");
      p.Devices[ip] = JSON.parse(row.querySelector("select").value || "{}");
    }
    await api("plan", Start ? { Plan: p, Start } : { Plan: p });
    planDirty = false;
    if (draft) closeImport();
    await refresh();
    notice("策略已保存，将用于新连接");
  });
$("routeStrip").onclick = (e) => {
  const b = e.target.closest("[data-edit]");
  if (!b) return;
  navigate("strategy");
  $("group-" + b.dataset.edit).focus();
};
$("sessions").onclick = (e) => {
  const b = e.target.closest("[data-close]");
  if (!b) return;
  const f = stats.Connections?.find((x) => x.ID === Number(b.dataset.close));
  if (!f) return;
  set("closeLabel", "断开 " + f.Client + " → " + f.Host + " 的这条连接？");
  $("closePanel").hidden = false;
  const serial = stats.Serial;
  $("confirmClose").onclick = () =>
    task(async () => {
      try {
        await api("disconnect", { Connection: f.ID, Serial: serial });
        notice("已断开，应用可能自动重连");
        await poll();
      } finally {
        $("closePanel").hidden = true;
      }
    });
  $("closePanel").scrollIntoView({ block: "nearest" });
};
$("cancelClose").onclick = () => ($("closePanel").hidden = true);
function hideChecks() {
  for (const id of ["report", "logResult"]) {
    $(id).hidden = true;
    $(id).replaceChildren();
  }
}
function runCheck(el) {
  task(async () => {
    resetExport();
    hideChecks();
    el.hidden = false;
    el.textContent = "正在检查上游 DNS 和默认出口…";
    try {
      const r = await api("diagnose", {});
      if (page === "logs") loadEvents(true);
      el.innerHTML = r.Checks.map(
        (c) =>
          '<div class="row wrap">' +
          tag(
            c.Title,
            c.State === "warn" ? "amber" : c.State === "ok" ? "green" : "blue",
          ) +
          "<span>" +
          esc(c.Detail) +
          "</span>" +
          (c.Title === "默认出口" && c.State === "ok" && Number.isFinite(r.Millis)
            ? tag("首次 HTTPS 204 " + r.Millis + " ms", "teal")
            : "") +
          "</div>",
      ).join("");
    } catch (e) {
      el.textContent = "诊断未完成";
      throw e;
    }
  });

}
$("diagnose").onclick = () => runCheck($("report"));
$("logCheck").onclick = () => runCheck($("logResult"));

let eventVersion = 0, eventRows = [], eventFilter = "", eventLimit = 40;
let eventRequest = 0, detailOn = false, refreshingEvents = false;
function renderEvents() {
  const rows = eventRows.filter((r) => !eventFilter || r.Level === eventFilter);
  set("eventCount", rows.length + " / " + eventRows.length);
  const list = $("eventList");
  const frag = document.createDocumentFragment();
  for (const r of rows.slice(0, eventLimit)) {
    const row = document.createElement("div");
    row.className = "logRow";
    const add = (tag, text, style = "") => {
      const el = document.createElement(tag);
      el.className = style;
      el.textContent = text;
      row.append(el);
    };
    const t = new Date(r.At * 1000);
    add("time", (t.getMonth() + 1) + "/" + t.getDate() + " " + t.toLocaleTimeString("zh-CN", { hour12: false }));
    add("span", r.Level, "badge " + (r.Level === "错误" ? "amber" : r.Level === "警告" ? "blue" : "muted"));
    add("b", r.Stage);
    add("span", r.Message + (r.Count > 1 ? " × " + r.Count : ""));
    frag.append(row);
  }
  list.replaceChildren(frag);
  if (!rows.length) list.textContent = eventFilter ? "没有符合筛选的事件" : "暂无事件，出现异常后会在这里显示。";
  $("moreEvents").hidden = rows.length <= eventLimit;
}
async function loadEvents(force = false) {
  if (refreshingEvents && !force) return;
  const id = ++eventRequest;
  refreshingEvents = true;
  try {
    const data = await api("events?since=" + (force ? 0 : eventVersion));
    if (id !== eventRequest) return;
    if (data.Events) {
      eventRows = data.Events;
      eventVersion = data.Version;
      renderEvents();
    }
    detailOn = data.Remaining > 0;
    $("detailLog").disabled = false;
    set("detailLog", detailOn ? "停止详细记录" : "详细记录 10 分钟");
    set("logLive", detailOn ? "剩余 " + duration(data.Remaining) : "每 2 秒刷新 · 最新在前");
  } catch {
    if (id === eventRequest) set("logLive", "刷新失败，正在重试");
  } finally {
    if (id === eventRequest) refreshingEvents = false;
  }
}
all("#levels button").forEach((button) => {
  button.onclick = () => {
    pressed("levels", button);
    eventFilter = button.dataset.level;
    eventLimit = 40;
    renderEvents();
  };
});
$("moreEvents").onclick = () => {
  eventLimit += 40;
  renderEvents();
};
$("detailLog").onclick = () => task(async () => {
  await api("events/detail", { Enable: !detailOn });
  await loadEvents(true);
});
$("clearLog").onclick = () => { $("clearPanel").hidden = false; };
$("clearNo").onclick = () => { $("clearPanel").hidden = true; };
$("clearYes").onclick = () => task(async () => {
  await api("events/clear", {});
  resetExport();
  hideChecks();
  $("clearPanel").hidden = true;
  eventRows = [];
  eventVersion = 0;
  renderEvents();
  await loadEvents(true);
});

let snapshot, format = "md", exportRequest = 0;
function resetExport() {
  exportRequest++;
  snapshot = null;
  $("exportText").value = "";
  set("logSummary", "");
  $("exportPanel").hidden = true;
}
function markdown(r) {
  const lines = ["# 岚路诊断报告", "", r.生成时间, "", "## 摘要", ...r.摘要.map((v) => "- " + v)];
  function write(obj, indent = "") {
    const pairs = Object.entries(obj);
    if (!pairs.length) lines.push(indent + "- 无");
    for (const [key, v] of pairs) {
      if (typeof v === "object") {
        lines.push(indent + "- " + key);
        write(v, indent + "  ");
      } else {
        lines.push(indent + "- " + key + "　" + (typeof v === "boolean" ? (v ? "是" : "否") : v));
      }
    }
  }
  for (const key of ["环境", "运行统计", "策略", "来源", "最近检测"]) {
    lines.push("", "## " + key);
    write(r[key]);
  }
  lines.push("", "## 事件（UTC，最新在前）");
  if (!r.事件.length) lines.push("- 无");
  for (const e of r.事件) {
    lines.push("- " + new Date(e.At * 1000).toISOString() + " · " + e.Level + " · " + e.Stage + " · " + e.Message + (e.Count > 1 ? " × " + e.Count : ""));
  }
  return lines.join("\n") + "\n";
}
function showExport() {
  if (!snapshot) return;
  $("exportText").value = format === "md" ? markdown(snapshot) : JSON.stringify(snapshot, null, 2);
  set("saveExport", "下载 " + (format === "md" ? "Markdown" : "JSON"));
  set("logSummary", snapshot.摘要.join("\n"));
  $("exportPanel").hidden = false;
}
all("#formats button").forEach((button) => {
  button.onclick = () => {
    pressed("formats", button);
    format = button.dataset.format;
    showExport();
  };
});
$("logPreview").onclick = () => task(async () => {
  resetExport();
  const id = exportRequest;
  const host = async () => {
    try {
      const v = (await window.ZTEPlusSDK.context()).version;
      if (typeof v === "string" && /^v?\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(v)) return v;
    } catch {}
    return "未知";
  };
  const [report, version] = await Promise.all([
    api("support"),
    Promise.race([host(), new Promise((resolve) => setTimeout(() => resolve("未知"), 1500))]),
  ]);
  if (id !== exportRequest) return;
  report.环境.ZTEPlus = version;
  snapshot = report;
  showExport();
});
$("hideExport").onclick = resetExport;
$("selectExport").onclick = () => $("exportText").select();
$("saveExport").onclick = () => {
  if (!snapshot) return;
  const type = format === "md" ? "text/markdown" : "application/json";
  const blob = new Blob([$("exportText").value], { type: type + ";charset=utf-8" });
  const link = document.createElement("a");
  link.href = URL.createObjectURL(blob);
  link.download = "lanroute-" + snapshot.生成时间.replace(/[^0-9T]/g, "") + "." + format;
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(link.href), 30000);
};
