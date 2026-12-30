// Optional local end-to-end test. Only synthetic data and loopback connections.
const fs = require("node:fs"),
  os = require("node:os"),
  path = require("node:path"),
  assert = require("node:assert/strict");
const { spawn, execFileSync } = require("node:child_process");
const root = path.resolve(__dirname, "..");
const host = path.resolve(process.env.ZTEPLUS_SOURCE || path.join(root, "../zteplus"));
const { chromium } = require(path.join(host, "site/node_modules/playwright"));
process.chdir(root);
fs.mkdirSync("dist", { recursive: true });
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lanroute-ui-"));
const exe = path.join(
  dir,
  process.platform === "win32" ? "route.exe" : "route",
);
execFileSync("go", ["-C", "src", "build", "-o", exe, "."]);
const child = spawn(exe, [], {
  windowsHide: true,
  env: {
    ...process.env,
    RPKG_DATA_DIR: dir,
    RPKG_PKG_DIR: path.resolve("src/package"),
    RPKG_LAN_IP: "127.0.0.2",
    RPKG_UPSTREAM_DNS: "127.0.0.1:49511",
  },
  stdio: "inherit",
});
(async () => {
  let browser;
  try {
    browser = await chromium.launch();
    const page = await browser.newPage({
      viewport: { width: 1010, height: 940 },
      locale: "zh-CN",
    });
    page.setDefaultTimeout(5000);
    const errors = [];
    page.on("pageerror", (e) => errors.push(String(e)));
    const origin = "http://127.0.0.1:9187";
    const localOnly = (r) => {
      const url = new URL(r.request().url());
      if (url.origin !== origin) {
        errors.push("external request blocked");
        return r.abort();
      }
      if (url.pathname === "/api/v1/rpkg-sdk/context")
        return r.fulfill({ json: { version: "2.3.1", lan_ip: "do-not-leak", usb_mount: "secret-store" } });
      if (url.pathname.startsWith("/api/v1/rpkg-sdk/"))
        return r.fulfill({
          path:
            path.join(host, "src/zteplus/internal/server/assets/rpkg-") +
            path.basename(url.pathname),
        });
      return r.continue();
    };
    await page.route("**/*", localOnly);
    assert.equal(child.exitCode, null);
    await page.route(
      origin + "/metrics",
      (r) => r.fulfill({ status: 503, body: "offline" }),
      { times: 1 },
    );
    await page.goto(origin + "/");
    await page.waitForSelector("#offline");

    const ready = () =>
      page.waitForSelector("body:not(.working) main:not([hidden])", {
        state: "attached",
      });
    const tab = async (t) => {
      await ready();
      await page.click('#nav [data-tab="' + t + '"]');
    };
    const fit = async (t) =>
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
        t + " overflows",
      );
    const click = async (s) => {
      await page.click(s);
      await ready();
    };
    const add = async (title) => {
      await click("header [data-add]");
      await click("[data-kind=yaml]");
      await page.fill("#title", title);
      await page.fill(
        "#yaml",
        "proxies:\n  - {name: Demo 01, type: socks5, server: node.example.org, port: 1080}",
      );
      await click("#preview");
      await page.waitForSelector("#commit");
      assert.equal(await page.inputValue("#choice"), "Demo 01");
      await click("#commit");
    };
    await page.waitForSelector("#welcome");
    assert.equal(await page.isVisible("#offline"), false);
    await click("header [data-add]");
    await page.click("#transport summary");
    assert.equal(await page.inputValue("#newOptions .singBoxUA"), "");
    await page.selectOption("#newOptions .singBoxUA", "1");
    await click("[data-kind=yaml]");
    assert.match(await page.getAttribute("#file","accept"), /\.json/);
    await page.setInputFiles("#file", {
      name: "sample.json", mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify({outbounds:[
        {type:"selector",tag:"auto",outbounds:["JSON example"]},
        {type:"socks",tag:"JSON example",server:"example.org",server_port:1080},
        {type:"hysteria2",tag:"Hop",server:"example.org",server_ports:["5000:6000"],hop_interval:"2s",hop_interval_max:"",password:"demo",tls:{enabled:true}},
        {type:"hysteria2",tag:"Fixed",server:"example.org",server_port:443,server_ports:[],hop_interval:"",password:"demo",tls:{enabled:true}},
      ]})),
    });
    await page.waitForFunction(() => document.querySelector("#yaml").value.includes("JSON example"));
    await click("#preview");
    await page.waitForSelector("#commit");
    assert.equal(await page.inputValue("#choice"), "JSON example");
    assert.match(await page.textContent("#choice"), /Hop · HYSTERIA2 · 端口跳跃/);
    const fixed = await page.textContent('#choice option[value="Fixed"]');
    assert.match(fixed, /Fixed · HYSTERIA2/);
    assert.doesNotMatch(fixed, /端口跳跃/);
    const adjusted = /已将不足 5 秒的跳跃间隔调至 5 秒 1 个/;
    assert.match(await page.textContent("#candidate"), adjusted);
    assert.match(await page.textContent("#candidate"), /sing-box JSON/);
    assert.match(await page.textContent("#candidate"), /跳过 1 个/);
    await click("#commit");
    await tab("sources");
    assert.match(await page.textContent("#library"), /sing-box JSON/);
    assert.match(await page.textContent("#library"), adjusted);
    await click("#library article:first-child [data-action=remove]");
    await click("[data-action=confirm]");
    console.log("sing-box JSON file, skipped group, preview, save and removal OK");
    await click("header [data-add]");
    await click("[data-kind=yaml]");
    await page.fill("#yaml", "proxies: [{name: Hop, type: hysteria2, server: example.org, ports: 5000-6000, password: demo, fingerprint: '" + "AB".repeat(32) + "'}]");
    await click("#preview");
    await click("#commit");
    await tab("nodes");
    assert.match(await page.textContent("#list"), /端口跳跃/);
    await click("[data-pin]");
    assert.equal(await page.isVisible("#certName"), false);
    assert.equal(await page.isVisible("#pinValue"), true);
    await tab("sources");
    await click("#library article:first-child [data-action=remove]");
    await click("[data-action=confirm]");
    console.log("Hysteria2 port hopping and source fingerprint OK");
    await click("header [data-add]");
    await click("[data-kind=yaml]");
    await page.fill("#yaml", "vless://00000000-0000-4000-8000-000000000001@example.com:443?security=tls&type=xhttp&mode=stream-up&path=%2Flocal#Transport");
    await click("#preview");
    await page.waitForSelector("#commit");
    assert.match(await page.textContent("#choice"), /VLESS \+ XHTTP/);
    await click("#commit");
    await tab("nodes");
    for (const [error, hint] of [
      ["经节点访问 www.gstatic.com · TLS 证书与域名不匹配", false],
      ["连接节点 · TLS 证书链不受信任", false],
      ["连接节点 · TLS 证书与域名不匹配", true],
    ]) {
      await page.route(origin + "/probe", r => r.fulfill({status: 400, json: {error}}), {times: 1});
      await click("#list [data-test]");
      const message = await page.textContent("#list .probeError");
      assert(message.includes(error));
      assert.equal(message.includes("证书设置"), hint);
      assert.equal(await page.locator("#list .tiny.slow").count(), 1);
    }
    await click("[data-pin]");
    await page.setViewportSize({ width: 320, height: 812 });
    await fit("certificate editor");
    await page.fill("#certName", "test.example.com");
    await click("#pinSave");
    assert.match(await page.textContent("#list"), /手动指定证书校验名称/);
    assert.equal(await page.locator("#list .probeError").count(), 0);
    await click("[data-pin]");
    assert.equal(await page.inputValue("#certName"), "");
    await click("#pinClear");
    await click("[data-pin]");
    await page.setViewportSize({ width: 1010, height: 940 });
    await page.fill("#pinValue", "chrome");
    await click("#pinSave");
    assert.equal(await page.isVisible("#pinPanel"), true);
    await page.fill("#pinValue", "AB".repeat(32));
    await click("#pinSave");
    await page.reload();
    await page.waitForSelector("#mode");
    await tab("nodes");
    assert.match(await page.textContent("#list"), /手动绑定 SHA-256 · abababababab/);
    await click("[data-pin]");
    await click("#pinClear");
    assert.match(await page.textContent("#list"), /系统信任库/);
    await tab("sources");
    await click("#library article:first-child [data-action=edit]");
    assert.equal(await page.isChecked("#allowInsecure"), false);
    await page.check("#allowInsecure");
    await click("[data-action=apply]");
    assert.equal(await page.isVisible("#insecureConfirm"), true);
    await click("[data-action=cancelInsecure]");
    assert.equal(await page.isVisible("#insecureConfirm"), false);
    assert.equal(await page.isChecked("#allowInsecure"), false);
    await page.check("#allowInsecure");
    await click("[data-action=apply]");
    await click("[data-action=applyInsecure]");
    assert.match(await page.textContent("#library"), /未校验节点证书/);
    await tab("nodes");
    assert.match(await page.textContent("#list"), /未校验节点证书/);
    await tab("home");
    assert.equal(await page.isVisible("#riskAlert"), true);
    assert.match(await page.textContent("#riskAlert"), /1 个来源已开启跳过节点证书校验.*未启用出口配置另已选：默认出口/);
    assert.doesNotMatch(await page.textContent("#riskAlert"), /example\.com|00000000/);
    // Verify cancelling a preview posts /cancel with its ticket.
    let cancelledTicket = "";
    await page.route(origin + "/cancel", async (r) => {
      cancelledTicket = r.request().postDataJSON().Ticket || "";
      return r.continue();
    }, { times: 1 });
    await click("header [data-add]");
    await click("[data-kind=yaml]");
    await page.fill("#title", "待取消来源");
    await page.fill("#yaml", "proxies:\n  - {name: Cancel-Node, type: socks5, server: node.example.org, port: 1080}");
    await click("#preview");
    await click("#cancel");
    await page.waitForFunction(() => document.getElementById("importer").hidden);
    assert.ok(cancelledTicket.length > 0, "expected /cancel request with ticket");
    await tab("sources");
    await click("#library article:first-child [data-action=edit]");
    assert.equal(await page.isChecked("#allowInsecure"), true);
    await page.uncheck("#allowInsecure");
    await click("[data-action=apply]");
    assert.doesNotMatch(await page.textContent("#library"), /未校验节点证书/);
    await tab("home");
    assert.equal(await page.isVisible("#riskAlert"), false);
    await tab("sources");
    await click("#library article:first-child [data-action=remove]");
    await click("[data-action=confirm]");
    console.log("VLESS + XHTTP preview, save, risk banner, cancel ticket and removal OK");
    await add("主力");
    await tab("home");
    assert.equal(await page.isVisible("#manualSecret"), false);
    await page.fill("#manualClient", "127.0.0.1");
    await click("#manualSave");
    await page.waitForSelector("#manualSecret");
    assert.equal(await page.textContent("#mode"), "仅手动代理");
    const initial = await page.inputValue("#manualPassword");
    assert.equal(initial.length, 32);
    await click("#hidePassword");
    assert.equal(await page.inputValue("#manualPassword"), "");
    await click("#manualRotate");
    await click("#cancelRotate");
    assert.equal(await page.isVisible("#manualConfirm"), false);
    await click("#manualRotate");
    await click("#confirmRotate");
    const rotated = await page.inputValue("#manualPassword");
    assert(rotated.length === 32 && rotated !== initial);
    await tab("nodes");
    assert.equal(await page.inputValue("#manualPassword"), "");
    await page.route(origin + "/probe", r => r.fulfill({
      status: 400, json: {error:"经节点访问 www.gstatic.com · TLS 证书链不受信任"}
    }), {times:1});
    await click("#batch");
    await page.locator("#list .probeError").getByText(/www\.gstatic\.com.*不受信任/).waitFor();
    await tab("home");
    await click("#changeAuto");
    assert.equal(await page.textContent("#mode"), "全屋 + 手动");
    await click("#changeAuto");
    assert.equal(await page.textContent("#mode"), "仅手动代理");
    await click("#manualOff");
    assert.equal(await page.textContent("#mode"), "直连中");
    await click("#manualSave");
    assert.equal(await page.isVisible("#manualSecret"), false);
    await click("#changeAuto");
    await click("#toggle");
    await page.getByText("直连中", {exact:true}).waitFor();
    assert.equal(await page.isVisible("#manualOff"), false);
    console.log("Manual proxy, password rotation, batch TLS errors and pause OK");
    await page.getByText("直连中", { exact: true }).waitFor();
    await click("#toggle");
    await page.waitForSelector("#mode.green");
    await page.click("#resources summary");
    await page.locator("#slotUsage").getByText(/0 \/ (64|160)/).waitFor();
    // Stall only the probe, then exercise the real pause endpoint.
    let entered, release;
    const probing = new Promise(r => { entered = r; });
    const blocked = new Promise(r => { release = r; });
    await page.route(origin + "/probe", async r => {
      entered();
      await blocked;
      await r.abort().catch(() => {});
    }, {times: 1});
    await page.click("#testCurrent");
    await Promise.race([
      probing,
      new Promise((_, reject) => {
        setTimeout(() => reject(new Error("probe did not start")), 5000).unref();
      }),
    ]);
    try {
      await page.click("#toggle");
      await page.getByText("直连中", {exact: true}).waitFor();
      assert.equal(await page.isVisible("#offline"), false);
    } finally { release(); }
    await click("#toggle");
    await page.waitForSelector("#mode.green");
    console.log("Pause during pending probe and resource metrics OK");
    await tab("logs");
    await page.waitForSelector("#detailLog:enabled");
    await click("#detailLog");
    assert.match(await page.textContent("#detailLog"), /停止/);
    await tab("home");
    await click("#toggle");
    await click("#toggle");
    await tab("logs");
    await click('#levels [data-level="信息"]');
    await page.locator("#eventList").getByText("暂停", {exact: true}).waitFor();
    await click('#levels [data-level="警告"]');
    assert.doesNotMatch(await page.textContent("#eventList"), /操作成功/);
    await click('#levels [data-level=""]');
    await click("#logPreview");
    await page.setViewportSize({ width: 320, height: 812 });
    await fit("logs preview");
    for (const format of ["md", "json"]) {
      await click('[data-format="' + format + '"]');
      const preview = await page.inputValue("#exportText");
      assert.doesNotMatch(preview, /do-not-leak|secret-store|node\.example|Demo 01|主力|127\.0\.0/);
      assert(!preview.includes(initial) && !preview.includes(rotated));
      const hasContext = await page.evaluate(() => typeof window.ZTEPlusSDK.context === "function");
      const hostVersion = hasContext ? "2.3.1" : "未知";
      assert(preview.includes(hostVersion));
      assert.match(preview, /暂停/);
      if (format === "json") assert.equal(JSON.parse(preview).环境.ZTEPlus, hostVersion);
      else assert.match(preview, /^# 岚路诊断报告/);
      const [file] = await Promise.all([page.waitForEvent("download"), page.click("#saveExport")]);
      assert(file.suggestedFilename().endsWith("." + format));
      assert.equal(fs.readFileSync(await file.path(), "utf8"), preview);
    }
    await click("#clearLog");
    await click("#clearYes");
    assert.equal(await page.inputValue("#exportText"), "");
    assert.equal(await page.locator(".logRow").count(), 0);
    await click("#detailLog");
    await page.setViewportSize({ width: 1010, height: 940 });
    console.log("Log filtering, clear, redaction and both file downloads OK");
    await tab("rules");
    assert.equal(await page.inputValue("#ruleMode"), "community");
    assert.match(await page.textContent("#ruleCounts"), /国内/);
    assert.match(await page.textContent("#ruleDetail"), /13 份/);
    await page.selectOption("#ruleMode", "");
    assert.equal(await page.isVisible("#gamesRow"), false);
    await page.click("#useCommunity");
    assert.equal(await page.isChecked("#directGames"), false);
    await page.fill("#domain", "cursor.com");
    await click("#check");
    assert.match(await page.textContent("#match"), /旧版代理补充/);
    assert.equal(await page.inputValue("#ruleMode"), "community");
    await page.fill("#domain", "www.github.com");
    await click("#check");
    await page.locator("#match").getByText("走代理").waitFor();
    assert.match(await page.textContent("#match"), /proxy\.mrs/);
    await page.fill("#except", "www.github.com");
    await click("#check");
    await page.locator("#match").getByText("直连").waitFor();
    await click("#saveRules");
    await add("备用 <b>测试</b>");
    assert.equal(await page.locator("#library article").count(), 2);
    assert.equal(await page.locator("#library h2 b").count(), 0);
    await click("#library article:nth-child(2) [data-action=edit]");
    await page.fill("#rename", "备用");
    await click("[data-action=apply]");
    await tab("nodes");
    await page.fill("#search", "备用");
    await click("#list [data-select]");
    await page.reload();
    await page.waitForSelector("#mode.green");
    assert.equal(await page.textContent("#usage b"), "备用");
    await tab("nodes");
    await click("#list article:first-child [data-star]");
    await page.check("#starsOnly");
    assert.equal(await page.locator("#list article").count(), 1);
    await tab("home");
    await page.route(origin + "/probe", r => r.fulfill({
      json: { ConnectMillis: 18, Millis: 88, FirstMillis: 88 },
    }), { times: 1 });
    await click("#testCurrent");
    assert.equal(await page.textContent("#latency"), "88 ms");
    await tab("strategy");
    assert.equal(await page.isChecked("#unifiedDelay"), false);
    await page.check("#unifiedDelay");
    assert.equal(await page.isEnabled("#savePlan"), true);
    await click("#resetPlan");
    assert.equal(await page.isChecked("#unifiedDelay"), false);
    assert.equal(await page.isEnabled("#savePlan"), false);
    await page.check("#unifiedDelay");
    await click("#savePlan");
    await tab("home");
    assert.equal(await page.textContent("#latency"), "尚未测试");
    await page.reload();
    await tab("strategy");
    assert.equal(await page.isChecked("#unifiedDelay"), true);
    await tab("nodes");
    await page.route(origin + "/probe", r => r.fulfill({
      json: { ConnectMillis: 41, Millis: 24, FirstMillis: 91, UnifiedMillis: 24 },
    }), { times: 1 });
    await click("#list .selected [data-test]");
    assert.match(await page.textContent("#list .selected"), /首次 HTTPS 204 91 ms.*统一延迟 24 ms/);
    await click("header [data-add]");
    await click("[data-kind=yaml]");
    await page.fill("#yaml", "proxies:\n  - {name: Draft, type: socks5, server: node.example.org, port: 1080}");
    await click("#preview");
    await page.route(origin + "/probe", r => r.fulfill({
      json: { ConnectMillis: 41, Millis: 91, FirstMillis: 91, UnifiedFallback: 1 },
    }), { times: 1 });
    await click("#tryNode");
    assert.match(await page.textContent("#trial"), /已回退至首次 HTTPS 204 91 ms/);
    await click("#cancel");
    await tab("nodes");
    assert.equal(await page.locator("#list article").count(), 2);
    const editor = await browser.newPage();
    await editor.route("**/*", localOnly);
    await editor.goto(origin + "/");
    await editor.waitForSelector("main:not([hidden])");
    const checkProbeChange = async (button, unified, inFlight = false) => {
      let attempts = 0;
      const intercept = async r => {
        const serial = r.request().postDataJSON().Serial;
        if (++attempts === 1) {
          const saved = await editor.evaluate(async UnifiedDelay => {
            const api = window.ZTEPlusSDK.api;
            const { Serial, Plan } = await api("status");
            await api("plan", {
              method: "POST",
              headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
              body: JSON.stringify({ Serial, Plan: { ...Plan, UnifiedDelay } }),
            });
            return (await api("status")).Serial;
          }, unified);
          assert.ok(serial > 0 && saved > serial);
          if (inFlight) return r.fulfill({ status: 400, json: { error: "测试方式已更新，请重新测试" } });
        }
        return r.continue();
      };
      await page.route(origin + "/probe", intercept);
      await click(button);
      await page.unroute(origin + "/probe", intercept);
      assert.equal(attempts, 1, "configuration changed during " + button);
      assert.equal(await page.isChecked("#unifiedDelay"), unified);
      assert.match(await page.textContent("#notice"), /更新|变更/);
      assert.doesNotMatch(await page.textContent("#list"), /测试失败|测试中/);
    };
    await checkProbeChange("#batch", false);
    await checkProbeChange("#batch", true, true);
    await checkProbeChange("#list .selected [data-test]", true);
    await editor.close();
    await page.route(origin + "/probe", r => r.fulfill({
      status: 400, json: { error: "连接节点 · 连接超时" },
    }), { times: 2 });
    await click("#batch");
    assert.equal(await page.locator("#list .probeError").count(), 2);
    console.log("Cross-tab probe cancellation and ordinary batch failures OK");
    await tab("strategy");
    await page.uncheck("#unifiedDelay");
    await page.selectOption("#group-media", { index: 2 });
    await page.selectOption("#group-ai", { index: 2 });
    await page.selectOption("#group-telegram", { index: 2 });
    await page.selectOption("#manualExit", { index: 2 });
    await click("#addDevice");
    await page.fill("#devices input", "192.168.50.23");
    await click("#savePlan");
    await page.reload();
    await page.waitForSelector("#mode.green");
    await tab("rules");
    await page.fill("#domain", "149.154.167.51");
    await click("#check");
    assert.match(await page.textContent("#match"), /走代理.*Telegram.*主力/);
    await page.uncheck("#telegramIP");
    await click("#check");
    assert.match(await page.textContent("#match"), /直连.*Telegram IPv4/);
    await page.fill("#domain", "cdn.steamcontent.com");
    await click("#check");
    await page.locator("#match").getByText("直连").waitFor();
    assert.doesNotMatch(await page.textContent("#match"), /影音娱乐/);
    await page.fill("#domain", "www.youtube.com");
    await click("#check");
    assert.match(await page.textContent("#match"), /影音娱乐/);
    await page.fill("#domain", "store.steampowered.com");
    await click("#check");
    assert.match(await page.textContent("#match"), /默认出口.*proxy\.mrs/);
    await page.check("#directGames");
    await click("#check");
    assert.match(await page.textContent("#match"), /直连.*category-games-!cn\.mrs/);
    await click("#saveRules");
    await page.reload();
    await page.waitForSelector("#mode.green");
    await tab("rules");
    assert.equal(await page.isChecked("#directGames"),true);
    assert.equal(await page.isChecked("#telegramIP"),false);
    assert.match(await page.textContent("#manualTarget"), /固定出口.*主力/);
    await page.fill("#domain", "chatgpt.com");
    await click("#check");
    await page
      .locator("#match")
      .getByText(/AI 服务.*主力/)
      .waitFor();
    await page.fill("#testIP", "192.168.50.23");
    await click("#check");
    await page.locator("#match").getByText("直连").waitFor();
    await tab("strategy");
    assert.equal(await page.inputValue("#devices input"), "192.168.50.23");
    await page.selectOption("#group-media", { index: 0 });
    await page.selectOption("#group-ai", { index: 0 });
    assert.ok(await page.inputValue("#manualExit"));
    await page.selectOption("#group-telegram", { index: 0 });
    await page.selectOption("#manualExit", { index: 0 });
    await click("#devices .btn");
    await click("#savePlan");
    console.log(
      "Real API node favorites, per-device policy and named groups OK",
    );
    await tab("rules");
    assert.equal(await page.inputValue("#except"), "www.github.com");
    await page.setViewportSize({ width: 375, height: 812 });
    for (const t of [
      "home",
      "sources",
      "nodes",
      "flows",
      "rules",
      "strategy",
    ]) {
      await tab(t);
      await fit(t);
    }
    await click("#toggle");
    await page.getByText("直连中", { exact: true }).waitFor();
    await tab("sources");
    await click("#library article:first-child [data-action=remove]");
    await click("[data-action=confirm]");
    assert.equal(await page.locator("#library article").count(), 1);
    await click("#library [data-action=renew]");
    await page.fill(
      "#yaml",
      "proxies:\n  - {name: Demo 02, type: socks5, server: node.example.org, port: 1080}",
    );
    await click("#preview");
    await click("#commit");
    await page.locator("#exit h3").getByText("Demo 02").waitFor();
    console.log(
      "Real loopback API import, rule preview/save, switching duplicate names, reload, pause, deletion, replace OK",
    );
    await tab("rules");
    await page.selectOption("#ruleMode", "outside");
    assert.match(await page.textContent("#modeHelp"), /消耗代理流量/);
    assert.equal(await page.isVisible("#builtinRow"), false);
    await page.fill("#domain", "video.douyinvod.com");
    await click("#check");
    await page.locator("#match").getByText("直连").waitFor();
    assert.match(await page.textContent("#match"), /cn\.mrs/);
    await fit("community policy");
    await page.screenshot({ path: "dist/rules.png", fullPage: true });
    await page.setInputFiles("#ruleFile", {
      name: "sample.list",
      mimeType: "text/plain",
      buffer: Buffer.from("DOMAIN-SUFFIX,routerdemo.example.org\nDOMAIN,entry.qq.com\nIP-CIDR,127.0.0.1/32"),
    });
    await page.waitForFunction(() => document.querySelector("#more").value.includes("=entry.qq.com"));
    await click("#saveRules");
    await page.fill("#domain", "shop.qq.com");
    await click("#check");
    await page.locator("#match").getByText("直连").waitFor();
    await page.fill("#domain", "entry.qq.com");
    await click("#check");
    await page.locator("#match").getByText("走代理").waitFor();
    await tab("strategy");
    await click("#addDevice");
    await page.fill("#devices input", "AA-BB-CC-DD-EE-FF");
    await click("#savePlan");
    await page.reload();
    await page.waitForSelector("#welcome", {state:"hidden"});
    await tab("strategy");
    assert.equal(await page.inputValue("#devices input"), "aa:bb:cc:dd:ee:ff");
    await tab("rules");
    assert.equal(await page.inputValue("#ruleMode"), "outside");
    await click("header [data-add]");
    await click("[data-kind=yaml]");
    await page.fill("#yaml", Buffer.from("hy2://demo@[2606:4700:4700::1111]:443#Demo-v6\ntuic://demo@node.example.org:443#Demo-quic").toString("base64"));
    await page.click("#transport summary");
    await page.selectOption("#newOptions .family", "prefer6");
    await fit("download options");
    await click("#preview");
    assert.equal(await page.locator("#choice option").count(), 2);
    await click("#commit");
    await tab("nodes");
    await page.fill("#search", "");
    await page.uncheck("#starsOnly");
    await page.selectOption("#familyFilter", "IPv6");
    await page.locator("#list b").getByText("Demo-v6").waitFor();
    assert.equal(await page.locator("#list article").count(), 1);
    await fit("filtered IPv6 nodes");
    await tab("sources");
    await click("#library article:nth-child(2) [data-action=edit]");
    assert.equal(await page.inputValue("#editOptions .family"), "prefer6");
    await fit("edit options");
    await click("[data-action=cancel]");
    // Verify same-page title-only rename preserves probe cache, cross-tab Options.Family
    // and CertName A->B changes invalidate stale cached probe latency, and multi-exit
    // overview risk disclosure shows active and inactive exits on separate lines.
    await page.route(origin + "/probe", r => r.fulfill({ json: { ConnectMillis: 18, Millis: 88, IPVersion: 4 } }), { times: 2 });
    await tab("home");
    await click("#testCurrent");
    assert.equal(await page.textContent("#latency"), "88 ms · IPv4");
    await tab("sources");
    await click("#library article:first-child [data-action=edit]");
    const oldTitle = await page.inputValue("#rename");
    await page.fill("#rename", oldTitle + "改名");
    await click("[data-action=apply]");
    await tab("home");
    assert.equal(await page.textContent("#usage b"), oldTitle + "改名");
    assert.equal(await page.textContent("#latency"), "88 ms · IPv4");
    await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      const cur = st.Sources.find(s => s.ID === st.Current);
      await window.ZTEPlusSDK.api("edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: cur.ID, Title: cur.Title, Options: { ...cur.Options, Family: "6" }, Interval: cur.Interval }),
      });
    });
    await page.waitForFunction(() => document.getElementById("latency").textContent === "尚未测试");
    // Cross-tab manual CertName A -> B must also invalidate cached latency on TLS/QUIC node.
    await page.evaluate(async () => {
      let st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      await window.ZTEPlusSDK.api("pin", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Policy: { Choice: sec.Nodes[0].Name }, CertName: "alpha.example.com" }),
      });
    });
    await tab("nodes");
    await page.selectOption("#familyFilter", "");
    await page.locator("#list article").filter({ hasText: "Demo-v6" }).locator("[data-test]").click();
    await page.locator("#list article").filter({ hasText: "Demo-v6" }).getByText("88 ms · IPv4").waitFor();
    await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      await window.ZTEPlusSDK.api("pin", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Policy: { Choice: sec.Nodes[0].Name }, CertName: "beta.example.com" }),
      });
    });
    await page.locator("#list article").filter({ hasText: "Demo-v6" }).getByText("尚未测试").waitFor();
    await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      await window.ZTEPlusSDK.api("pin", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Policy: { Choice: sec.Nodes[0].Name }, ClearPin: true }),
      });
    });
    await tab("home");
    // Multi-exit risk disclosure: unused vs mixed (Policy enabled + Manual disabled with fixed exit).
    await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      await window.ZTEPlusSDK.api("edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Title: sec.Title, Options: sec.Options, Interval: sec.Interval, AllowInsecure: true }),
      });
    });
    await page.waitForSelector("#riskAlert:not([hidden])");
    assert.match(await page.textContent("#riskAlert"), /当前使用中的出口均未命中该配置/);
    await page.evaluate(async () => {
      let st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      const target = { Source: sec.ID, Name: sec.Nodes[0].Name };
      await window.ZTEPlusSDK.api("plan", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({
          Serial: st.Serial,
          Plan: { ...st.Plan, Groups: { ...st.Plan.Groups, media: target }, Devices: { "192.168.50.88": target }, ManualExit: target },
        }),
      });
      st = await window.ZTEPlusSDK.api("status");
      await window.ZTEPlusSDK.api("save", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Policy: { ...st.Policy, Enabled: true } }),
      });
    });
    await page.waitForFunction(() => document.querySelectorAll("#riskAlert div").length === 3);
    const riskLines = await page.locator("#riskAlert div").allTextContents();
    assert.match(riskLines[0], /1 个来源已开启跳过节点证书校验/);
    assert.match(riskLines[1], /当前已启用出口配置命中：1 个策略组、1 台指定设备/);
    assert.match(riskLines[2], /未启用出口配置另已选：手动固定出口/);
    assert.equal(await page.isVisible("#manualRisk"), true);
    assert.match(await page.textContent("#routeStrip"), /未校验证书/);
    assert.match(await page.textContent("#summary"), /1 台设备出口未校验证书/);
    // Restore state before synthetic demo.
    await page.evaluate(async () => {
      await window.ZTEPlusSDK.api("pause", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({}),
      });
      let st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID !== st.Current);
      await window.ZTEPlusSDK.api("edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Title: sec.Title, Options: sec.Options, Interval: sec.Interval, AllowInsecure: false }),
      });
      st = await window.ZTEPlusSDK.api("status");
      await window.ZTEPlusSDK.api("plan", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Plan: { Auto: "", Minutes: 3, Groups: {}, Devices: {} } }),
      });
      st = await window.ZTEPlusSDK.api("status");
      const orig = st.Sources.find(s => s.Nodes.some(n => n.Name === "Demo 02"));
      if (orig) {
        await window.ZTEPlusSDK.api("select", {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
          body: JSON.stringify({ Serial: st.Serial, Source: orig.ID, Policy: { Choice: "Demo 02" } }),
        });
      }
    });
    await page.waitForSelector("#riskAlert", { state: "hidden" });
    // Multi-node latency auto-selection UI: picks mode (cross-source checkboxes + search + uncheck + save + reload)
    // AND source mode + include/exclude preview + overview summary + ranking panel + risk disclosure.
    await tab("strategy");
    await page.selectOption("#autoMode", "fastest");
    assert.equal(await page.isVisible("#poolScopeRow"), true);
    await page.selectOption("#poolScope", "picks");
    assert.equal(await page.isVisible("#poolPicksBox"), true);
    const pickBoxes = page.locator("#poolPickList input[type=checkbox]");
    assert.ok((await pickBoxes.count()) >= 3);
    await pickBoxes.nth(0).check();
    await pickBoxes.nth(1).check();
    await pickBoxes.nth(2).check();
    await pickBoxes.nth(2).uncheck();
    assert.equal(await page.textContent("#poolPicksCount"), "已选 2 个");
    assert.match(await page.textContent("#poolPreviewSummary"), /入选 2 个/);
    assert.equal(await page.locator("#poolStart option").count(), 2);
    await click("#savePlan");
    await page.reload();
    await ready();
    await tab("strategy");
    assert.equal(await page.inputValue("#poolScope"), "picks");
    assert.equal(await page.textContent("#poolPicksCount"), "已选 2 个");
    assert.match(await page.textContent("#poolPreviewSummary"), /入选 2 个/);
    await page.selectOption("#poolScope", "source");
    assert.equal(await page.isVisible("#poolConfig"), true);
    const secID = await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      return st.Sources.find(s => s.ID !== st.Current).ID;
    });
    await page.selectOption("#poolSource", secID);
    await click("#poolFillExclude");
    assert.match(await page.inputValue("#poolExclude"), /流量/);
    assert.match(await page.textContent("#poolPreviewSummary"), /入选 2 个/);
    await fit("multi-node pool strategy");
    await click("#savePlan");
    await page.reload();
    await ready();
    await tab("home");
    assert.equal(await page.isVisible("#poolSummary"), true);
    assert.match(await page.textContent("#poolStateLabel"), /全屋分流已暂停/);
    assert.match(await page.textContent("#poolCounts"), /候选 2/);
    await page.evaluate(async () => {
      const st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.ID === st.Plan.Pool.Source);
      await window.ZTEPlusSDK.api("edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Title: sec.Title, Options: sec.Options, Interval: sec.Interval, AllowInsecure: true }),
      });
    });
    await page.waitForSelector("#riskAlert:not([hidden])");
    assert.match(await page.textContent("#riskAlert"), /延迟优选候选范围包含 2 个未校验节点证书的候选/);
    await page.evaluate(async () => {
      let st = await window.ZTEPlusSDK.api("status");
      await window.ZTEPlusSDK.api("save", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Policy: { ...st.Policy, Enabled: true } }),
      });
    });
    await page.waitForSelector("#mode.green");
    await page.route(origin + "/pool", async r => {
      const response = await r.fetch();
      const data = await response.json();
      await r.fulfill({ json: { ...data, UnifiedDelay: true } });
    }, { times: 1 });
    await click("#poolRankBtn");
    await page.waitForSelector("#poolRankPanel:not([hidden])");
    assert.equal(await page.locator("#poolRankList .poolRow").count(), 2);
    assert.match(await page.textContent("#poolRankMeta"), /统一延迟（失败时使用首次耗时）/);
    await fit("multi-node pool ranking");
    await click("#poolRankClose");
    // Restore paused + manual mode + AllowInsecure=false before synthetic demo.
    await page.evaluate(async () => {
      await window.ZTEPlusSDK.api("pause", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({}),
      });
      let st = await window.ZTEPlusSDK.api("status");
      const sec = st.Sources.find(s => s.AllowInsecure);
      if (sec) {
        await window.ZTEPlusSDK.api("edit", {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
          body: JSON.stringify({ Serial: st.Serial, Source: sec.ID, Title: sec.Title, Options: sec.Options, Interval: sec.Interval, AllowInsecure: false }),
        });
      }
      st = await window.ZTEPlusSDK.api("status");
      await window.ZTEPlusSDK.api("plan", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
        body: JSON.stringify({ Serial: st.Serial, Plan: { Auto: "", Minutes: 3, Groups: {}, Devices: {} } }),
      });
      st = await window.ZTEPlusSDK.api("status");
      const orig = st.Sources.find(s => s.Nodes.some(n => n.Name === "Demo 02"));
      if (orig) {
        await window.ZTEPlusSDK.api("select", {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-LanRoute": "1" },
          body: JSON.stringify({ Serial: st.Serial, Source: orig.ID, Policy: { Choice: "Demo 02" } }),
        });
      }
    });
    await page.waitForSelector("#poolSummary", { state: "hidden" });
    await page.reload();
    await ready();
    console.log("Rule file, MAC, new mode, Base64 QUIC, same/cross-tab cache invalidation, multi-exit risk banner & multi-node pool UI OK");
    // Synthetic demonstration, only mounted in the test browser.
    const locations = [
      "香港 · 中环 01",
      "香港 · 九龙 02",
      "日本 · 东京 01",
      "新加坡 · 东部 01",
      "美国 · 西雅图 02",
      "日本 · 大阪 02",
      "美国 · 洛杉矶 01",
      "德国 · 法兰克福 01",
      "英国 · 伦敦 02",
    ];
    const categories = await page.evaluate(
      async () => (await window.ZTEPlusSDK.api("status")).Categories,
    );
    const demoPick = (i) => ({ Source: "demo", Name: locations[i] });
    const demo = {
      Manual: {Enabled:false, Client:"", Host:"192.168.50.1", Port:"7890", User:"lanroute"},
      Categories: categories,
      Community: await page.evaluate(async () => (await window.ZTEPlusSDK.api("status")).Community),
      Favorites: [demoPick(0), demoPick(2), demoPick(3)],
      Plan: {
        Groups: {
          google: demoPick(0),
          ai: demoPick(4),
          media: demoPick(2),
          games: demoPick(3),
          telegram: demoPick(0),
        },
        Devices: { "192.168.50.26": demoPick(2), "192.168.50.36": {} },
        Auto: "fallback",
        Backup: demoPick(2),
      },
      Sources: [
        {
          Title: "主力订阅",
          ID: "demo",
          Remote: true,
          Usage: {
            Total: 200 * 2 ** 30,
            Upload: 8 * 2 ** 30,
            Download: 71 * 2 ** 30,
            Expire: Math.floor(Date.now() / 1000) + 90 * 86400,
          },
          Updated: 1797922029,
          Interval: 24,
          Nodes: locations.map((Name, i) => ({
            Name,
            Kind: ["vless", "trojan", "ss"][i % 3],
            TLS: i % 3 === 2 ? "" : "系统信任库",
            TLSName: "指定 TLS 名称",
          })),
        },
      ],
      Current: "demo",
      Policy: {
        Choice: locations[0],
        Mode: "community",
        Builtin: true,
        Enabled: true,
        More: "",
        Except: "",
      },
      Serial: 7,
      Domains: 147,
    };
    const metrics = {
      Health: {
        Selected: demoPick(0),
        Checked: 1797922029,
        PrimaryMS: 36,
        BackupMS: 72,
        Reason: "使用主节点",
      },
      Uptime: 19261,
      Profile: "标准", RSS: 26*2**20, PeakRSS: 31*2**20, GoLimit: 28*2**20,
      Capacity: 160, Slots: 12, Heap: 8388608, GC: 128,
      Mappings: 436, MappingLimit: 5120, IdleClosed: 17,
      Refused: 0, PoolFull: 0, DNSRetried: 12, DNSFailed: 0,
      Up: 641474560,
      Down: 4390863872,
      Active: 12,
      Opened: 1242,
      Failed: 2,
      Hits: 5417,
      Bypass: 12319,
      Serial: 7,
      History: Array.from({ length: 150 }, (_, i) => ({
        Down: Math.round(
          (0.6 +
            Math.sin(i * 0.19) ** 4 * (2.5 + Math.cos(i * 0.12)) +
            Math.sin(i * 0.51) ** 2 * 0.55 +
            Math.cos(i * 0.09) ** 6 * 3 +
            Math.sin(i * 78) ** 2 * 0.42) *
            2 ** 20,
        ),
        Up: Math.round(
          (0.15 +
            Math.sin(i * 0.255) ** 4 * 0.48 +
            Math.sin(i * 17) ** 2 * 0.19) *
            2 ** 20,
        ),
      })),
    };
    let probes = 0;
    await page.route(origin + "/status", (r) => r.fulfill({ json: demo }));
    await page.route(origin + "/metrics*", (r) =>
      r.fulfill({
        json: r.request().url().includes("details=1")
          ? {
              ...metrics,
              Connections: [
                {
                  ID: 77,
                  Host: "test.example.org",
                  Port: 443,
                  Via: "AI 服务",
                  Node: locations[4],
                  Client: "192.168.50.42",
                  Age: 300,
                  Up: 2321,
                  Down: 612345,
                },
              ],
            }
          : metrics,
      }),
    );
    let dropped = 0;
    await page.route(origin + "/disconnect", (r) => {
      dropped = r.request().postDataJSON().Connection;
      return r.fulfill({ json: { OK: true } });
    });
    await page.route(origin + "/diagnose", (r) =>
      r.fulfill({
        json: {
          Checks: [{ Title: "默认出口", State: "ok", Detail: "模拟检测成功" }],
          Millis: 29,
        },
      }),
    );
    await page.route(origin + "/probe", (r) =>
      r.fulfill({
        json: { ConnectMillis: 18, Millis: [36, 42, 72, 93, 167, 78, 174, 205, 223][probes++] },
      }),
    );
    await page.setViewportSize({ width: 1100, height: 760 });
    await page.reload();
    await page.waitForSelector("#mode.green");
    for (const selector of ["#exit", "#autoResult"])
      assert.match(await page.textContent(selector), /主 36 ms.*备 72 ms.*首次 HTTPS 204 总耗时/);
    await page.evaluate(() =>
      document
        .querySelector("header h1")
        .parentNode.insertAdjacentHTML(
          "beforeend",
          '<span class="badge amber">演示数据</span>',
        ),
    );
    await tab("nodes");
    await click("#batch");
    assert.equal(probes, 9);
    assert.match(await page.textContent("#list"), /取得出站连接 18 ms/);
    await page.screenshot({ path: "dist/nodes.png", fullPage: true });
    await tab("home");
    assert.equal(await page.isVisible("#offline"), false);
    await page.locator("#resources:not([hidden])").waitFor();
    if (!(await page.locator("#resources").evaluate(el => el.open)))
      await page.click("#resources summary");
    assert.equal(await page.textContent("#slotUsage"), "12 / 160");
    assert.equal(await page.textContent("#peakRSS"), "31 MiB");
    assert.equal(await page.textContent("#goLimit"), "28 MiB");
    await page.screenshot({ path: "dist/preview.png", fullPage: true });
    await click("#diagnose");
    assert.match(await page.textContent("#report"), /模拟检测成功/);
    const eventsDemo = [
      ["切换", "自动切换", "已切换至备用节点", 1],
      ["警告", "自动检测", "主节点检测失败", 1],
      ["错误", "连接节点", "TLS 证书链不受信任", 1],
      ["警告", "接入", "连接槽已满，拒绝新增连接", 8],
    ].map(([Level, Stage, Message, Count], i) => ({
      Level, Stage, Message, Count, At: 1798260600 - i * 62,
    }));
    await page.route(origin + "/events?*", (r) => r.fulfill({
      json: { Version: 99, Total: eventsDemo.length, Remaining: 0, Events: eventsDemo },
    }));
    await tab("logs");
    await page.locator(".logRow").first().waitFor();
    await click("#logCheck");
    assert.match(await page.textContent("#logResult"), /模拟检测成功/);
    await page.screenshot({path: "dist/logs.png", fullPage: true});
    await tab("home");
    await tab("strategy");
    await page.screenshot({ path: "dist/strategy.png", fullPage: true });
    await tab("flows");
    await page.waitForSelector(".disconnect");
    await click(".disconnect");
    await click("#cancelClose");
    assert.equal(dropped, 0);
    await click(".disconnect");
    await click("#confirmClose");
    assert.equal(dropped, 77);
    await page.evaluate(
      () => (document.getElementById("report").hidden = true),
    );
    await page.emulateMedia({ colorScheme: "dark" });
    for (const width of [375, 320, 720, 855, 390]) {
      await page.setViewportSize({ width, height: 812 });
      for (const t of [
        "sources",
        "nodes",
        "strategy",
        "rules",
        "flows",
        "logs",
        "home",
      ]) {
        await tab(t);
        await fit(t + width);
      }
    }
    assert.equal(await page.isVisible("#offline"), false);
    await page.waitForSelector("#notice", { state: "hidden", timeout: 6500 });
    await page.screenshot({ path: "dist/mobile.png", fullPage: true });
    demo.Sources[0].Nodes = Array.from({ length: 512 }, (_, i) => ({
      Name: "Test " + (i + 1),
      Kind: "ss",
    }));
    demo.Policy.Choice = "Test 1";
    await page.reload();
    await page.waitForSelector("#mode.green");
    await tab("nodes");
    assert.equal(await page.locator("#list article").count(), 12);
    await click("#next");
    assert.equal(
      await page.locator("#list b").first().textContent(),
      "Test 13",
    );
    await page.fill("#search", "Test 512");
    assert.equal(
      await page.locator("#list b").first().textContent(),
      "Test 512",
    );
    const mount = "/api/v1/rpkg-ui/lanroute/";
    await page.route(origin + "/host", (r) =>
      r.fulfill({
        contentType: "text/html",
        body:
          '<html data-theme="light"><iframe width="350" height="960" src="' +
          mount +
          '"></iframe></html>',
      }),
    );
    await page.route(origin + mount + "**", async (r) => {
      const url = r.request().url().replace(mount, "/");
      const response = await r.fetch({ url });
      return r.fulfill({ response });
    });
    await page.goto(origin + "/host");
    const frame = page.frameLocator("iframe");
    await frame
      .locator('html[data-embedded="1"][data-theme="light"] #exit h3')
      .waitFor();
    assert.equal(await frame.locator("#exit h3").textContent(), "Demo 02");
    await page.evaluate(
      () => (document.documentElement.dataset.theme = "dark"),
    );
    await frame.locator('html[data-theme="dark"] #toggle').waitFor();
    await frame.locator("#nav [data-tab=rules]").click();
    await frame.locator("#domain").fill("www.github.com");
    await frame.locator("#check").click();
    await frame.locator("#match").getByText("直连").waitFor();
    await frame.locator("#nav [data-tab=logs]").click();
    await frame.locator("#logPreview").click();
    await frame.locator("#exportText").waitFor();
    const [download] = await Promise.all([page.waitForEvent("download"), frame.locator("#saveExport").click()]);
    assert.equal(fs.readFileSync(await download.path(), "utf8"), await frame.locator("#exportText").inputValue());
    console.log("512 nodes, embedded SDK mount, download, live theme and form POST OK");
    assert.deepEqual(errors, []);
    console.log(
      "Synthetic preview, batch probes, mobile dark mode and layout OK",
    );
  } finally {
    if (browser) await browser.close();
    child.kill();
    await new Promise((r) => setTimeout(r, 400));
    fs.rmSync(dir, { recursive: true, force: true });
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
