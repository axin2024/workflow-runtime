const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require(process.env.WORKFLOW_V4_BROWSER_MODULE);

async function fixtureInput() {
  const chunks = [];
  for await (const chunk of process.stdin) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks));
}

async function login(page, origin, token) {
  await page.goto(origin + "/login");
  await page.getByLabel("登录凭据").fill(token);
  await Promise.all([page.waitForURL(origin + "/"), page.getByRole("button", {name:"登录"}).click()]);
}

async function capture(page, name) {
  const dir = process.env.WORKFLOW_V4_EVIDENCE;
  if (dir) await page.screenshot({ path:path.join(dir, name + ".png"), fullPage:true });
}

async function main() {
  const fixture = await fixtureInput();
  const browser = await chromium.launch({ executablePath:process.env.WORKFLOW_V4_BROWSER_BIN || undefined });
  try {
    const desktop = await browser.newPage({ viewport:{ width:1366, height:900 } });
    const phone = await browser.newPage({ viewport:{ width:390, height:900 } });
    const errors = [];
    for (const page of [desktop, phone]) {
      page.setDefaultTimeout(8000);
      page.on("pageerror", error => errors.push(error.message));
    }
    await login(desktop, fixture.origin, fixture.admin);
    await desktop.getByRole("link", { name:"连接器目录" }).click();
    await desktop.locator('[data-connector-id="' + fixture.catalog + '"]').getByRole("button", {name:"测试握手和查单"}).click();
    await desktop.getByText("握手 通过 · 查单 通过").waitFor();
    await capture(desktop, "connector-catalog-1366");
    await desktop.goto(fixture.origin + "/process-designer?from=after_sales");
    await desktop.getByLabel("流程定义 JSON").fill(fixture.definition);
    await desktop.getByRole("button", { name:"检查并预览" }).click();
    await desktop.getByRole("heading", { name:"事件匹配预演 · v2" }).waitFor();
    await desktop.getByText("warehouse / opened", { exact:true }).waitFor();
    await capture(desktop, "connector-preview-1366");
    await login(phone, fixture.origin, fixture.operator);
    const denied = await phone.goto(fixture.origin + "/connector-catalog");
    assert.equal(denied.status(), 403);
    await phone.goto(fixture.origin + "/connector-events");
    await phone.getByRole("heading", { name:"出站待核对与阻断" }).waitFor();
    await phone.getByRole("link", { name:"adjust · 实例 #" + fixture.run }).waitFor();
    await phone.getByLabel("原事件号").fill("OPEN-3");
    await phone.getByLabel("结果").selectOption("conflict");
    await phone.getByRole("button", { name:"查询事件" }).click();
    await phone.locator('[data-event="OPEN-3"]').waitFor();
    assert.ok(!(await phone.locator("main").innerText()).includes("private fixture note"));
    await capture(phone, "connector-event-390");
    await phone.goto(fixture.origin + "/process-instances/" + fixture.run);
    const action = phone.locator("#action-" + fixture.action);
    await action.getByText("待核对，查单结果未确认", {exact:false}).waitFor();
    await capture(phone, "connector-recovery-390");
    const requested = await Promise.all([
      phone.waitForResponse(response => response.url().endsWith("/lookup") && response.request().method() === "POST"),
      action.getByRole("button", { name:"按原操作号重新查单" }).click()
    ]);
    assert.equal(requested[0].status(), 303);
    assert.deepEqual(errors, []);
    process.stdout.write(JSON.stringify({browser:browser.version(), widths:[1366,390], projectAccess:403, event:"OPEN-3", lookup:303}) + "\n");
  } finally {
    await browser.close();
  }
}

main().catch(error => { process.stderr.write(error.stack + "\n"); process.exitCode = 1; });
