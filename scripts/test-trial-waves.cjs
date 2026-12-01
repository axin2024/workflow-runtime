const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const fixture = JSON.parse(fs.readFileSync(0, "utf8"));
const {chromium} = require(fixture.playwright);

async function work() {
  const browser = await chromium.launch({executablePath: fixture.chrome, headless: true});
  const errors = [];
  async function login(width, token) {
    const context = await browser.newContext({baseURL:fixture.origin,viewport:{width,height:900}});
    const page = await context.newPage();
    page.setDefaultTimeout(15000);
    page.on("pageerror", e => errors.push(e.message));
    await page.goto("/login");
    await page.getByLabel("登录凭据").fill(token);
    await page.getByRole("button",{name:"登录",exact:true}).click();
    await page.waitForURL(fixture.origin+"/");
    await page.goto("/processes");
    return page;
  }
  async function capture(page,name) {
    const layout=await page.evaluate(()=>({width:innerWidth,document:document.documentElement.scrollWidth,overflow:[...document.querySelectorAll("body *")].filter(e=>e.getBoundingClientRect().right>innerWidth).map(e=>e.tagName+"."+e.className).slice(0,10)}));
    assert.ok(layout.document<=layout.width, "horizontal overflow at "+name+": "+JSON.stringify(layout));
    await page.screenshot({path:path.join(fixture.evidence,name+".png"),fullPage:true});
  }
  try {
    const author = await login(390,fixture.author);
    await author.getByRole("link",{name:"历史样本试跑"}).click();
    await author.getByLabel("流程键").fill("returns");
    await author.getByLabel("来源版本").fill("1");
    await author.getByLabel("对照版本").fill("2");
    await author.getByLabel("异常节点").fill("fault");
    await author.getByLabel("最多样本数").fill("8");
    await author.getByLabel("脱敏字段").fill("contact");
    await author.getByRole("button",{name:"冻结样本并对照"}).click();
    await author.getByText("冻结 8 例 · 路径变化 2 例").waitFor();
    await author.locator("summary").filter({hasText:"路径变化"}).first().click();
    await capture(author,"trial-author-390");
    const trialURL=author.url();
    assert.equal((await author.request.get("/process-migrations")).status(),403);
    const manager=await login(1440,fixture.operator);
    await manager.goto(trialURL);
    await manager.getByRole("link",{name:"规划在途迁移"}).click();
    await manager.getByLabel("流程键").fill("dispatch");
    await manager.getByLabel("原版本").fill("1");
    await manager.getByLabel("目标版本").fill("2");
    await manager.getByLabel("实例编号",{exact:true}).fill(fixture.ids.join(","));
    await manager.getByLabel("等待点映射 JSON").fill('{"gate":"release"}');
    await manager.getByLabel("按冻结名单分批执行").check();
    await manager.getByLabel("分批策略 JSON").fill('{"timer":"keep_deadline","variables":{"amount":"old_amount"},"required":["amount"],"reverse":{"release":"gate"}}');
    await manager.getByRole("button",{name:"预演迁移"}).click();
    await manager.getByRole("heading",{name:"分批执行"}).waitFor();
    const batch=manager.url();
    async function wave(ids) {
      await manager.getByLabel("本轮办理的实例编号").fill(ids.join(","));
      await manager.getByRole("button",{name:"迁移所选实例"}).click();
      for(const id of ids) await manager.locator('[data-migration-run="'+id+'"]').getByText("已迁移").waitFor();
    }
    await wave(fixture.ids.slice(0,2));
    await manager.locator('[data-migration-run="'+fixture.ids[0]+'"] a').click();
    await manager.getByText("提交实例信号",{exact:true}).click();
    await manager.getByLabel("提交事件号").fill("ui-pilot-approved");
    await manager.getByLabel("信号类型").fill("approval");
    await manager.getByLabel("信号内容 JSON").fill('{"approved":true}');
    await manager.getByRole("button",{name:"提交信号",exact:true}).click();
    await manager.locator('[data-process-state]:text-is("running")').waitFor();
    await manager.goto(batch);
    await wave(fixture.ids.slice(2));
    await manager.getByText("批次状态 · done").waitFor();
    const download=manager.waitForEvent("download");
    await manager.getByRole("link",{name:"下载批次审计 JSON"}).click();
    const report=JSON.parse(fs.readFileSync(await (await download).path(),"utf8"));
    assert.equal(report.instances.length,10);
    assert.ok(report.instances.every(i=>i.status==="migrated" && i.original_deadline && i.steps_and_receipts.some(f=>f.step==="register" && f.receipt)));
    assert.deepEqual(report.requests.filter(r=>r.command==="apply").map(r=>r.targets.length),[2,8]);
    fs.writeFileSync(path.join(fixture.evidence,"batch-audit.json"),JSON.stringify(report,null,2));
    await capture(manager,"migration-operator-1440");
    assert.deepEqual(errors,[]);
    console.log("Chrome 390 px author froze 8 samples, 2 changed; 1440 px operator migrated 2+8, submitted pilot signal, downloaded 10 original receipts.");
  } finally {await browser.close();}
}
work().catch(err=>{console.error(err);process.exitCode=1;});
