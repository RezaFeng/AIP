import assert from "node:assert/strict";
import { chromium } from "playwright";
import { screenshotPath } from "./screenshot-paths.mjs";

const base = process.env.WEB_BASE_URL || "http://127.0.0.1:5173";
const browser = await chromium.launch({ headless: true, ...(process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : { channel: "chrome" }) });
try {
  for (const width of [1280, 375]) {
    const context = await browser.newContext({ viewport: { width, height: 1000 }, reducedMotion: "reduce" });
    await context.addInitScript(() => sessionStorage.setItem("yp.access_token", "fixture-token"));
    const page = await context.newPage();
    const errors = [], unexpected = [], saved = [], connSaves = [];
    const items = [];
    let connections = [{ id: 1, name: "共享文档服务", transport: "streamable_http", version: 1, url: "http://fixture.invalid/mcp", enabled: true, approval_mode: "writes", args: [], tools: [] }];
    page.on("pageerror", error => errors.push(error.message));
    await page.route("**/api/v1/**", async route => {
      const req = route.request(), path = new URL(req.url()).pathname, method = req.method();
      const send = data => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ code: 200, message: "操作成功", data }) });
      if (path === "/api/v1/auth/me") return send({ id: 1, username: "tester", role: "admin" });
      if (path === "/api/v1/tools/catalog") return send({ builtin: [], user_tools: items });
      if (path === "/api/v1/mcp-connections" && method === "GET") return send(connections);
      if (path === "/api/v1/mcp-connections/stdio-profiles") return send([]);
      if (path === "/api/v1/mcp-connections/1" && method === "PUT") {
        const body = req.postDataJSON();
        connSaves.push(body);
        connections = [{ ...connections[0], ...body, version: connections[0].version + 1 }];
        return send(connections[0]);
      }
      if (path === "/api/v1/tools" && method === "POST") {
        const draft = req.postDataJSON();
        saved.push(draft);
        const id = items.length + 1;
        const item = { ...draft, id, name: `tool_fixture_${id}`, model_name: `user_tool_${id}_tool_fixture_${id}`, owner_id: 1, current_version: 1, verified: true, enabled: true };
        items.push(item);
        return send(item);
      }
      const match = /^\/api\/v1\/tools\/(\d+)$/.exec(path);
      if (match) {
        const index = items.findIndex(item => item.id === Number(match[1]));
        if (index >= 0 && method === "GET") return send(items[index]);
        if (index >= 0 && method === "PUT") {
          const changes = req.postDataJSON();
          assert.equal(changes.expected_version, items[index].current_version);
          saved.push(changes);
          items[index] = { ...items[index], ...changes, current_version: items[index].current_version + 1 };
          return send(items[index]);
        }
      }
      unexpected.push(`${method} ${path}`);
      return route.fulfill({ status: 404, body: "unexpected fixture request" });
    });

    await page.goto(`${base}/mcp-connections`);
    await page.getByRole("button", { name: "编辑连接", exact: true }).click();
    const connDrawer = page.getByRole("dialog", { name: "编辑 MCP 连接", exact: true });
    const approvalSelect = connDrawer.getByRole("combobox", { name: "连接默认审批策略", exact: true });
    await connDrawer.locator(".ant-select").filter({ has: approvalSelect }).click();
    await page.locator(".ant-select-dropdown:visible .ant-select-item-option-content").getByText("每次调用均审批", { exact: true }).click();
    await connDrawer.getByRole("button", { name: "保存连接", exact: true }).click();
    await connDrawer.waitFor({ state: "hidden" });
    assert.equal(connSaves.at(-1).approval_mode, "always");

    await page.getByRole("tab", { name: "工具列表", exact: true }).click();
    const toggle = page.getByRole("switch", { name: "调用前需要审批", exact: true });
    const drawer = page.locator(".ant-drawer-open");
    await page.getByRole("button", { name: "新建脚本工具", exact: true }).click();
    assert.equal(await toggle.getAttribute("aria-checked"), "false");
    await page.getByLabel("显示名称", { exact: true }).fill("script_approval");
    await page.getByLabel("用途", { exact: true }).fill("验证脚本审批开关");
    await toggle.click();
    await page.screenshot({ path: screenshotPath(`web-tool-approval-${width}.png`), animations: "disabled" });
    await Promise.all([
      page.waitForResponse(response => response.url().endsWith("/api/v1/tools") && response.request().method() === "POST"),
      drawer.getByRole("button", { name: /保\s*存/ }).click(),
    ]);
    await drawer.getByRole("button", { name: "试运行", exact: true }).waitFor();
    assert.equal(saved.at(-1).requires_approval, true);
    assert.equal(saved.at(-1).approval_mode, undefined);
    assert.deepEqual(errors, []);
    assert.deepEqual(unexpected, []);
    await context.close();
  }
  console.log("MCP 连接审批策略与脚本审批开关浏览器回归通过");
} finally { await browser.close(); }
