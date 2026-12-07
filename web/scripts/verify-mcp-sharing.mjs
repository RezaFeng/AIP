import { openStudioSection } from "./studio-navigation.mjs";
import assert from "node:assert/strict";
import { chromium } from "playwright";

const base = process.env.WEB_BASE_URL || "http://127.0.0.1:5173";
const browser = await chromium.launch({ headless: true, ...(process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : { channel: "chrome" }) });
try {
  for (const width of [1280, 375]) {
    const context = await browser.newContext({ viewport: { width, height: 1000 }, reducedMotion: "reduce" });
    await context.addInitScript(() => sessionStorage.setItem("yp.access_token", "fixture"));
    const page = await context.newPage(), errors = [], unexpected = [], updates = [], grants = [];
    page.on("pageerror", error => errors.push(error.message));
    const tools = Array.from({ length: 4 }, (_, index) => ({
      id: index + 1,
      remote_name: `query_${index + 1}`,
      display_name: `查询工具 ${index + 1}`,
      description: `查询 ${index + 1}`,
      effect: index === 3 ? "write" : "read",
      enabled: true,
      callability: { status: index === 3 ? "approval_required" : "direct", message: index === 3 ? "审批后可调用" : "可直接调用", reason: null, action: null, policy: null },
    }));
    const summary = { id: 1, name: "工单连接", owner_id: 1, version: 1, enabled: true, can_edit: true, allow_credentials: true, approval_mode: "writes", tools };
    let failCatalog = false, failGrant = true, removed = false;
    let shares = [{ user_id: 2, username: "teammate", version: 3, selection_mode: "selected", allowed_tool_names: ["query_1", "query_2"], allow_credentials: true }];
    let agent = {
      id: 11, name: "连接助手", description: null, welcome_message: null, default_model_id: 1, enabled: true, version: 1, system_prompt: "查询",
      temperature: "1.00", max_output_tokens: null, model_timeout_seconds: null, tool_timeout_seconds: 120, thinking_mode: "auto", knowledge_mode: "auto",
      max_model_calls: null, max_tool_calls: null, max_total_tokens: null, knowledge_base_ids: [], skill_ids: [], tool_ids: [],
      mcp_connections: [{ connection_id: 1, selection_mode: "all", allowed_tool_names: [], approval_mode: "inherit" }],
    };
    await page.route("**/api/v1/**", async route => {
      const req = route.request(), url = new URL(req.url()), path = url.pathname, method = req.method();
      const send = (data, status = 200) => route.fulfill({ status, contentType: "application/json", body: JSON.stringify({ code: status, message: status < 400 ? "操作成功" : data, data: status < 400 ? data : null }) });
      if (path === "/api/v1/auth/me") return send({ id: 1, username: "owner", role: "admin" });
      if (path === "/api/v1/mcp-connections/catalog") return failCatalog ? send("目录暂时不可用", 503) : send([summary]);
      if (path === "/api/v1/tools/catalog") return send({ builtin: [], user_tools: [] });
      if (path === "/api/v1/mcp-connections/stdio-profiles") return send([]);
      if (path === "/api/v1/mcp-connections") return send([{ id: 1, name: "工单连接", transport: "streamable_http", version: 1, url: "http://fixture.invalid/mcp", enabled: true, has_credentials: true, args: [], share_credentials: false, approval_mode: "writes", tools }]);
      if (path === "/api/v1/mcp-connections/1/shares") return send(shares);
      if (path === "/api/v1/mcp-connections/1/shares/2" && method === "PUT") {
        grants.push(req.postDataJSON());
        if (failGrant) { failGrant = false; return send("授权已变化，请刷新后重试", 409); }
        const body = grants.at(-1);
        shares = [{ user_id: 2, username: "teammate", version: 4, selection_mode: body.selection_mode, allowed_tool_names: body.allowed_tool_names, allow_credentials: body.allow_credentials }];
        return send(shares[0]);
      }
      if (path === "/api/v1/mcp-connections/1/shares/2" && method === "DELETE") {
        assert.equal(url.searchParams.get("expected_version"), "4"); removed = true; shares = []; return send(null);
      }
      if (path === "/api/v1/agents/share-targets") return send([{ user_id: 2, username: "teammate" }]);
      if (path === "/api/v1/agents") return send({ items: [agent], total: 1, page: 1, page_size: 12 });
      if (path === "/api/v1/agents/11" && method === "PUT") { updates.push(req.postDataJSON()); agent = { ...agent, ...updates.at(-1), version: agent.version + 1 }; return send(agent); }
      if (path === "/api/v1/agents/11") return send(agent);
      if (path === "/api/v1/agents/shared" || path === "/api/v1/skills") return send([]);
      if (path === "/api/v1/knowledge-bases") return send({ items: [], total: 0, page: 1, page_size: 100 });
      if (path === "/api/v1/models/available") return send([{ id: 1, display_name: "测试模型", context_window: 8192 }]);
      if (path === "/api/v1/agents/runtime-limits") return send({ default_max_output_tokens: null, max_output_tokens: 1000000, default_model_timeout_seconds: null, max_model_timeout_seconds: 3600, default_tool_timeout_seconds: 120, max_tool_timeout_seconds: 3600 });
      unexpected.push(`${method} ${path}`); return send([]);
    });
    await page.goto(`${base}/agents`);
    await page.getByRole("button", { name: "编辑", exact: true }).click();
    const editor = page.locator(".agent-studio");
    await openStudioSection(page, "MCP Servers");
    await editor.getByText("全部工具 (4)", { exact: true }).waitFor();
    await editor.getByText("指定白名单", { exact: true }).click();
    await editor.locator(".ant-select").filter({ has: page.getByRole("combobox", { name: "连接 1 的工具白名单", exact: true }) }).click();
    await page.locator(".ant-select-dropdown:visible .ant-select-item-option-content").filter({ hasText: /^query_1 / }).click();
    await page.keyboard.press("Escape");
    await editor.getByText("白名单 1 / 4", { exact: true }).waitFor();
    await editor.getByRole("button", { name: /^保\s*存$/ }).click();
    await editor.getByRole("status").filter({ hasText: /^已保存$/ }).waitFor();
    assert.deepEqual(updates[0].mcp_connections, [{ connection_id: 1, selection_mode: "selected", allowed_tool_names: ["query_1"], approval_mode: "inherit" }]);

    failCatalog = true;
    await editor.getByRole("button", { name: "刷新连接", exact: true }).click();
    await editor.getByText(/连接目录加载失败/).waitFor();
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await editor.getByRole("button", { name: "移除", exact: true }).click();
    await editor.getByRole("button", { name: /^保\s*存$/ }).click();
    await editor.getByRole("status").filter({ hasText: /^已保存$/ }).waitFor();
    assert.deepEqual(updates[1].mcp_connections, []);
    failCatalog = false;

    await page.goto(`${base}/mcp-connections`);
    const manager = page.getByRole("region", { name: "MCP 连接管理", exact: true });
    await manager.getByRole("button", { name: "连接共享", exact: true }).click();
    const sharing = page.getByRole("dialog", { name: "工单连接 · 共享授权", exact: true });
    await sharing.getByRole("button", { name: "修改", exact: true }).click();
    assert.equal(await sharing.getByLabel("允许指定用户借用凭据").isChecked(), true);
    await sharing.getByLabel("允许指定用户借用凭据").click();
    await sharing.getByRole("button", { name: "保存授权", exact: true }).click();
    await sharing.getByText("授权已变化，请刷新后重试", { exact: true }).waitFor();
    await sharing.getByRole("button", { name: "保存授权", exact: true }).click();
    await sharing.getByText("2 个工具", { exact: true }).waitFor();
    assert.deepEqual(grants[0], { expected_version: 3, selection_mode: "selected", allowed_tool_names: ["query_1", "query_2"], allow_credentials: false });
    assert.deepEqual(grants[1], grants[0]);
    await sharing.getByRole("button", { name: "撤销", exact: true }).click();
    await page.getByRole("button", { name: /^(确\s*定|OK)$/ }).click();
    await sharing.getByText("尚无共享授权", { exact: true }).waitFor();
    assert.equal(removed, true);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    assert.deepEqual(errors, []); assert.deepEqual(unexpected, []);
    await context.close();
  }
  console.log("MCP 连接绑定与共享授权浏览器回归通过");
} finally { await browser.close(); }
