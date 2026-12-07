import { openStudioSection } from "./studio-navigation.mjs";
import assert from "node:assert/strict";
import { chromium } from "playwright";
import { screenshotPath } from "./screenshot-paths.mjs";

const base = process.env.WEB_BASE_URL || "http://127.0.0.1:5173";
const browser = await chromium.launch({ headless: true, ...(process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : { channel: "chrome" }) });
const direct = { status: "direct", reason: null, message: "可直接调用", action: null, policy: null };
const blocked = { status: "blocked", reason: "disabled", message: "工具已停用", action: "启用工具后可调用", policy: null };
const longDescription = "工单说明".repeat(50) + "UnbrokenDescription".repeat(15);
try {
  for (const width of [1280, 375]) {
    const context = await browser.newContext({ viewport: { width, height: 1000 }, reducedMotion: "reduce" });
    await context.addInitScript(() => sessionStorage.setItem("yp.access_token", "fixture-token"));
    const page = await context.newPage(), errors = [], unexpected = [], toolSaves = [], agentSaves = [];
    page.on("pageerror", error => errors.push(error.message));
    let tool = {
      id: 1, owner_id: 1, name: "lookup", display_name: "工单查询", model_name: "user_tool_1_lookup", description: longDescription,
      kind: "script", visibility: "private", enabled: true, current_version: 1, verified: true, input_schema: { type: "object", properties: {} },
      script_language: "python", source_code: "print('{}')", requirements: [], effect: "read", requires_approval: false,
      callability: direct, callability_checked_at: "2026-11-23T18:00:00+08:00",
    };
    let agent = {
      id: 11, name: "查询助手", description: null, welcome_message: null, default_model_id: 1, enabled: true, version: 1,
      system_prompt: "查询", temperature: "1.00", max_output_tokens: null, model_timeout_seconds: null, tool_timeout_seconds: 120,
      thinking_mode: "auto", knowledge_mode: "auto", max_model_calls: null, max_tool_calls: null, max_total_tokens: null,
      knowledge_base_ids: [], skill_ids: [], tool_ids: [1],
      mcp_connections: [{ connection_id: 1, selection_mode: "all", allowed_tool_names: [], approval_mode: "inherit" }],
    };
    let failTools = false, failConnections = false, failDetail = false, missingConnection = false, holdDetail = false;
    let releaseDetail, detailArrived;
    await page.route("**/api/v1/**", async route => {
      const req = route.request(), path = new URL(req.url()).pathname, method = req.method();
      const send = (data, status = 200) => route.fulfill({ status, contentType: "application/json", body: JSON.stringify({ code: status, message: status < 400 ? "操作成功" : data, data: status < 400 ? data : null }) });
      if (path === "/api/v1/auth/me") return send({ id: 1, username: "owner", role: "admin" });
      if (path === "/api/v1/tools/catalog") return failTools ? send("工具目录暂时不可用", 503) :
        send({ builtin: [{ model_name: "builtin_lookup", description: longDescription }], user_tools: [tool] });
      if (path === "/api/v1/tools/1" && method === "PUT") { toolSaves.push(req.postDataJSON()); return send("发布版本已变化，请刷新后重试", 409); }
      if (path === "/api/v1/tools/1") {
        const snapshot = structuredClone(tool);
        if (holdDetail) { holdDetail = false; detailArrived?.(); await new Promise(resolve => { releaseDetail = resolve; }); }
        return failDetail ? send("详情暂时不可用", 503) : send(snapshot);
      }
      if (path === "/api/v1/mcp-connections/catalog") return failConnections ? send("连接目录暂时不可用", 503) : send(missingConnection ? [] : [{
        id: 1, name: "工单连接", owner_id: 1, version: 3, enabled: true, can_edit: true, allow_credentials: true, approval_mode: "writes",
        tools: [{ id: 1, remote_name: "lookup", display_name: "lookup", description: "查询", effect: "read", enabled: true, callability: direct }],
      }]);
      if (path === "/api/v1/mcp-connections") return send([{ id: 1, name: "工单连接", transport: "streamable_http", version: 3, enabled: true, args: [], url: "http://fixture.invalid/mcp", has_credentials: true, share_credentials: false, approval_mode: "writes", tools: [] }]);
      if (path === "/api/v1/agents/runtime-limits") return send({ default_max_output_tokens: null, max_output_tokens: 1000000, default_model_timeout_seconds: null, max_model_timeout_seconds: 3600, default_tool_timeout_seconds: 120, max_tool_timeout_seconds: 3600 });
      if (path === "/api/v1/agents/11" && method === "PUT") {
        const body = req.postDataJSON(); agentSaves.push(body);
        if ((body.tool_ids ?? agent.tool_ids).length || (body.mcp_connections ?? agent.mcp_connections).length) return send("配置版本已变化，请刷新后重试", 409);
        agent = { ...agent, ...body, version: agent.version + 1 }; return send(agent);
      }
      if (path === "/api/v1/agents") return send({ items: [agent], total: 1, page: 1, page_size: 12 });
      if (path === "/api/v1/agents/11") return send(agent);
      if (path === "/api/v1/models/available") return send([{ id: 1, display_name: "测试模型", context_window: 8192 }]);
      if (path === "/api/v1/agents/shared" || path === "/api/v1/skills") return send([]);
      if (path === "/api/v1/knowledge-bases") return send({ items: [], total: 0, page: 1, page_size: 100 });
      unexpected.push(`${method} ${path}`); return send("未定义请求", 404);
    });
    await page.goto(`${base}/tools`);
    await page.getByText("工单查询", { exact: true }).waitFor();
    if (width === 1280) {
      const description = page.locator(".tool-description-cell");
      assert.equal(await description.getAttribute("title"), longDescription);
      assert.ok(await description.evaluate(element => element.scrollWidth > element.clientWidth));
      const editButton = await page.getByRole("button", { name: "编辑", exact: true }).boundingBox();
      assert.ok(editButton && editButton.x + editButton.width <= width);
    } else {
      assert.equal(await page.locator(".resource-card-description").textContent(), longDescription);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    }
    await page.getByRole("tab", { name: /内置 Tool/ }).click();
    await page.getByText("builtin_lookup", { exact: true }).waitFor();
    await page.getByRole("tab", { name: /用户 Tool/ }).click();
    failTools = true;
    await page.getByRole("button", { name: "刷新", exact: true }).click();
    await page.getByText("工具目录暂时不可用", { exact: true }).waitFor();
    failTools = false;
    await page.getByRole("button", { name: /^重\s*试$/ }).click();
    await page.getByText("工具目录暂时不可用", { exact: true }).waitFor({ state: "hidden" });
    failDetail = true;
    await page.getByRole("button", { name: "编辑", exact: true }).click();
    const editor = page.getByRole("dialog", { name: "编辑 Tool", exact: true });
    await editor.getByText("工具详情加载失败：详情暂时不可用", { exact: true }).waitFor();
    failDetail = false;
    await editor.getByRole("button", { name: "重试详情", exact: true }).click();
    await editor.getByText("当前发布版本 v1：可直接调用", { exact: true }).waitFor();
    await editor.locator("#tool-name").fill("尚未保存的工具草稿");
    tool = { ...tool, current_version: 2, callability: blocked, callability_checked_at: "2026-11-23T18:05:00+08:00" };
    await editor.getByRole("button", { name: "刷新发布状态", exact: true }).click();
    await editor.getByText("当前发布版本 v2：工具已停用", { exact: true }).waitFor();
    await editor.getByRole("button", { name: /^保\s*存$/ }).click();
    await editor.getByText("发布版本已变化，请刷新后重试", { exact: true }).waitFor();
    assert.equal(toolSaves[0].expected_version, 1);
    await page.screenshot({ path: screenshotPath(`tool-callability-${width}.png`), animations: "disabled" });
    await editor.getByRole("button", { name: "Close", exact: true }).click();
    await editor.waitFor({ state: "hidden" });

    holdDetail = true;
    const held = new Promise(resolve => { detailArrived = resolve; });
    await page.getByRole("button", { name: "编辑", exact: true }).click();
    await held;
    await editor.getByRole("button", { name: "Close", exact: true }).click();
    await page.getByRole("button", { name: "新建脚本工具", exact: true }).click();
    const fresh = page.getByRole("dialog", { name: "新建脚本工具", exact: true });
    await fresh.locator("#tool-name").fill("新建草稿");
    const late = page.waitForResponse(response => new URL(response.url()).pathname === "/api/v1/tools/1");
    releaseDetail(); await late;
    assert.equal(await fresh.locator("#tool-name").inputValue(), "新建草稿");
    await fresh.getByRole("button", { name: "Close", exact: true }).click();

    failTools = true; failConnections = true;
    await page.goto(`${base}/agents`);
    await page.getByRole("button", { name: "编辑", exact: true }).click();
    const agentEditor = page.locator(".agent-studio");
    await openStudioSection(page, "Tools");
    await agentEditor.getByText("工具目录加载失败：工具目录暂时不可用", { exact: true }).waitFor();
    await openStudioSection(page, "MCP Servers");
    await agentEditor.getByText("连接目录加载失败：连接目录暂时不可用", { exact: true }).waitFor();
    failTools = false; failConnections = false;
    await agentEditor.getByRole("button", { name: "重试", exact: true }).click();
    await agentEditor.getByText("工单连接", { exact: true }).waitFor();
    await agentEditor.getByText("全部工具 (1)", { exact: true }).waitFor();
    missingConnection = true;
    await agentEditor.getByRole("button", { name: "刷新连接", exact: true }).click();
    await agentEditor.getByText("连接不可访问，请重新授权或移除", { exact: true }).waitFor();
    await agentEditor.getByRole("button", { name: "移除", exact: true }).click();
    await openStudioSection(page, "Tools");
    const directSelect = agentEditor.locator(".ant-form-item").filter({ has: page.locator("#tool_ids") });
    await directSelect.locator(".ant-select-selection-item-remove").click();
    await agentEditor.getByRole("button", { name: /^保\s*存$/ }).click();
    await agentEditor.getByRole("status").filter({ hasText: /^已保存$/ }).waitFor();
    assert.deepEqual(agentSaves.at(-1).tool_ids, []);
    assert.deepEqual(agentSaves.at(-1).mcp_connections, []);
    assert.deepEqual(errors, []); assert.deepEqual(unexpected, []);
    await context.close();
  }
  console.log("脚本工具与 MCP 连接可调用状态浏览器回归通过");
} finally { await browser.close(); }
