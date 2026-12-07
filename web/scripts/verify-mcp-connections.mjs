import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { screenshotPath } from './screenshot-paths.mjs';

const base = process.env.WEB_BASE_URL || 'http://127.0.0.1:5173';
const browser = await chromium.launch({ headless: true, ...(process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : { channel: 'chrome' }) });
let checks = 0;
try {
  for (const [layout, width] of [['desktop', 1280], ['mobile', 375]]) {
    const context = await browser.newContext({ viewport: { width, height: 1000 }, colorScheme: layout === 'mobile' ? 'dark' : 'light', reducedMotion: 'reduce' });
    await context.addInitScript(() => sessionStorage.setItem('yp.access_token', 'fixture-token'));
    const page = await context.newPage();
    const connections = [], saved = [], errors = [], unexpected = [];
    let conflict = false;
    page.on('pageerror', error => errors.push(error.message));
    await page.route('**/api/v1/**', async route => {
      const req = route.request(), path = new URL(req.url()).pathname, method = req.method();
      const send = (data, status = 200) => route.fulfill({ status, contentType: 'application/json', body: JSON.stringify({ code: status, message: status === 200 ? '操作成功' : data, data: status === 200 ? data : null }) });
      if (path === '/api/v1/auth/me') return send({ id: 1, username: 'mcp-tester', role: 'admin' });
      if (path === '/api/v1/tools/catalog') return send({ builtin: [], user_tools: [] });
      if (path === '/api/v1/mcp-connections/stdio-profiles') return send([{ name: 'local_docs', env_keys: ['API_KEY'] }]);
      if (path === '/api/v1/mcp-connections' && method === 'GET') return send(connections);
      const output = (body, previous) => ({
        id: previous?.id || connections.length + 1,
        name: body.name,
        transport: body.transport,
        version: (previous?.version || 0) + 1,
        enabled: body.enabled ?? true,
        stateful: Boolean(body.stateful),
        share_credentials: Boolean(body.share_credentials),
        approval_mode: body.approval_mode || 'writes',
        auth_type: body.auth_type || 'none',
        api_key_header: body.api_key_header || null,
        header_names: Object.keys(body.headers || {}),
        sensitive_header_names: Object.keys(body.sensitive_headers || {}),
        has_credentials: Boolean(body.bearer_token || body.api_key || Object.keys(body.env || {}).length || (previous?.has_credentials && !body.clear_credentials)),
        url: body.url || null,
        stdio_profile: body.stdio_profile || null,
        args: body.args || [],
        tools: previous?.tools || [],
      });
      if (path === '/api/v1/mcp-connections' && method === 'POST') {
        const body = req.postDataJSON(); saved.push({ method, body });
        const item = output(body); connections.push(item); return send(item);
      }
      const match = /^\/api\/v1\/mcp-connections\/(\d+)(\/sync)?$/.exec(path);
      if (match) {
        const id = Number(match[1]), index = connections.findIndex(item => item.id === id);
        if (index < 0) return send('连接不存在', 404);
        if (match[2] === '/sync' && method === 'POST') {
          const synced = [
            { id: id * 10 + 1, remote_name: 'lookup', display_name: 'lookup', description: '查询资料', effect: 'read', enabled: true },
            { id: id * 10 + 2, remote_name: 'create_note', display_name: 'create_note', description: '写入记录', effect: 'write', enabled: true },
          ];
          connections[index] = { ...connections[index], tools: synced };
          return send({ total: synced.length, added: synced.length, updated: 0, disabled: 0, tools: synced });
        }
        if (method === 'PUT') {
          const body = req.postDataJSON(); saved.push({ method, body });
          if (conflict) { conflict = false; return send('MCP 连接版本已变化，请刷新后重试', 409); }
          assert.equal(body.expected_version, connections[index].version); checks++;
          connections[index] = output(body, connections[index]); return send(connections[index]);
        }
        if (method === 'DELETE') { connections.splice(index, 1); return send(null); }
      }
      unexpected.push(`${method} ${path}`); return send('unexpected fixture request', 404);
    });
    await page.goto(`${base}/tools`);
    await page.getByRole('button', { name: '新建脚本工具', exact: true }).click();
    const scriptDraft = page.getByRole('dialog', { name: '新建脚本工具', exact: true });
    await scriptDraft.getByRole('combobox', { name: '脚本语言', exact: true }).waitFor(); checks++;
    assert.equal(await scriptDraft.getByRole('combobox', { name: 'Tool MCP 连接' }).count(), 0); checks++;
    await scriptDraft.getByRole('button', { name: 'Close', exact: true }).click();
    await page.getByRole('tab', { name: 'MCP 连接', exact: true }).click();
    await page.waitForURL('**/mcp-connections');
    await page.getByRole('heading', { name: 'MCP 连接', exact: true }).waitFor();
    assert.equal(await page.getByRole('button', { name: '新建脚本工具', exact: true }).count(), 0); checks++;
    const manager = page.getByRole('region', { name: 'MCP 连接管理', exact: true });
    await manager.getByText('尚未配置 MCP 连接', { exact: true }).waitFor(); checks++;
    await manager.getByRole('button', { name: '新建 MCP 连接', exact: true }).click();
    const editor = () => page.getByRole('dialog', { name: /^(新建|编辑) MCP 连接$/ });
    await editor().getByLabel('连接名称', { exact: true }).fill('共享资料服务');
    await editor().getByLabel('连接 MCP 地址', { exact: true }).fill('http://mcp.example.com:8080/mcp');
    await editor().getByLabel('连接 Bearer 凭据', { exact: true }).fill('fixture-private-token');
    await editor().getByRole('button', { name: '保存连接', exact: true }).click();
    await editor().waitFor({ state: 'hidden' });
    assert.equal(saved.at(-1).body.bearer_token, 'fixture-private-token'); checks++;
    assert.equal(saved.at(-1).body.url, 'http://mcp.example.com:8080/mcp'); checks++;
    assert.equal(await manager.getByText('fixture-private-token', { exact: true }).count(), 0); checks++;

    const remote = manager.getByRole('article', { name: '共享资料服务', exact: true });
    await remote.getByRole('button', { name: '同步工具', exact: true }).click();
    await remote.getByText('lookup', { exact: true }).waitFor(); checks++;
    await remote.getByText('create_note', { exact: true }).waitFor(); checks++;
    await remote.getByRole('button', { name: '收起工具', exact: true }).click();
    await remote.getByRole('button', { name: '查看工具 (2)', exact: true }).waitFor(); checks++;

    await remote.getByRole('button', { name: '编辑连接', exact: true }).click();
    assert.equal(await editor().getByLabel('连接 Bearer 凭据', { exact: true }).inputValue(), ''); checks++;
    await editor().getByRole('switch', { name: '共享 MCP 连接凭据', exact: true }).click();
    conflict = true;
    await editor().getByRole('button', { name: '保存连接', exact: true }).click();
    await editor().getByText('MCP 连接版本已变化，请刷新后重试', { exact: true }).waitFor(); checks++;
    await editor().getByRole('button', { name: '保存连接', exact: true }).click();
    await editor().waitFor({ state: 'hidden' });
    assert.equal(saved.at(-1).body.bearer_token, undefined); checks++;
    assert.equal(saved.at(-1).body.share_credentials, true); checks++;

    await manager.getByRole('button', { name: '新建 MCP 连接', exact: true }).click();
    await editor().getByLabel('连接名称', { exact: true }).fill('本地资料服务');
    await editor().locator('.ant-select').filter({ has: page.getByRole('combobox', { name: 'MCP 传输方式', exact: true }) }).click();
    await page.locator('.ant-select-dropdown:visible .ant-select-item-option-content').filter({ hasText: /^stdio$/ }).click();
    await editor().locator('.ant-select').filter({ has: page.getByRole('combobox', { name: 'stdio 启动配置', exact: true }) }).click();
    await page.locator('.ant-select-dropdown:visible .ant-select-item-option-content').filter({ hasText: 'local_docs' }).click();
    await editor().getByLabel('stdio 追加参数', { exact: true }).fill('["--read-only"]');
    await editor().getByLabel('stdio 凭据环境变量', { exact: true }).fill('{"API_KEY":"fixture-env-key"}');
    await editor().getByRole('button', { name: '保存连接', exact: true }).click();
    await editor().waitFor({ state: 'hidden' });
    assert.equal(saved.at(-1).body.transport, 'stdio'); checks++;
    assert.deepEqual(saved.at(-1).body.env, { API_KEY: 'fixture-env-key' }); checks++;
    await page.reload();
    const local = manager.getByRole('article', { name: '本地资料服务', exact: true });
    await local.getByText('stdio', { exact: true }).waitFor(); checks++;
    assert.equal(await manager.getByRole('article').count(), 2); checks++;
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true); checks++;
    await page.screenshot({ path: screenshotPath(`mcp-connections-${layout}.png`), animations: 'disabled' });
    assert.deepEqual(errors, []); checks++;
    assert.deepEqual(unexpected, []); checks++;
    await context.close();
  }
  console.log(`MCP 连接浏览器回归通过：${checks} 项断言`);
} finally { await browser.close(); }
