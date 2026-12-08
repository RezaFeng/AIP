import { emptySessionApprovalPolicy, agUiFrames, agUiSse, agUiSnapshot, agUiData, agUiPost } from "./ag-ui-fixtures.mjs";
import { screenshotPath } from "./screenshot-paths.mjs";
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const base = process.env.WEB_BASE_URL || 'http://127.0.0.1:5173';
const browser = await chromium.launch({ headless: true, ...(process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : { channel: 'chrome' }) });
const now = '2026-11-04T12:00:00+08:00';
const call = (call_id, kind, name, status, sequence) => ({ call_id, kind, name, status, sequence });
const finalCalls = [
  call('skill-1', 'skill', 'travel-policy@v2', 'succeeded', 1),
  call('tool-1', 'tool', 'calculate_cost', 'failed', 2),
  call('tool-2', 'tool', 'calculate_cost', 'succeeded', 3),
  call('mcp-1', 'mcp', '订单与差旅审批核验服务'.repeat(2), 'succeeded', 4),
];
const historical = [call('old-skill', 'skill', 'report-helper@v1', 'succeeded', 1), call('old-unknown', 'tool', 'remote_write', 'interrupted', 3)];
const message = (id, run_id, role, content, calls = []) => ({ id, run_id, role, content, calls, create_time: now, attachments: [], artifacts: [] });
let assertions = 0;
async function fixture(page) {
  await page.addInitScript(() => sessionStorage.setItem('yp.access_token', 'fixture'));
  const session = { id: 'calls', agent_id: 11, title: '调用记录验证', archived: false, version: 1, create_time: now, update_time: now };
  let run = { id: 'run-live', session_id: 'calls', agent_id: 11, state: 'running', failure_code: null, create_time: now, update_time: now };
  let phase = 'running', releaseStream, complete = false, fail = false, reads = 0, streamOpened;
  const gate = new Promise(resolve => { releaseStream = resolve; });
  const opened = new Promise(resolve => { streamOpened = resolve; });
  const paths = [], unexpected = [];
  const events = finalCalls.map((row, index) => ({ sequence: index + 1, event_type: row.status === 'failed' ? 'tool_failed' : 'tool_completed', state: 'running', content: null, tool_call_id: row.call_id, tool_name: row.kind === 'skill' ? `skill:${row.name}` : row.kind === 'mcp' ? 'mcp_1_verify' : `user_tool_1_${row.name}` }));
  const textEvent = { sequence: 5, event_type: 'text_delta', state: 'running', content: '已完成本轮处理，工具失败不会掩盖其他成功调用。' };
  await page.route('**/api/v1/**', async route => {
    const req = route.request(), url = new URL(req.url()), path = url.pathname; paths.push(path);
    let data;
    if (/\/sessions\/[^/]+\/approval-policy$/.test(path)) return route.fulfill({ contentType: 'application/json', body: JSON.stringify({ code: 200, data: emptySessionApprovalPolicy }) });
    if (path === '/api/v1/agents/runtime-limits') data = { upload_max_bytes: 10485760, context_max_bytes: 20971520, max_files: 5 };
    else if (/\/sessions\/[^/]+\/models$/.test(path)) data = [];
    else if (/\/sessions\/[^/]+\/metrics$/.test(path)) data = { run_count: 2, active_run_count: 0, elapsed_ms: 12340, total_tokens: 1250, missing_duration_runs: 0, calculated_at: now };
    else if (path === '/api/v1/auth/me') data = { id: 1, username: 'tester', role: 'user' };
    else if (path === '/api/v1/agents/11') data = { id: 11, name: '差旅助手', enabled: true, default_model_id: 1 };
    else if (path === '/api/v1/agents/11/sessions') data = { items: [session], total: 1, page: 1, page_size: 20 };
    else if (path.endsWith('/sessions/calls')) data = session;
    else if (path.endsWith('/ag-ui/threads/calls')) data = [
      message(1, 'run-old', 'user', '历史问题', historical),
      message(2, 'run-old', 'assistant', '这是历史回答。', historical),
      message(3, 'run-failed', 'user', '这个轮次没有最终回复', [call('failed-old', 'tool', 'weather_lookup', 'failed', 1)]),
      message(4, 'run-plain', 'user', '普通问题'),
      message(5, 'run-plain', 'assistant', '没有调用资源的回答。'),
      message(6, 'run-live', 'user', '请检查费用并检索差旅制度'),
      ...(complete ? [message(7, 'run-live', 'assistant', textEvent.content, finalCalls)] : []),
    ].filter(item => item.id > Number(url.searchParams.get('after') || 0));
    else if (path.endsWith('/calls/runs')) data = { items: [run], total: 1, page: 1, page_size: 20 };
    else if (path === '/api/v1/runs/run-live/calls') {
      reads++;
      if (fail) return route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 500, message: '暂不可用' }) });
      data = phase === 'running' ? finalCalls.map(row => ({ ...row, status: 'running' })) : finalCalls;
    } else if (path === '/api/v1/runs/run-live/ag-ui/snapshot') {
      reads++;
      if (fail) return route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 500, message: '暂不可用' }) });
      const all = phase === 'running' ? [] : [...events, textEvent];
      const after = Number(url.searchParams.get('after') || 0);
      data = agUiSnapshot(run, agUiFrames(run, all, { calls: finalCalls.map(row => ({ ...row, status: "running" })) }), after);
    } else if (path === '/api/v1/runs/run-live/stream-ticket') data = { expires_in: 300 };
    else if (path === '/api/v1/runs/run-live/stream') {
      streamOpened(); await gate;
      return route.fulfill({ contentType: 'text/event-stream', body: fail ? '' : agUiSse(run.id,
        agUiFrames(run, [...events, textEvent], { calls: finalCalls.map(row => ({ ...row, status: 'running' })) }), Number(url.searchParams.get('after') || 0)) });
    } else if (path.endsWith('/ag-ui/snapshot')) {
      const runId = path.split('/')[4];
      const saved = runId === 'run-old' ? historical : runId === 'run-failed' ? [call('failed-old', 'tool', 'weather_lookup', 'failed', 1)] : [];
      const historicalRun = { id: runId, session_id: 'calls', create_time: now, state: runId === 'run-failed' ? 'failed' : 'completed' };
      data = agUiSnapshot(historicalRun, agUiFrames(historicalRun, [], { calls: saved }));
    } else if (path === '/api/v1/runs/run-live') data = run;
    else { unexpected.push(path); return route.abort(); }
    return route.fulfill({ contentType: 'application/json', body: JSON.stringify({ code: 200, message: '操作成功', data: agUiData(path, data) }) });
  });
  return { paths, unexpected, opened, get reads() { return reads; }, eventsFail() { phase = 'finished'; fail = true; releaseStream(); }, restore() { fail = false; }, complete() { complete = true; run = { ...run, state: 'completed' }; }, toolFailure() { complete = false; run = { ...run, state: 'failed', failure_code: 'tool_error' }; } };
}
try {
  for (const [layout, width, height] of [['desktop', 1280, 900], ['mobile', 375, 812]]) {
    const context = await browser.newContext({ viewport: { width, height } });
    const page = await context.newPage(), errors = []; page.on('pageerror', error => errors.push(error.message));
    const f = await fixture(page);
    await page.goto(`${base}/agents/11/sessions/calls`);
    const history = page.locator('[data-message-id="2"]');
    await history.locator('.run-history > button').click();
    await history.locator('.run-activity').waitFor();
    assert.equal(await history.locator('.run-call').count(), 2);
    assert.ok((await history.locator('[data-call-id="old-skill"]').innerText()).includes('成功'));
    assert.ok((await history.locator('[data-call-id="old-unknown"]').innerText()).includes('结果未确认')); assertions += 3;
    assert.equal(await page.locator('[data-message-id="1"] .run-calls').count(), 0);
    assert.equal(await page.locator('[data-message-id="5"] .run-calls').count(), 0);
    const failedHistory = page.locator('[data-call-run="run-failed"]');
    await failedHistory.locator('.run-history > button').click();
    await failedHistory.locator('.run-call').waitFor();
    assert.ok((await failedHistory.innerText()).includes('weather_lookup'));
    assert.ok((await page.locator('[data-call-run="run-failed"]').innerText()).includes('失败')); assertions += 4;
    assert.ok(await history.locator('.run-activity').evaluate(el => el.compareDocumentPosition(el.closest('.session-message-main').querySelector('.session-message-content')) & Node.DOCUMENT_POSITION_FOLLOWING)); assertions++;
    const live = page.locator('[data-stream-run="run-live"]');
    await live.locator('.run-call-running').nth(3).waitFor();
    assert.equal(await live.locator('.run-call').count(), 4);
    assert.equal(await live.locator('.message-streaming').count(), 0);
    assert.equal(f.paths.some(path => /runs\/(run-old|run-failed|run-plain)\/calls/.test(path)), false); assertions += 3;
    await f.opened; const reads = f.reads;
    f.eventsFail();
    await page.waitForFunction(() => document.querySelector('[data-stream-run]') !== null);
    const deadline = Date.now() + 8000;
    while (f.reads <= reads && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 30));
    assert.ok(f.reads > reads);
    assert.equal(await live.locator('.run-call-failed').count(), 0); assertions += 2;
    f.restore();
    await live.locator('[data-call-id="tool-1"] .run-call-failed').waitFor();
    assert.equal(await live.locator('.run-call-succeeded').count(), 3);
    assert.equal(await live.locator('.run-call-failed').count(), 1);
    assert.equal(await live.locator('.run-call').count(), 4); assertions += 3;
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true); assertions++;
    await live.scrollIntoViewIfNeeded(); await page.mouse.move(0, 0);
    await page.screenshot({ path: screenshotPath(`y-point-run-calls-${layout}.png`), animations: 'disabled' });
    f.complete();
    await page.locator('[data-message-id="7"]').waitFor({ timeout: 12000 });
    const final = page.locator('[data-message-id="7"]');
    await final.locator('.run-history > button').click();
    await final.locator('.run-call').nth(3).waitFor();
    assert.equal(await final.locator('.run-call').count(), 4);
    assert.equal(await page.locator('[data-stream-run="run-live"]').count(), 0);
    assert.equal(await final.locator('.run-call-failed').count(), 1); assertions += 3;
    await page.reload(); await final.waitFor();
    await final.locator('.run-history > button').click();
    await history.locator('.run-history > button').click();
    await final.locator(".run-call").nth(3).waitFor({ state: "attached" });
    await page.locator("[data-call-id=old-skill]").waitFor({ state: "attached" });
    await page.locator("[data-call-run=run-failed]").waitFor();
    assert.equal(await final.locator('.run-call').count(), 4);
    assert.equal(await final.locator('.run-call-failed').count(), 1);
    assert.equal(await page.locator('[data-call-run="run-failed"]').count(), 1);
    assert.equal(await page.locator('[data-call-id="old-skill"]').count(), 1);
    assert.deepEqual(f.unexpected, []); assert.deepEqual(errors, []); assertions += 6;
    f.toolFailure();
    await page.reload();
    await page.getByText('工具执行失败，请展开失败的工具调用查看原因，并检查工具参数、服务状态或配置', { exact: true }).waitFor();
    assert.equal(await page.getByText('模型请求失败，可重新发送或切换模型；如持续失败请检查供应商连接', { exact: true }).count(), 0);
    assertions += 2;
    await context.close(); console.log(`${layout}: 历史与实时调用、逐次结果、失败轮次、错误重试、最终消息与刷新恢复通过`);
  }
  console.log(`调用状态浏览器契约回归通过：${assertions} 项断言；使用虚构接口响应，不调用真实模型和工具。`);
} finally { await browser.close(); }
