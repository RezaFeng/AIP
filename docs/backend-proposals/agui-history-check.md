# 提案：AG-UI 提交时改用会话版本做并发校验，避免每次重建并比对完整历史

> 状态：方案说明，待讨论。已提交为 issue：https://github.com/ExileLine/y-point/issues/2
> 提出方：南枢前端（nashu-aip）对话页对接 `POST /agents/{agent_id}/ag-ui` 过程中发现的性能与冲突问题。

## 1. 业务场景

南枢的对话页直接对接 y-point 的 AG-UI 入口。业务人员与 AI员工的对话往往很长（多轮问答、技能读取、工具调用），每次追问都要提交一次 `RunAgentInput`。

用户期望发送后立即看到回答开始生成；同一对话可能同时在两个标签页打开，或在等待时重复点击发送。

## 2. 现状与限制

y-point 的能力声明为 `"history": "server-public-history-exact-match"`（`app/api/v1/ag_ui.py:104`）。提交新消息时：

1. 客户端必须先 `GET /agents/{agent_id}/ag-ui/threads/{session_id}` 读取完整公开历史（`ag_ui.py:116-133`），再把它原样放进 `RunAgentInput.messages`。
2. 服务端在 `run_agent` 中再次调用 `public_history` 重建历史，并与客户端提交的历史逐条比对，不一致即返回 409「消息历史与服务器公开历史不一致，请读取 threads 快照后重试」（`ag_ui.py:163-166`）。
3. `public_history`（`ag_ui.py:38-67`）对会话中的每一轮运行都调用 `load_projection`，从 `AgentRunEvent` 全量重放投影（`app/services/ag_ui_projection.py:304`）。已结束的运行投影不会再变化，但每次都会重算。

实测（SQLite，本地 `DEBUG=False`）：一个约 56 条公开消息的对话，`GET /threads/{id}` 每次耗时 **2～5 秒**；提交时服务端重建同样的历史，`POST /ag-ui` 在开始输出前也要再等数秒。用户感知为「发送后 5～10 秒才开始回答」，对话越长越慢。

由此带来的问题：

- **延迟翻倍**：同一份历史在读取和提交时各重建一次。
- **容易误判冲突**：读取历史到提交之间有数秒空窗。期间若重复点击发送、另一个标签页先发了一轮、或上一轮刚结束还在补写事件，客户端手里的历史就过时了，提交会被 409 拒绝。前端只能「重读历史再重试」，而重读又要数秒。
- **客户端提交的历史并不参与执行**：`run_agent` 只取最后一条用户消息作为 `input_text`（`SessionRunCreateIn(input_text=body.messages[-1].content, ...)`），完整历史仅用于比对，实际是一个代价很高的并发校验。而 `forwardedProps.expected_session_version` 已能表达「我基于哪个版本的会话提交」（`app/api/v1/agent_sessions.py:386`）。

## 3. 方案建议

### 3.1 提供以会话版本为准的校验模式（推荐）

当客户端在 `forwardedProps` 中提供 `expected_session_version` 时，以会话版本作为并发校验依据，跳过完整历史比对：

- `messages` 只需包含新的用户消息（或允许客户端提交其已知的历史，但服务端不再逐条比对）。
- 版本不一致时返回 409，并带上可区分的原因码与当前版本，例如：

  ```json
  {
    "code": 10005,
    "message": "会话已更新，请刷新后重试",
    "data": { "reason": "session_version", "version": 13 }
  }
  ```

- 在 `GET /capabilities` 中声明该模式，例如 `"history": "server-authoritative-version-check"`；未提供 `expected_session_version` 的通用客户端维持现有逐条比对，保持兼容。

### 3.2 缓存已结束运行的公开消息（与 3.1 互补）

已进入终态的运行，其投影与公开消息不会再变化，可以在运行结束时持久化 `projection_messages` 的结果（或按 `run_id + event_seq` 缓存），`public_history` 只需重放尚未结束的运行。这样 `GET /threads/{id}` 与历史比对都会变为与新增轮次相关的开销，长对话不再线性变慢。

### 3.3 冲突原因结构化

`ag_ui.py` 中「历史不一致」「会话版本已变化」「会话模型已变化」「运行中」目前都是 409 + 中文文案。建议在响应 `data` 中附带 `reason`（如 `history_mismatch`、`session_version`、`session_model`、`session_busy`），客户端可以只对可重试的原因自动重试，不必匹配文案。

## 4. 兼容与安全

- 3.1 为可选模式，由 `expected_session_version` 触发并在能力声明中公布；现有通用 AG-UI 客户端不受影响。
- 执行时始终使用服务器侧历史（现状已是如此），不信任客户端提交的历史内容，因此放宽比对不会让客户端注入或篡改上下文。
- 会话版本在每次提交新运行（`agent_sessions.py:448`）和修改会话（`:276`）时递增，运行中再提交又会被 `_ensure_idle` 拒绝，因此版本足以识别「基于过时状态提交」。
- 3.2 的缓存只针对终态运行，并以 `event_seq` 校验，不影响断线续传与审批恢复（`resume` 路径的比对可同样改用版本或缓存）。

## 5. 南枢前端的临时处理

在后端支持前，前端提交时直接使用页面已加载的历史（新对话使用空历史），收到 409 时重新读取一次历史再提交（`src/features/chat/submit.ts`）；提交期间输入框显示加载并拒绝重复提交。后端支持 3.1 后，删除重新读取与重试逻辑，改为只带会话版本提交。
