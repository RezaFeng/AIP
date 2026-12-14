# Run、会话与实时恢复

[文档总览](README.md) · [项目首页](../README.md) · [架构与核心业务](architecture.md)

会话与 Run 的 HTTP 接口及契约以 [app/api/v2/sessions.py](../app/api/v2/sessions.py)、[app/api/v2/runs.py](../app/api/v2/runs.py)、[app/schemas/agent_session.py](../app/schemas/agent_session.py) 与 [app/schemas/run.py](../app/schemas/run.py) 为唯一真相源；核心实现位于 [app/services/sessions/](../app/services/sessions/)、[app/services/runs/](../app/services/runs/) 与 [app/services/harness/](../app/services/harness/)。

## 1. V2 原生流式协议与 AG-UI 1.0 契约

Y-Point 统一通过 V2 原生接口对外提供对话提交与实时事件流（消费方如外部前端仓库 `nashu-aip`）：

- **提交运行并可选直连流**：`POST /api/v2/sessions/{session_id}/runs`
  - 默认返回 `201 Created` 与 `RunOut` JSON；支持可选单轮 `thinking_mode` 覆盖（缺省继承 Agent 配置，默认 `auto`）；
  - 当请求头携带 `Accept: text/event-stream` 时直接进入 SSE 订阅，并通过响应头 `X-Y-Point-Run-ID` 与 `X-Y-Point-After` 返回运行标识与初始游标。
- **独立订阅与断线补发**：`GET /api/v2/runs/{run_id}/stream`
  - 使用标准 Bearer 鉴权，支持查询参数 `after` 或标准请求头 `Last-Event-ID`（格式 `{run_id}:{sequence}`）增量重放事件，以及 `include_children=true` 多路聚合子代理事件。
- **事件帧结构与万级并发水平扩展**（实现见 [app/services/runs/streaming/bus.py](../app/services/runs/streaming/bus.py)、[app/services/runs/streaming/ag_ui.py](../app/services/runs/streaming/ag_ui.py) 与 [app/services/runs/streaming/sse.py](../app/services/runs/streaming/sse.py)）：
  - 基于原生 `pydantic_ai.ui.ag_ui.AGUIEventStream` 发射标准 `@ag-ui/core` 1.0 事件帧（带 `id: {run_id}:{sequence}`）。
  - 附带 5 种 Y-Point SSE 信封事件：`y-point.run-state`（主运行状态与中断变化）、`y-point.subagent-state`（子运行状态变化）、`y-point.subagent-frame`（子运行 AG-UI 帧）、`y-point.resource`（主运行正式交付物发布通知）与 `y-point.subagent-resource`（子运行交付物通知）。
  - **O(1) Redis Pub/Sub 多路复用**：启用 `REDIS_ENABLED=True` 时，每台 API 进程由事件循环共享的 `_RedisStreamHub` 仅维持 **1 条** Redis Pub/Sub 连接订阅 `yp:stream:notify`；写入事件时经单次管道（1 RTT）完成 `xadd`、`expire` 与 `publish`，SSE 订阅端以非阻塞 `xread` + 局部 `asyncio.Event`（配 2 秒安全兜底 tick）实时唤醒，彻底消除传统每连接阻塞 `XREAD` 导致的 Redis 连接数线性膨胀；未启用 Redis 时自动回退零依赖进程内事件总线，100% 兼容单机开发与测试。
  - **低负载 30 秒 DB 鉴权复核**：SSE 长连接将数据库会话状态复核周期收敛至 `SSE_AUTH_RECHECK_SECONDS=30.0`（相比高频轮询降低 15 倍数据库负载），同时在每次循环节拍零数据库开销核对内存 `token_expires_at`，保证过期 JWT 仍可毫秒级即时断开。
- **历史消息与产物读取**：通过 `GET /api/v2/sessions/{session_id}/messages` 游标分页读取持久化消息（用户消息挂载 `attachments`，助手消息挂载 `artifacts`），通过 `GET /api/v2/sessions/{session_id}/files` 汇总上传附件与各轮最新正式交付物。

## 2. Run 生命周期与单库 ACID 步骤快照

- **全局同线程 FIFO 排队、改单与发起源**：同 `thread_id` 的排队门控与终态唤醒收敛为 `runs` 核心能力，同一线程同时仅有一个活跃执行槽，个人会话与协作空间主线程忙时新请求自动按 FIFO 排队（而非返回 `409` 阻塞），待当前运行进入终态后自动唤醒下一排队运行；若当前主运行正等待 `DELEGATION` 中断，用户发新消息时自动将子代理转为后台执行并立即运行新消息。所有排队中运行的输入统一经 `POST /api/v2/runs/{run_id}/update-queued` 修改。`AgentRun.trigger_source` 通过 `RunTriggerSource`（`user` / `delegation` / `user_direct` / `ambient` / `handoff`）区分主会话输入、主控委派、子代理直聊、协作空间无 `@` 智能感知主动协助与直达专职受控转交，供工具门控与上下文提示词按发起源差异化收敛。Worker 经数据库租约认领并批量续租，异常退出后由集群运维任务基于快照补偿或安全回收。
- **行动深度匹配**：[app/services/harness/prompts.py](../app/services/harness/prompts.py) 在系统提示中约束轻量问候、自我介绍与简单问答直接回复，不为纯对话请求无故拉起多步规划或重型沙箱构建。
- **单库事务检查点**：执行内核通过 Pydantic AI 原生 `Agent.iter()` 逐步推进，将每步 `ModelMessage` 历史与控制状态持久化至同库表 `yp_run_step_snapshot`，并与 `AgentRun`、`RunInterrupt`、`AgentSession.committed_checkpoint_id` 同事务原子提交。
- **原生上下文压缩与循环守卫**（见 [app/services/harness/loop.py](../app/services/harness/loop.py)）：
  - 集成原生 `ClampOversizedMessages` 与 `TieredCompaction`（`DeduplicateFileReads` + `SummarizingCompaction`），在接近模型窗口时平滑压缩长历史；
  - 集成原生 `DetectLoops`：首次检测重复行为注入纠偏提醒，再次触发抛出 `LoopDetectedError` 终止为 `DOOM_LOOP`；
  - 执行用量采用无硬性调用/Token 截断的 `UsageLimits(request_limit=None)`，并在快照与终态通过 `record_run_usage` 累计只读计数（`model_call_count`、`tool_call_count`、`reported_total_tokens`）。

## 3. 人工中断、纯 DB 审批与中途引导

- **统一中断模型**：原生 `AskUser`（`ask_user_question`）提问与需要确认的写操作工具审批统一落库为 `RunInterrupt`（通过 `DeferredToolRequests` 零重放挂起并释放 Worker 槽位）。
- **纯 DB 审批校验**：决议通过 `POST /api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve` 直接匹配数据库 `RunInterrupt` 中的 `owner_id`、`run_id`、`checkpoint_id`、`call_id` 与 `tool_name`（无需签名令牌或额外锁表）；拒绝或停止任意同批调用时，挂起的同批其他待审调用统一返回 `ToolDenied`。支持经 `/api/v2/sessions/{session_id}/approval-grants*` 查看或撤销会话级免审批授权。
- **运行中途引导（Steering）**：允许在运行期间通过 `POST /api/v2/runs/{run_id}/steer` 追加引导消息，内核在下一步模型调用前消费并确认。

## 4. 同构双原语多 Agent 编排、直达专职与受控转交

核心实现位于 [app/services/sessions/delegation.py](../app/services/sessions/delegation.py) 与 [app/services/sessions/workspace_tasks.py](../app/services/sessions/workspace_tasks.py)：

- **幕后子代理委派汇总（`DelegationToolSource`）**：个人主控（Leader Agent）与协作空间内置 `群助手` 共享 4 个一等公民委派工具：`delegate_to_agent`（支持 `background=True` 后台异步派发）、`await_subagents`、`send_message_to_subagent`、`cancel_subagent`。
  - **一等公民能力对等与空间安全边界**：支持派发已建专职 Agent 或继承父级技能/工具/MCP/代码沙箱（`enable_code_execution=True`）的临时动态分身；`readonly` 工作区模式保留 `execute_python` 分析能力；协作空间内禁止 `shared` 工作区模式，且 `RunTriggerSource.AMBIENT` 触发下对所有外部 MCP 强制施加只读锁。
  - **无损长输出交付**：子代理回复不超过 16,000 字符时直接内联回传主运行；超过 16,000 字符时自动通过 `save_deliverable_text` 无损落盘为 `READY` 正式交付产物，并在回传摘要中携带 `full_output_artifact_id` 与 `full_output_filename`。
  - **子代理线程与直聊**：用户可通过 `GET /api/v2/runs/{run_id}/children`、`GET /api/v2/sessions/{session_id}/subagents` 查看子代理执行过程，或经 `POST /api/v2/sessions/{session_id}/subagents/{thread_id}/runs` 直接在子代理线程发起新一轮对话。父运行进入终态时自动级联取消未结束子运行。
- **台前工作区话题任务看板（`WorkspaceTaskToolSource`）**：同时服务单人 Project 与多人 CollabSpace 的公开编排工具集（`list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task`、`cancel_workspace_task`），在协作空间内强制执行 `evaluate_space_run_access().can_cancel` RBAC 与 `AMBIENT` 破坏性写门控。
- **直达专职与限深 1 跳受控转交（`HandoffToolSource`）**：
  - 个人通用会话中 `@` 单一专职免 Leader 二传手同线程直答（含多模态附件无 `VISION` 能力时的前置 `409` 校验）；`@` 多个专职时仍由 Leader 并行委派并汇总交付。
  - 所有直达专职主运行自动注入自身 `delegation_card` 边界与团队简表，并开放限深 1 跳的 `handoff_to_agent` 工具：转交运行记录 `AgentRun.handoff_from_run_id`、`AgentRun.handoff_reason` 与 `RunTriggerSource.HANDOFF`，严格保持目标专职自有权限与凭据隔离（不越权、不混用凭据），并向用户透明展示转交轨迹。

## 5. 会话内模型切换、步骤级分叉与评测样本

- **会话内模型切换**：新会话继承 Agent 默认模型，非活跃期可通过 `POST /api/v2/sessions/{session_id}/update` 切换模型（活跃 Run 期间禁止切换）；跨供应商复用同一 `thread_id` 检查点磁带时，[app/services/harness/context.py](../app/services/harness/context.py) 的 `sanitize_messages_for_model` 会清洗供应商私有思考块与元数据。
- **步骤级分叉（唯一分叉路径）**：
  - 通过 `GET /api/v2/runs/{run_id}/steps`（[app/services/runs/queries.py](../app/services/runs/queries.py)）查看单次运行的 `RunStepSnapshot` 列表与 `forkable` 状态；
  - 通过 `POST /api/v2/runs/{run_id}/steps/{step_id}/fork`（携带 `Idempotency-Key`，调用 `fork_run_step_from_snapshot` / `fork_checkpoint_state`）在单事务内将指定已闭合步骤快照克隆为独立新会话，后续消息、产物与沙箱工作区完全隔离。
- **无脱敏评测样本提取**：运行所有者可通过 `POST /api/v2/runs/{run_id}/to-evaluation-sample` 直接提取原始用户输入、助手回答与推荐校验片段（严格所有者隔离，无多余脱敏失真）。

## 6. 主动取消与失败后的安全续聊

调用 `POST /api/v2/runs/{run_id}/cancel` 后运行先进入 `cancel_requested`，Worker 收到取消信号后立即中断模型/工具协程，通过 `close_interrupted_messages` 与 `persist_closed_interrupted_snapshot`（[app/services/harness/context.py](../app/services/harness/context.py)）对悬空工具调用补齐闭合结果并持久化已公开正文，随后进入 `cancelled`。下一轮用户提问可直接衔接既有检查点上下文，绝不自动重放上一轮中断前已发出的外部写操作。
