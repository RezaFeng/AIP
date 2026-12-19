# Run、会话与实时恢复

[文档总览](README.md) · [系统边界](architecture.md) · [空间路由](spaces.md)

以下路径相对于 `/api/v2`。会话承载历史，一次 `Run` 记录一次执行。客户端应保存运行 ID 和最后消费的事件序号，以便断线恢复。

## 提交与订阅

| 操作 | 接口 | 客户端行为 |
| --- | --- | --- |
| 提交 | `POST /sessions/{session_id}/runs` | 默认返回 `201` 和 `RunOut`。单轮可传 `thinking_mode`，省略时继承 Agent 配置。 |
| 提交并订阅 | 同一接口，携带 `Accept: text/event-stream` | 从 `X-Y-Point-Run-ID` 和 `X-Y-Point-After` 读取运行 ID 与初始游标。 |
| 重连 | `GET /runs/{run_id}/stream` | 使用 Bearer 鉴权，传 `after` 或 `Last-Event-ID: {run_id}:{sequence}`。需要合并子代理事件时传 `include_children=true`。 |
| 查历史 | `GET /sessions/{session_id}/messages` | 游标分页。用户附件在 `attachments`，助手交付物在 `artifacts`。 |
| 查文件 | `GET /sessions/{session_id}/files` | 汇总上传附件与各轮最新正式交付物。 |
| 查黑板 | `GET /sessions/{session_id}/blackboard` | 返回结构化协作黑板快照（`BlackboardSnapshotOut`），含进展摘要、活跃/待同步任务、收件箱信号、项目兄弟话题与带 `change_summary` 的共享文件。 |

### SSE 事件与鉴权

[AG-UI 适配器](../app/services/runtime/streaming/ag_ui.py) 输出 `@ag-ui/core` 1.0 事件。平台扩展事件分为四类（均不占用 AG-UI 帧序号 `sequence`）。

- `y-point.run-state` 与 `y-point.subagent-state` 通知主、子运行状态、细粒度 `execution_phase`、`active_interrupt_kind`、DAG `task_list`（含 `parent_id`/`depends_on`/`assigned_run_ids`/`deliverable_artifact_ids`）与分项 Token（`reported_input_tokens`/`reported_cached_input_tokens`/`reported_output_tokens`/`reported_reasoning_tokens`）变化。
- `y-point.subagent-frame` 封装子运行的 AG-UI 帧。
- `y-point.resource` 与 `y-point.subagent-resource` 通知正式交付物发布。
- `y-point.blackboard` 在主运行流初始同步及黑板修订号变更时由 [会话黑板服务](../app/services/sessions/blackboard.py)（经 `RunBlackboardProvider`）生成并按 `fingerprint` 去重推送；[事件总线](../app/services/runtime/streaming/bus.py) 维护跨进程黑板修订号，空闲轮询周期修订号未变时直接短路跳过查库。

[事件总线](../app/services/runtime/streaming/bus.py) 在单机模式使用进程内通知与环形缓冲；启用 Redis 后通过共享 Pub/Sub 与 Redis Stream 承载高频增量帧（`TEXT_MESSAGE_CONTENT`、`REASONING_MESSAGE_CONTENT`、`TOOL_CALL_ARGS`），并提供 $O(1)$ 尾部游标与跨进程黑板修订号计数，仅在结构边界将完整折叠块连同切片元数据（`ag_ui_seq`/`ag_ui_chunks`）一次性落盘。[运行事件](../app/services/runtime/attempts.py) 与 [SSE 订阅](../app/services/runtime/streaming/sse.py) 在重连时按 `after+1` 严格连续展开帧号，无损兼容历史逐行事件。

## 排队、执行与恢复

同一 `thread_id` 同时只有一个执行槽。忙时新请求按 FIFO 排队，排队中的输入可通过 `POST /runs/{run_id}/update-queued` 修改。若主运行正在等待委派结果，用户发新消息会将等待中的委派转为后台执行。

Worker 通过数据库租约认领和续租，队列按 `handoff > P0 > P1 > P2` 优先级与同层 `tenant_id -> owner_id -> parent_run_id` 层次公平调度。`Agent.iter()` 每步新增消息以不可变分块写入 `yp_thread_message_chunk`，`yp_run_step_snapshot` 仅存 `message_refs_json` 索引与控制状态，随运行、中断和会话检查点在同一数据库事务提交；超期终态中间快照由 `prune_terminal_step_snapshots` 定期回收。

[执行循环](../app/services/runtime/steps.py) 取消固定步数硬截断，使用 `ClampOversizedMessages`、`TieredCompaction` 与 [比例上下文预算器](../app/core/context_budget.py) 动态分配注入区；`SemanticLivenessCapability` 追踪进展指纹，首次连续空转注入自省换路提示，再次空转安全挂起为 `stagnation_alert` 中断等待确认；`before_model_request` 在压缩完成后消费运行态收件箱事件并经 `WireRequestEnricher` 仅向出站副本注入记忆参考（绝不污染快照）。`record_run_usage` 同步累加 `reported_input_tokens`、`reported_cached_input_tokens`、`reported_output_tokens` 与 `reported_reasoning_tokens`。

## 人工干预

- **提问、审批、休眠与停滞确认**　`AskUser`、受控写工具审批、主动休眠工具 `sleep_execution`（`timer` / `external_event`）及语义停滞告警（`stagnation_alert`）均保存为 `RunInterrupt` 并在挂起后立即释放执行槽。人工处置走 `POST /runs/{run_id}/interrupts/{interrupt_id}/resolve`；定时休眠由 Worker 巡检到期自动恢复；外部事件通过 `POST /runs/events/{correlation_key}` 按租户唤醒。
- **反应式收件箱合并唤醒**　[会话收件箱](../app/services/sessions/inbox.py) 将后台子代理终态/阻塞与工作区任务完成事件写入 `yp_session_inbox_event`：主运行在途时步间直投，主线程空闲时经 `session_inbox` 作业池防抖合并后派生 `reactive_wakeup` 续接主运行。
- **撤销授权**　通过 `/sessions/{session_id}/approval-grants` 相关接口查询和撤销会话授权。空间审批另有[权限限制](spaces.md)。
- **中途引导**　运行期间向 `POST /runs/{run_id}/steer` 追加引导，执行内核在下一步模型调用前消费并确认。
- **取消与续聊**　`POST /runs/{run_id}/cancel` 发出取消请求。Worker 中断执行，补齐悬空工具调用的结果并保存已公开正文。后续轮次可从闭合的检查点继续，避免自动重放已发出的外部写操作。

## 委派、公开任务与转交

| 目标 | 入口 | 执行方式 |
| --- | --- | --- |
| 主控汇总与批处理 | [委派内核](../app/services/sessions/delegation.py) / [子代理工具](../app/services/sessions/subagent_tools.py) | `delegate_to_agent` 无固定 8 条派单硬上限，支持 `wait="all"|"any"`、`input_artifact_ids` 跨子代理直通、`model_tier` 分档与 `waiting_human` 冒泡唤醒；`map_subagents` 确定性扇出批处理并按 Schema 汇总 JSONL 交付物；`write_plan` 支持多步并发 DAG 拓扑校验，派生子运行与交付物回流经 `link_run_task_metadata` 行锁合并并同步刷新活跃 `RunPlanStore` 的 `assigned_run_ids` 与 `deliverable_artifact_ids`。默认工作区个人会话主运行完成时同步更新 `last_reply_preview` 与 `topic_digest_json` 并在 `SessionOut` 暴露。 |
| 在项目或空间看板跟进话题 | [WorkspaceTaskToolSource](../app/services/sessions/workspace_tasks.py) | `list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task`、`cancel_workspace_task` 按作用域校验权限。 |
| 专职直接回答或转交 | `handoff_to_agent` | 个人通用会话点名单个专职时由其直接回答，点名多个时主控汇总。直达专职最多转交一次，记录 `handoff_from_run_id` 和 `handoff_reason`，目标使用自己的权限与凭据。 |

子代理的 `readonly` 工作区允许 Python 分析。后台委派和空间内委派禁止 `shared` 工作区。超过 16,000 字符的子代理回复保存为正式交付物，摘要包含 `full_output_artifact_id` 和 `full_output_filename`。

通过 `GET /runs/{run_id}/children` 查看子运行，或通过 `GET /sessions/{session_id}/subagents` 查看子代理线程。向 `POST /sessions/{session_id}/subagents/{thread_id}/runs` 提交追问。

## 模型切换、分叉与评测

- 会话无活跃运行时，通过 `POST /sessions/{session_id}/update` 切换模型。跨供应商复用历史时，[上下文处理](../app/services/harness/context.py) 清理供应商私有思考块和元数据。
- 先从 `GET /runs/{run_id}/steps` 选择 `forkable` 步骤，再携带 `Idempotency-Key` 调用 `POST /runs/{run_id}/steps/{step_id}/fork`。新会话从闭合快照开始，后续消息、产物和沙箱工作区独立。
- 会话无活跃运行时，可通过 `POST /sessions/{session_id}/rewind`（支持 `If-Match`）将个人会话原地回退至指定主运行之前：软删除目标轮次及后续运行、消息、步骤快照与收件箱事件，并将检查点回拨至上一轮或分叉种子快照；已上传附件、S3 审计记录与 `/workspace` 沙箱文件保持不变。
- 运行所有者可通过 `POST /runs/{run_id}/to-evaluation-sample` 提取评测样本。样本包含未脱敏的原始输入和回答，分享前需检查敏感内容。
