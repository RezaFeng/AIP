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

### SSE 事件与鉴权

[AG-UI 适配器](../app/services/runs/streaming/ag_ui.py) 输出 `@ag-ui/core` 1.0 事件。平台扩展事件分为三类。

- `y-point.run-state` 与 `y-point.subagent-state` 通知主、子运行状态和中断变化。
- `y-point.subagent-frame` 封装子运行的 AG-UI 帧。
- `y-point.resource` 与 `y-point.subagent-resource` 通知正式交付物发布。

[事件总线](../app/services/runs/streaming/bus.py) 在单机模式使用进程内通知。启用 Redis 后，`_RedisStreamHub` 共享 Pub/Sub 连接，订阅端以非阻塞读取补齐事件。[SSE 订阅](../app/services/runs/streaming/sse.py) 每轮检查令牌过期时间，默认每 30 秒复核数据库会话状态。

## 排队、执行与恢复

同一 `thread_id` 同时只有一个执行槽。忙时新请求按 FIFO 排队，排队中的输入可通过 `POST /runs/{run_id}/update-queued` 修改。若主运行正在等待委派结果，用户发新消息会将等待中的委派转为后台执行。

Worker 通过数据库租约认领和续租。`Agent.iter()` 每步生成的消息与控制状态写入 `yp_run_step_snapshot`，随运行、中断和会话检查点在同一数据库事务提交。异常退出后由 Worker 根据租约与快照恢复或回收。

[执行循环](../app/services/harness/loop.py) 使用 `ClampOversizedMessages` 和 `TieredCompaction` 控制历史长度。`DetectLoops` 首次发现重复行为时提示纠偏，再次触发时以 `DOOM_LOOP` 终止。`record_run_usage` 记录模型、工具调用次数和上报的 Token 用量。

## 人工干预

- **提问与审批**　`AskUser` 和需要确认的工具调用保存为 `RunInterrupt`，挂起后释放执行槽。通过 `POST /runs/{run_id}/interrupts/{interrupt_id}/resolve` 提交决议。服务端核对所有者、运行、检查点、调用与工具。同批调用中出现拒绝或停止时，其余待审调用返回 `ToolDenied`。
- **撤销授权**　通过 `/sessions/{session_id}/approval-grants` 相关接口查询和撤销会话授权。空间审批另有[权限限制](spaces.md)。
- **中途引导**　运行期间向 `POST /runs/{run_id}/steer` 追加引导，执行内核在下一步模型调用前消费并确认。
- **取消与续聊**　`POST /runs/{run_id}/cancel` 发出取消请求。Worker 中断执行，补齐悬空工具调用的结果并保存已公开正文。后续轮次可从闭合的检查点继续，避免自动重放已发出的外部写操作。

## 委派、公开任务与转交

| 目标 | 入口 | 执行方式 |
| --- | --- | --- |
| 主控汇总多项工作 | [DelegationToolSource](../app/services/sessions/delegation.py) | `delegate_to_agent` 可委派专职或临时子代理。默认等待，`background=true` 返回后台句柄。通过 `await_subagents`、`send_message_to_subagent`、`cancel_subagent` 管理。 |
| 在项目或空间看板跟进话题 | [WorkspaceTaskToolSource](../app/services/sessions/workspace_tasks.py) | `list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task`、`cancel_workspace_task` 按作用域校验权限。 |
| 专职直接回答或转交 | `handoff_to_agent` | 个人通用会话点名单个专职时由其直接回答，点名多个时主控汇总。直达专职最多转交一次，记录 `handoff_from_run_id` 和 `handoff_reason`，目标使用自己的权限与凭据。 |

子代理的 `readonly` 工作区允许 Python 分析。后台委派和空间内委派禁止 `shared` 工作区。超过 16,000 字符的子代理回复保存为正式交付物，摘要包含 `full_output_artifact_id` 和 `full_output_filename`。

通过 `GET /runs/{run_id}/children` 查看子运行，或通过 `GET /sessions/{session_id}/subagents` 查看子代理线程。向 `POST /sessions/{session_id}/subagents/{thread_id}/runs` 提交追问。

## 模型切换、分叉与评测

- 会话无活跃运行时，通过 `POST /sessions/{session_id}/update` 切换模型。跨供应商复用历史时，[上下文处理](../app/services/harness/context.py) 清理供应商私有思考块和元数据。
- 先从 `GET /runs/{run_id}/steps` 选择 `forkable` 步骤，再携带 `Idempotency-Key` 调用 `POST /runs/{run_id}/steps/{step_id}/fork`。新会话从闭合快照开始，后续消息、产物和沙箱工作区独立。
- 运行所有者可通过 `POST /runs/{run_id}/to-evaluation-sample` 提取评测样本。样本包含未脱敏的原始输入和回答，分享前需检查敏感内容。
