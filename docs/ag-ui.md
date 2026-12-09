# AG-UI 1.0 与 Agent 处理过程

[文档总览](README.md) · [项目首页](../README.md) · [运行时契约](m3-runtime-contract.md)

HTTP/SSE 入口、请求与响应 Schema 以 [app/api/v1/ag_ui.py](../app/api/v1/ag_ui.py)、[app/api/v1/orchestration.py](../app/api/v1/orchestration.py) 与 [app/schemas/](../app/schemas/)（在线 OpenAPI `/docs`）为唯一真相源；服务端协议投影与前端消费实现位于 [app/services/runs/streaming/ag_ui.py](../app/services/runs/streaming/ag_ui.py)、[app/services/runs/streaming/sse.py](../app/services/runs/streaming/sse.py) 与 [web/src/lib/ag-ui.ts](../web/src/lib/ag-ui.ts)。

## 执行与事件来源

- 持久化业务事件 `AgentRunEvent`（`(run_id, sequence)` 唯一）与 Redis Streams 实时分片（[app/services/runs/events.py](../app/services/runs/events.py)、[app/services/runs/streaming/bus.py](../app/services/runs/streaming/bus.py)）共同构成投影源；源事件序号与 AG-UI 协议线序号分别计数，绝不混用。
- 业务 `run_id` 标识一次用户提交及其终态，AG-UI 协议 `runId` 标识一次执行尝试（审批恢复生成新协议 `runId` 并延续同一业务 Run）；标准 POST 提交、观察流与断线快照共用同一套投影器与前端 reducer。

## 接口兼容边界

- 对话提交与审批恢复统一经 `POST /api/v1/agents/{agent_id}/ag-ui`；公开历史通过 `GET /api/v1/agents/{agent_id}/ag-ui/threads/{session_id}` 读取（`messages` 与 `messageDetails`），断线恢复通过冻结上界的 `/ag-ui/snapshot` 分页追平后再续接观察 SSE。
- 携带 `forwardedProps.expected_session_version` 时可仅提交新用户消息；省略或传 `null` 时须提交完整公开历史与新用户消息。审批中断后必须携带原 `interruptId` 与明确 `decision` 经 `resume` 恢复。
- Run 查询、取消与中断读取接口仍由 [app/api/v1/runs.py](../app/api/v1/runs.py) 提供；不公开私有检查点正文、未脱敏工具参数或模型隐藏推理。

## 页面与公开边界

- 协议线事件仅暴露公开文本、脱敏工具展示投影与受控活动状态（如 `y-point.tasks`、`y-point.call`、`y-point.artifact.available`），展示投影不能作为重放外部工具副作用的依据。
- 最终助手消息、交付物发布与终态事件同事务落盘后才发射成功终态；失败、取消或超时轮次仅在 `messageDetails` 中暴露最后模型片段作为未完成正文，不伪造助手消息。

## 工作区指定 Agent 对话

多 Agent 编排主对话路由位于 [app/api/v1/orchestration.py](../app/api/v1/orchestration.py)，核心生命周期、中断处置、20 轮分页投影与多路复用 SSE 下沉在 [app/services/orchestration/](../app/services/orchestration/)。指定 Agent（`manual`）模式直接复用该成员在主对话内的持久检查点通道（`OrchestrationAgentLane`）执行，共享同一套租约、审批与产物发布协议。

## 自动匹配与多方协作

`auto` 与 `collaborate` 模式创建主控编排运行（`OrchestrationTurn.lead_run_id`），按需通过 `delegate_to_agent` 批量派生专职成员或临时子代理 `AgentRun` 并挂起于 `InterruptKind.DELEGATION`；全部子运行终态后由钩子自动唤醒主控汇总交付（详见 [Agent Harness 规范](agent-harness-spec-261209.md)）。历史交接与 `read_delivery` 每次执行均复核当前用户对来源成员与产物的授权。
