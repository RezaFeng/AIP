# Run、会话与实时恢复

[文档总览](README.md) · [项目首页](../README.md) · [运行时契约](m3-runtime-contract.md)

会话与 Run 接口及 Schema 以 [app/api/v1/agent_sessions.py](../app/api/v1/agent_sessions.py)、[app/api/v1/runs.py](../app/api/v1/runs.py)、[app/schemas/agent_session.py](../app/schemas/agent_session.py) 与 [app/schemas/run.py](../app/schemas/run.py) 为唯一真相源；领域实现位于 [app/services/sessions/](../app/services/sessions/)、[app/services/runs/](../app/services/runs/) 与 [app/services/harness/](../app/services/harness/)。

## Run 与 Checkpoint 边界

- 同一线程同时仅允许一个非终态 Run（由 `active_thread_id` 唯一约束保证，并发冲突返回 409）。状态跃迁、租约续期、幂等提交与终态不变量见 [运行时契约](m3-runtime-contract.md)。
- 业务数据库与 LangGraph Checkpointer 独立持久化；`AgentSession.committed_checkpoint_id` 记录已闭合的检查点指针，中断/失败后的悬空工具调用自愈流程见 [Agent Harness 规范](agent-harness-spec-261209.md)。

### 会话内模型切换

新会话继承 Agent 默认模型，之后独立维护当前模型（实现见 [app/services/sessions/service.py](../app/services/sessions/service.py) 与 [app/services/providers/model_availability.py](../app/services/providers/model_availability.py)）。同一会话切换模型或供应商时继续复用单一 `thread_id` 检查点磁带，请求模型前由 `sanitize_messages_for_model`（[app/services/harness/context.py](../app/services/harness/context.py)）剥离供应商私有推理块与元数据；存在活动 Run 时禁止切换模型。

### 从历史回复创建会话分支

允许从任意带终态检查点的已完成回复创建独立新会话分支（实现见 [app/services/sessions/service.py](../app/services/sessions/service.py) 与 [app/services/harness/graph.py](../app/services/harness/graph.py)）。建分支时经 `fork_checkpoint_state` 完整克隆消息、摘要、技能激活态与延迟工具选择至新线程，并隔离后续消息、产物与沙箱工作区；非所有者或未授权 Agent 无法分支。

### 对话产物内容预览

用户上传附件与助手生成产物统一经 [app/api/v1/artifacts.py](../app/api/v1/artifacts.py) 授权预览与下载（响应 `Cache-Control: no-store`），HTML 源码按安全隔离或纯文本展示，不直接注入宿主页面执行。会话内跨轮次读取旧产物由 `read_session_file` 统一校验作用域并记录来源血缘。

### 主动取消后的继续对话

运行中取消先进入 `cancel_requested`，由 worker 停止模型/工具任务并保护已公开流式分片落库后确认 `cancelled`。后续新提问在通过归属与副作用审计后，通过 `reconcile_checkpoint` 与 `build_tape_healing_updates` 对原磁带悬空调用补齐错误 `ToolMessage` 与状态闭合消息，保留已公开正文上下文而不重放已发出的外部写操作。

## 执行历史与 Execution Trace

会话历史与管理员平台执行视图的聚合查询位于 [app/services/runs/queries.py](../app/services/runs/queries.py)，前端展示位于 [web/src/features/runs/](../web/src/features/runs/)。Execution Trace 关联状态、公开事件时间线、工具调用（按 `task_id` 归组）、审批记录、产物及脱敏的逐次模型尝试；平台统计窗口与跨用户追踪仅对管理员开放。

## 运行诊断与队列监控

- 会话状态行与运行诊断聚合排队、等待模型、工具执行、待审批与租约状态；管理员可通过「观测 → 运行监控」查看队列深度、Worker 心跳与近 15 分钟失败率（心跳与监护实现见 [app/services/worker/monitor.py](../app/services/worker/monitor.py)）。
- 指标口径仅累计供应商已报告的 Token 与本轮价格快照估算成本，缺失字段保持 `null` 不伪造 0。
