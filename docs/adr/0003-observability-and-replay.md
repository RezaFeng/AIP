# 0003: 原生 OTLP 追踪与单库检查点回退

**状态**：已采纳。当前实现见 [app/core/telemetry.py](../../app/core/telemetry.py)、[app/services/runtime/steps.py](../../app/services/runtime/steps.py) 与 [app/api/v2/sessions.py](../../app/api/v2/sessions.py)。

## 决定

Loom 不再在业务数据库里维护自定义 Span 追踪表，而是直接复用两个标准机制：

1. **原生 Pydantic AI OTLP/HTTP 追踪**：配置 `OTEL_EXPORTER_OTLP_ENDPOINT` 后，自动调用 `Agent.instrument_all` 导出追踪，并在主运行与子代理之间透传 W3C `TraceContext`。不配置地址时零开销关闭，配上 `--profile observability` 即可在本地 Arize Phoenix（`:6006`）查看完整调用树。
2. **单库检查点与会话原地回退**：每步新增的不可变消息增量写入 `loom_thread_message_chunk`，快照 `loom_run_step_snapshot` 仅存分块引用与 `StepCursor`（`version=1`）。个人会话通过 `POST /api/v2/sessions/{session_id}/rewind` 原地回退至目标轮次之前。

## 隐私与故障边界

- 查看运行、处理中断和会话回退都校验所有者或空间成员权限；无权限统一返回 `404`。
- 追踪导出采用后台批量异步发送，导出器故障不会阻塞或中断 Agent 任务。

## 阶段 Span 清单

`harness_span` 与 `record_span`（Tracer 名称 `loom.harness`）补齐关键阶段耗时，未配置 OTLP 时为 no-op：

| Span 名称 | 来源 | 含义 |
| --- | --- | --- |
| `invoke_agent` / `chat <model>` / `execute_tool <name>` | 原生 Pydantic AI | 整次运行、模型请求（含首包耗时与 Token）与工具调用 |
| `loom.run.execute` | `runtime/execution.py` | `execute_text_run` 根 Span（含运行状态与恢复等待耗时） |
| `loom.run.prepare` / `.claim` / `.toolset` / `.model` | `runtime/execution.py` | 认领、工具集与沙箱准备、模型解析 |
| `loom.run.restore_context` | `runtime/execution.py` | 从检查点恢复上下文 |
| `loom.step.model` / `loom.step.tools` / `loom.steering.sync` | `harness/driver.py` | 模型步、工具批与引导消息同步 |
| `loom.step.snapshot` / `.commit` / `.compact` / `.settle` | `runtime/steps.py` | 快照落盘、步骤提交、压缩与结算 |
| `loom.tool.admission` | `runtime/steps.py` | 工具准入与审批/拒绝判定 |
| `loom.tool.slot_wait` / `.dispatch` / `.run` / `.settle` | `tools/invocation.py` | 并发等待、账本抢占、执行与结算 |
| `loom.model.attempt` | `providers/gateway.py`、`resilience.py` | 单次模型请求与首包前重试退避 |
| `loom.delegation.dispatch` / `.wait` / `.resume_parent` | `sessions/delegation.py` | 委派派发、挂起等待与唤醒父运行 |
| `loom.stream.bridge` | `runtime/streaming/ag_ui.py` | 桥接关闭时的聚合统计（帧数、落库批次与队列等待） |
| `loom.run.finalize` / `.publish` / `.commit` | `runtime/finalization.py` | 交付物发布、终态提交与异常收口 |
