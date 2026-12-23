# 0003: Native Pydantic AI OTLP Telemetry and Single-DB Checkpoint Rewind

**Status**: Active — native Pydantic AI OpenTelemetry (`app/core/telemetry.py`) paired with single-DB `RunStepSnapshot` + `loom_thread_message_chunk` checkpointing and session rewind (`app/api/v2/sessions.py`).

## Context & Design

Loom relies on two standard, low-overhead primitives instead of maintaining a bespoke database-backed span domain:

1. **Native Pydantic AI OTLP/HTTP Telemetry (`app/core/telemetry.py`)**:
   - Configured via standard `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`, and `OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS` (zero overhead when endpoint is unset).
   - Calls `Agent.instrument_all(InstrumentationSettings(..., version=5, use_aggregated_usage_attribute_names=True))` and propagates W3C `TraceContext` across workers via `run_trace_context(trace_id, parent_run_id)` so main runs and delegated subagents share one unified trace tree.
   - Pairs out of the box with offline **Arize Phoenix** (`docker compose --env-file .env -f docker/docker-compose.yml --profile observability up -d`, listening on `:6006`) or any standard OTLP collector without maintaining bespoke span tables or dashboards.
2. **Single-DB Checkpoint Recovery & Session Rewind (`app/services/runtime/steps.py` & `app/api/v2/sessions.py`)**:
   - Incremental immutable messages are persisted in `loom_thread_message_chunk` and referenced from `RunStepSnapshot.message_refs_json` alongside `StepCursor` (`version=1`).
   - Personal sessions support in-place rewind via `POST /api/v2/sessions/{session_id}/rewind`, rolling back messages and context to the closed checkpoint prior to a target turn without cross-database synchronization.

## Privacy & Isolation Guarantees

- Run inspection, interrupt resolution, and session rewind enforce owner/space authorization (`get_authorized_run`); unauthorized callers receive `404`.
- Tracing export is opt-in and runs fail-open (`BatchSpanProcessor`) so telemetry outages never block or fail Agent runs.

## Harness 阶段 span

在保留原生 Pydantic AI span（不新增数据库 span 表、不引入 metrics exporter、不新增依赖）的基础上，[app/core/telemetry.py](../../app/core/telemetry.py) 提供轻量 `harness_span` / `record_span` 辅助函数（未配置 OTLP 时为 no-op），补齐运行内核各阶段耗时。`run_trace_context` 收口至 `execute_text_run` 单一入口，覆盖准备、执行与终态提交全链路。

| Span 名称 | 来源 | 所在模块与语义 |
| --- | --- | --- |
| `invoke_agent` / `chat <model>` / `execute_tool <name>` | 原生 Pydantic AI | 运行、模型请求（含流式 TTFT 属性 `gen_ai.response.time_to_first_chunk` 与 token 用量）、工具执行 |
| `loom.run.execute` | `loom.harness` | `runtime/execution.py`：`execute_text_run` 根 span（含 `loom.run.state` 及恢复时的 `loom.resume.wait_ms`） |
| `loom.run.prepare` / `.claim` / `.toolset` / `.model` | `loom.harness` | `runtime/execution.py`：认领、工具集/沙箱准备、模型解析耗时（通过 `record_span` 回填） |
| `loom.run.restore_context` | `loom.harness` | `runtime/execution.py`：`reconcile_checkpoint` 上下文恢复 |
| `loom.step.model` / `loom.step.tools` / `loom.steering.sync` | `loom.harness` | `harness/driver.py`：模型步、工具批、引导消息同步 |
| `loom.step.snapshot` / `loom.step.commit` / `loom.step.compact` / `loom.step.settle` | `loom.harness` | `runtime/steps.py`：快照持久化、步骤提交、上下文压缩、决策结算 |
| `loom.tool.admission` | `loom.harness` | `runtime/steps.py`：工具准入与审批/拒绝判定（审批中断不记为 ERROR） |
| `loom.tool.slot_wait` / `loom.tool.dispatch` / `loom.tool.run` / `loom.tool.settle` | `loom.harness` | `tools/invocation.py`：并发槽位等待、动作抢占、handler 执行、结果结算 |
| `loom.model.attempt` | `loom.harness` | `providers/gateway.py`（建流/非流单次尝试）与 `providers/resilience.py`（首包前重试与退避） |
| `loom.delegation.dispatch` / `loom.delegation.wait` / `loom.delegation.resume_parent` | `loom.harness` | `sessions/delegation.py`：委派派发、等待/挂起、父运行恢复判定 |
| `loom.stream.bridge` | `loom.harness` | `runtime/streaming/ag_ui.py`：桥接关闭时记录单次聚合属性（`events_total`、`live_frames`、`pg_batches`、`pg_persist_ms_*`、`queue_wait_ms_*`），不为每个 token/事件单独开 span |
| `loom.run.finalize` / `.publish` / `.commit` | `loom.harness` | `runtime/finalization.py`：交付物发布、终态提交与异常收口 |
