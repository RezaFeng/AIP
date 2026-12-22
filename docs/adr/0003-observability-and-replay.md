# 0003: Native Pydantic AI OTLP Telemetry and Thin Run Replay (Supersedes Legacy Custom Span Domain)

**Status**: Superseded by native Pydantic AI OpenTelemetry (`app/core/telemetry.py`) + thin `runs` replay endpoints (`app/services/runtime/queries.py`).

## Context & Architectural Evolution

An earlier iteration of Y-Point built a custom database-backed observability domain (`yp_agent_run_span`), custom span hooks, and separate `/api/v2/observability/*` endpoints. During the Pydantic AI 2.81.0 + `pydantic-ai-harness` 0.81.0 purification, that redundant custom span layer was removed in favor of two thin, standard primitives:

1. **Native Pydantic AI OTLP/HTTP Telemetry (`app/core/telemetry.py`)**:
   - Configured via standard `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`, and `OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS` (zero overhead when endpoint is unset).
   - Calls `Agent.instrument_all(InstrumentationSettings(..., version=5, use_aggregated_usage_attribute_names=True))` and propagates W3C `TraceContext` across workers via `run_trace_context(trace_id, parent_run_id)` so main runs and delegated subagents share one unified trace tree.
   - Pairs out of the box with offline **Arize Phoenix** (`docker compose --env-file .env -f docker/docker-compose.yml --profile observability up -d`, listening on `:6006`) or any standard OTLP collector without maintaining bespoke span tables or dashboards.
2. **Thin Owner-Only Step Fork & Evaluation Extraction (`app/services/runtime/queries.py` & `app/api/v2/runs.py`)**:
   - `GET /api/v2/runs/{run_id}/steps`: lists persisted single-DB `RunStepSnapshot` checkpoints and `forkable` state for the run owner.
   - `POST /api/v2/runs/{run_id}/steps/{step_id}/fork`: idempotently forks any closed step snapshot into a new independent `AgentSession` via `fork_run_step_from_snapshot` (`app/services/sessions/service.py`).
   - `POST /api/v2/runs/{run_id}/to-evaluation-sample`: extracts unredacted `(question, reference_answer, expected_contains)` samples directly from `AgentRunMessage` for the run owner.

## Privacy & Isolation Guarantees Retained

- Step listing, step-level checkpoint forking, and evaluation sample extraction remain strictly owner-only via `get_authorized_run`; non-owners (including administrators) receive `404`.
- Tracing export is opt-in and runs fail-open (`BatchSpanProcessor`) so telemetry outages never block or fail Agent runs.

## Harness 阶段 span

在保留原生 Pydantic AI span（不新增数据库 span 表、不引入 metrics exporter、不新增依赖）的基础上，[app/core/telemetry.py](../../app/core/telemetry.py) 提供轻量 `harness_span` / `record_span` 辅助函数（未配置 OTLP 时为 no-op），补齐运行内核各阶段耗时。`run_trace_context` 收口至 `execute_text_run` 单一入口，覆盖准备、执行与终态提交全链路。

| Span 名称 | 来源 | 所在模块与语义 |
| --- | --- | --- |
| `invoke_agent` / `chat <model>` / `execute_tool <name>` | 原生 Pydantic AI | 运行、模型请求（含流式 TTFT 属性 `gen_ai.response.time_to_first_chunk` 与 token 用量）、工具执行 |
| `yp.run.execute` | `y-point.harness` | `runtime/execution.py`：`execute_text_run` 根 span（含 `yp.run.state` 及恢复时的 `yp.resume.wait_ms`） |
| `yp.run.prepare` / `.claim` / `.toolset` / `.model` | `y-point.harness` | `runtime/execution.py`：认领、工具集/沙箱准备、模型解析耗时（通过 `record_span` 回填） |
| `yp.run.restore_context` | `y-point.harness` | `runtime/execution.py`：`reconcile_checkpoint` 上下文恢复 |
| `yp.step.model` / `yp.step.tools` / `yp.steering.sync` | `y-point.harness` | `harness/driver.py`：模型步、工具批、引导消息同步 |
| `yp.step.snapshot` / `yp.step.commit` / `yp.step.compact` / `yp.step.settle` | `y-point.harness` | `runtime/steps.py`：快照持久化、步骤提交、上下文压缩、决策结算 |
| `yp.tool.admission` | `y-point.harness` | `runtime/steps.py`：工具准入与审批/拒绝判定（审批中断不记为 ERROR） |
| `yp.tool.slot_wait` / `yp.tool.dispatch` / `yp.tool.run` / `yp.tool.settle` | `y-point.harness` | `tools/invocation.py`：并发槽位等待、动作抢占、handler 执行、结果结算 |
| `yp.model.attempt` | `y-point.harness` | `providers/gateway.py`（建流/非流单次尝试）与 `providers/resilience.py`（首包前重试与退避） |
| `yp.delegation.dispatch` / `yp.delegation.wait` / `yp.delegation.resume_parent` | `y-point.harness` | `sessions/delegation.py`：委派派发、等待/挂起、父运行恢复判定 |
| `yp.stream.bridge` | `y-point.harness` | `runtime/streaming/ag_ui.py`：桥接关闭时记录单次聚合属性（`events_total`、`live_frames`、`pg_batches`、`pg_persist_ms_*`、`queue_wait_ms_*`），不为每个 token/事件单独开 span |
| `yp.run.finalize` / `.publish` / `.commit` | `y-point.harness` | `runtime/finalization.py`：交付物发布、终态提交与异常收口 |
