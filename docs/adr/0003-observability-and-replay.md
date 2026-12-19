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
