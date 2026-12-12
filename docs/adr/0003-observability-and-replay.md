# 0003: Agent Observability, Trajectory Replay, and Privacy-First Aggregation

Y-Point implements first-class **Observability** as a 5-file encapsulated service domain (`app/services/observability/`: `spec.py`, `recorder.py`, `otel.py`, `replay.py`, `metrics.py`) backed by `yp_agent_run_span` (`app/models/observability.py`), pluggable fail-open `RunTraceObserver` hooks (`app/services/runs/hooks.py`), optional OTLP/HTTP export following OpenTelemetry GenAI (`gen_ai.*`) and OpenInference semantics, and a thin API v2 router (`app/api/v2/observability.py`).

## Privacy Redline

- **Strictly owner-only trajectories**: Listing traces (`GET /api/v2/observability/traces`), loading end-to-end trajectories (`GET /api/v2/observability/runs/{run_id}/trajectory`), exporting sanitized NDJSON (`GET /api/v2/observability/runs/{run_id}/trajectory/export`), step-level checkpoint forking (`POST /api/v2/observability/runs/{run_id}/steps/{span_id}/fork`), and extracting evaluation samples (`POST /api/v2/observability/runs/{run_id}/to-evaluation-sample`) are strictly owner-scoped via `get_authorized_run`. Even Administrators receive `404` when attempting to access another user's run.
- **Anonymized admin global overview**: `GET /api/v2/observability/overview?scope=global` requires the `admin` role (`403` for non-admins), ignores private `agent_id` filters, anonymizes non-builtin tool names (`mcp_tool` / `skill_tool` / `custom_script`), and returns only cross-user aggregate metrics (`daily_series`, `by_model`, `top_failing_tools`, `failure_breakdown`, totals, rates, and latency percentiles). It never exposes `owner_id`, `username`, `run_id`, `session_id`, private `agent_name`, private tool names, prompts, or message content.
- **Unified recursive secret redaction**: `app/core/redaction.py` (stdlib-only SSOT) recursively redacts sensitive keys (including camelCase/kebab-case variants while whitelisting token metrics such as `tokens_before`/`tokens_after`) and secret string/JSON patterns before persisting span attributes, exporting lossless streaming NDJSON, extracting evaluation samples, or exporting OTLP spans (which never carry prompt/message content).

## Considered Options

- **Allowing admins to inspect any user's trajectory**: Convenient for centralized debugging, but violates Y-Point's strict per-user conversation privacy boundary.
- **Direct dependency from `runs`/`harness`/`tools` onto `observability`**: Simpler wiring, but breaks one-way domain isolation and risks turning observability failures into run failures. Instead, core runtime domains use `RunTraceScope`, `trace_span`, deterministic `run_root_span_id`/`run_span_record_id`/`interrupt_span_id`, and `PostCommitSignals` in `app/services/runs/hooks.py` & `lifecycle.py`, while `DbRunTraceObserver`/`OtelRunTraceObserver` run fail-open.
- **Requiring an external tracing backend (Langfuse/Jaeger) for replay**: Adds operational overhead for intranet deployments. Persisting spans in `yp_agent_run_span` alongside AG-UI events and LangGraph checkpoints enables zero-dependency timeline replay and step-level checkpoint forking out of the box, with OTLP/HTTP as an optional add-on.

## Consequences

- Every main run and delegated subagent run automatically shares a W3C `trace_id`, enabling unified waterfall timelines and AG-UI frame replay.
- Any forkable model/step span with a persisted `checkpoint_id` can be forked idempotently into a new independent `AgentSession` via `fork_run_step_to_session`.
- Users can export redacted NDJSON trajectories for offline analysis or extract `(question, reference_answer, expected_contains)` samples directly into Agent Studio's Prompt Evaluation workflow.
