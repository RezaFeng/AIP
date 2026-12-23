# 0001: Database-Backed Automation Scheduler on Existing WorkerRuntime

We store **Automation** schedules (`trigger_type`, `trigger_config`, `next_run_at`) in the primary relational database, compute standard 5-field Cron fire times with `croniter`, and dispatch due slots from the existing cluster-leader `MaintenanceScheduler` in `app/worker.py` into standard `AgentRun` records using deterministic `(automation_id, slot_key)` uniqueness.

## Considered Options

- **APScheduler 3/4**: Duplicates job storage and distributed locking alongside `loom_distributed_lease` and `WorkerRuntime`, introduces multi-worker lock coordination quirks (3.x) or evolving APIs (4.x), and still requires custom bridging into `AgentRun`.
- **Temporal / Celery Beat**: Requires deploying and operating an additional server cluster or broker container in `docker/docker-compose.yml`, creating split-brain run state alongside Loom's existing durable `AgentRun` queue and single-DB `RunStepSnapshot` (`loom_run_step_snapshot`) checkpoints.

## Consequences

- Zero new infrastructure containers; works identically across PostgreSQL (production) and SQLite (local/test) deployments.
- All scheduled, manual, and inbound webhook triggers share one `AutomationDispatch` audit model and one `AgentRun` execution pipeline (leases, sandboxes, MCP, artifacts, and AG-UI 1.0 streaming).
- Trigger types are registered via a pluggable `TriggerHandler` registry (`once`, `cron`, `interval`, `webhook`), allowing future trigger types (`rrule`, internal events) without changing scheduler or dispatch internals.
