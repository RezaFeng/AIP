from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
from typing import Any

from app.core.enums.tool import ToolSchemaMode

BASE_DIR = Path(__file__).resolve().parents[2]
MIN_CONTEXT_INPUT_TOKENS, CONTEXT_OVERHEAD_TOKENS, MAX_UPLOAD_FILES = 512, 512, 20
DEFAULT_MAX_PENDING_UNKNOWN_MODEL_OPS, MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND = 256, 100_000
MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND, SKILL_PACKAGE_CACHE_SUBDIR = 100_000, "packages"
_SAFE_WORKER_INSTANCE_RE = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True, slots=True)
class ArtifactStorageSettings:
    retention_days: int = 30
    owner_max_bytes: int = 10 * 1024**3
    owner_max_files: int = 5000  # noqa: E702
    s3_bucket: str = "y-point"
    s3_prefix: str = "y-point/artifacts/"  # noqa: E702
    s3_endpoint_url: str = "http://127.0.0.1:9000"
    s3_public_endpoint_url: str = ""
    s3_region: str = "us-east-1"  # noqa: E702
    s3_access_key_id: str = "rustfsadmin"
    s3_secret_access_key: str = "rustfsadmin"  # noqa: E702
    upload_max_bytes: int = 100 * 1024**2
    image_upload_max_bytes: int = 20 * 1024**2  # noqa: E702
    generated_max_bytes: int = 100 * 1024**2
    attachment_context_max_bytes: int = 20 * 1024**2  # noqa: E702
    upload_presign_ttl_seconds: int = 900
    mcp_result_max_per_run: int = 20
    is_dev: bool = True  # noqa: E702


@dataclass(frozen=True, slots=True)
class CodeSandboxSettings:
    enabled: bool = True
    backend: str = "auto"
    service_url: str = ""
    service_api_key: str = ""  # noqa: E702
    image: str = "y-point-code-sandbox:1"
    timeout_seconds: int = 300  # noqa: E702
    memory_mib: int = 2048
    cpus: float = 2.0
    heavy_memory_mib: int = 4096
    heavy_cpus: float = 4.0  # noqa: E702
    heavy_input_threshold_bytes: int = 5 * 1024**2
    max_active_containers: int = 8
    max_concurrent_creates: int = 2  # noqa: E702
    admission_wait_seconds: float = 30.0
    provisioning_stale_seconds: int = 120
    max_input_bytes: int = 50 * 1024**2  # noqa: E702
    idle_ttl_seconds: int = 1200
    warm_pool_max_idle: int = 1
    enable_network_deny_policy: bool = False  # noqa: E702
    storage_dir: str = ".run-private/tool-sandbox"
    skill_cache_volume: str = ""  # noqa: E702
    workspace_max_bytes: int = 1024**3
    workspace_max_files: int = 5000  # noqa: E702
    resource_grace_seconds: int = 300
    resource_reconcile_seconds: int = 60  # noqa: E702
    platform_max_cpus = property(lambda self: max(float(self.cpus), float(self.heavy_cpus)))
    platform_max_memory_mib = property(lambda self: max(int(self.memory_mib), int(self.heavy_memory_mib)))


@dataclass(frozen=True, slots=True)
class McpSettings:
    tool_schema_mode: ToolSchemaMode = ToolSchemaMode.STATIC
    connect_timeout_seconds: int = 10
    discovery_timeout_seconds: int = 15
    call_timeout_seconds: int = 120  # noqa: E702
    discovery_max_tools: int = 128
    discovery_max_bytes: int = 256 * 1024
    force_approval: bool = False  # noqa: E702
    result_max_bytes: int = 8 * 1024**2
    result_preview_bytes: int = 32768  # noqa: E702
    session_idle_seconds: int = 300
    session_max_seconds: int = 3600  # noqa: E702
    session_max_per_run: int = 8
    session_max_per_worker: int = 64  # noqa: E702
    session_allow_all: bool = True
    secret_key: str = "change-me"  # noqa: E702


@dataclass(frozen=True, slots=True)
class RunRuntimeSettings:
    recursion_limit: int = 9999
    request_limit: int | None = None  # noqa: E702
    stream_flush_interval_ms: int = 150
    stream_flush_max_chars: int = 2048
    secret_key: str = "change-me"  # noqa: E702
    agent_default_model_timeout_seconds: int | None = None
    agent_max_model_timeout_seconds: int = 3600  # noqa: E702
    agent_default_tool_timeout_seconds: int = 120
    agent_max_tool_timeout_seconds: int = 3600  # noqa: E702
    agent_default_max_output_tokens: int | None = None
    model_retry_max_attempts: int = 1
    model_retry_delay_seconds: float = 1.0  # noqa: E702
    tool_call_global_limit: int = 32
    tool_call_user_limit: int = 8
    tool_call_run_limit: int = 4  # noqa: E702
    tool_call_wait_timeout_seconds: float = 30.0
    session_allow_all: bool = True
    force_tool_approval: bool = False  # noqa: E702
    max_parallel_subagents: int = 4
    max_subagents_per_wave: int = 4
    max_map_items_per_call: int = 24  # noqa: E702
    max_subagents_per_turn: int = 24
    max_subagents_per_session_window: int = 48
    max_delegation_depth: int = 2  # noqa: E702
    unknown_model_context_window: int = 32768
    root_max_total_actions: int | None = None  # noqa: E702
    root_max_model_calls: int | None = None
    root_max_total_tokens: int | None = None  # noqa: E702
    max_pending_unknown_model_ops: int = DEFAULT_MAX_PENDING_UNKNOWN_MODEL_OPS  # noqa: E702
    stagnation_window_steps: int = 4
    stagnation_strike2_window_steps: int = 3  # noqa: E702
    stagnation_error_collision_threshold: int = 3
    stagnation_min_window_tokens: int = 200  # noqa: E702
    default_root_max_total_actions = property(lambda self: self.root_max_total_actions)
    tool_call_concurrency = property(lambda self: min(self.tool_call_run_limit, self.tool_call_user_limit, self.tool_call_global_limit))

    def __post_init__(self) -> None:
        v = self.root_max_total_actions
        if v is not None and (isinstance(v, bool) or not isinstance(v, int) or not (1 <= v <= MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND)):
            raise ValueError(f"root_max_total_actions 必须为 None 或位于 [1, {MAX_ROOT_TOTAL_ACTIONS_UPPER_BOUND}] 范围内的正整数")
        ops = self.max_pending_unknown_model_ops
        if isinstance(ops, bool) or not isinstance(ops, int) or not (1 <= ops <= MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND):
            raise ValueError(f"max_pending_unknown_model_ops 必须位于 [1, {MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND}] 范围内")


@dataclass(frozen=True, slots=True)
class WorkerSettings:
    run_concurrency: int = 10
    drain_seconds: int = 75
    heartbeat_seconds: float = 5.0
    stale_seconds: int = 45  # noqa: E702
    max_loop_lag_seconds: float = 180.0
    control_pool_timeout_seconds: float = 5.0  # noqa: E702
    cancel_grace_seconds: int = 30
    cancel_poll_seconds: float = 10.0
    max_recovery_attempts: int = 3  # noqa: E702
    fallback_lease_seconds: int = 300
    job_lease_seconds: int = 120
    maintenance_lease_seconds: int = 45  # noqa: E702
    snapshot_retention_days: int = 7
    runtime_dir: str = ""
    instance_id: str = ""  # noqa: E702


@dataclass(frozen=True, slots=True)
class AutomationSettings:
    max_per_user: int = 20
    min_interval_seconds: int = 300
    dispatch_poll_seconds: float = 5.0  # noqa: E702
    misfire_grace_seconds: int = 300
    once_misfire_grace_seconds: int = 86400
    max_consecutive_failures: int = 5  # noqa: E702
    webhook_max_body_bytes: int = 256 * 1024
    webhook_max_per_minute: int = 10
    webhook_replay_window_seconds: int = 300  # noqa: E702
    max_concurrent_runs: int = 3
    dispatch_retention_days: int = 90  # noqa: E702


@dataclass(frozen=True, slots=True)
class TelemetrySettings:
    otlp_endpoint: str = ""
    otlp_headers: str = ""
    content_run_ids: str = ""
    service_name: str = "y-point"
    timeout_seconds: int = 10  # noqa: E702


@dataclass(frozen=True, slots=True)
class MemorySettings:
    enabled: bool = True
    recall_budget_ratio: float = 0.05
    default_context_window: int = 32768  # noqa: E702
    search_depth: int = 8
    index_generation: str = "g1"
    query_timeout_seconds: float = 0.3  # noqa: E702
    rerank_enabled: bool = False
    rerank_timeout_seconds: float = 0.3
    automation_recall_enabled: bool = False  # noqa: E702
    job_lease_seconds: int = 120
    job_max_attempts: int = 5
    extract_concurrency: int = 2
    index_concurrency: int = 2  # noqa: E702


@dataclass(frozen=True, slots=True)
class AppSettings:
    run: RunRuntimeSettings = field(default_factory=RunRuntimeSettings)
    artifact: ArtifactStorageSettings = field(default_factory=ArtifactStorageSettings)
    code_sandbox: CodeSandboxSettings = field(default_factory=CodeSandboxSettings)
    mcp: McpSettings = field(default_factory=McpSettings)
    worker: WorkerSettings = field(default_factory=WorkerSettings)
    automation: AutomationSettings = field(default_factory=AutomationSettings)
    telemetry: TelemetrySettings = field(default_factory=TelemetrySettings)
    memory: MemorySettings = field(default_factory=MemorySettings)


@dataclass(frozen=True, slots=True)
class WorkerRuntimePaths:
    instance_id: str
    instance_dir: Path | None
    tmp_dir: Path | None
    health_file: Path | None
    readiness_file: Path | None  # noqa: E702


def resolve_sandbox_root(storage_dir: str | Path = ".run-private/tool-sandbox") -> Path:
    root = Path(storage_dir).expanduser()
    return root if root.is_absolute() else BASE_DIR / root


def sanitize_worker_instance_id(raw: str) -> str:
    cleaned = _SAFE_WORKER_INSTANCE_RE.sub("-", (raw or "").strip()).strip("-.")
    return cleaned[:64] if cleaned else f"worker-{os.getpid()}"


def resolve_worker_runtime_paths(
    *, worker_id: str, runtime_dir: Path | str | None = None, health_file: Path | str | None = None, instance_id: str | None = None
) -> WorkerRuntimePaths:
    inst = sanitize_worker_instance_id(instance_id or worker_id)
    rt, hf = (str(runtime_dir).strip() if runtime_dir is not None else ""), (str(health_file).strip() if health_file is not None else "")
    if rt:
        d = Path(rt) / f"instance-{inst}"
        return WorkerRuntimePaths(inst, d, d / "tmp", Path(hf) if hf else d / "health.json", d / "ready")
    if hf:
        p = Path(hf)
        return WorkerRuntimePaths(inst, None, None, p, p.parent / f".{inst}.ready")
    return WorkerRuntimePaths(inst, None, None, None, None)


def read_worker_health_marker(path: Path) -> dict[str, Any] | None:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw:
        return None
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return None
        return parsed if isinstance(parsed, dict) and isinstance(parsed.get("worker_id"), str) and parsed["worker_id"].strip() else None
    return {"worker_id": raw, "state": "ready"}
