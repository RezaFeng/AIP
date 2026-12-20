from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
from typing import Any

from app.core.enums.tool import ToolSchemaMode

BASE_DIR = Path(__file__).resolve().parents[2]
MIN_CONTEXT_INPUT_TOKENS = 512
CONTEXT_OVERHEAD_TOKENS = 512
MAX_UPLOAD_FILES = 20
DEFAULT_MAX_PENDING_UNKNOWN_MODEL_OPS = 256
MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND = 100_000


def resolve_default_max_pending_unknown_model_ops() -> int:
    """解析默认待结清 UNKNOWN 模型调用背压阈值（支持环境变量覆盖，范围 [1, 100000]）。"""
    for env_name in ("RUN_MAX_PENDING_UNKNOWN_MODEL_OPS", "YPOINT_RUN_MAX_PENDING_UNKNOWN_MODEL_OPS"):
        raw = os.getenv(env_name)
        if raw is not None and raw.strip():
            try:
                value = int(raw.strip())
            except ValueError as exc:
                raise ValueError(f"{env_name} 必须为整数") from exc
            if not (1 <= value <= MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND):
                raise ValueError(
                    f"{env_name} 必须位于 [1, {MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND}] 范围内"
                )
            return value
    return DEFAULT_MAX_PENDING_UNKNOWN_MODEL_OPS


@dataclass(frozen=True, slots=True)
class ArtifactStorageSettings:

    retention_days: int = 30
    owner_max_bytes: int = 10 * 1024 * 1024 * 1024
    owner_max_files: int = 5000
    s3_bucket: str = "y-point"
    s3_prefix: str = "y-point/artifacts/"
    s3_endpoint_url: str = "http://127.0.0.1:9000"
    s3_public_endpoint_url: str = ""
    s3_region: str = "us-east-1"
    s3_access_key_id: str = "rustfsadmin"
    s3_secret_access_key: str = "rustfsadmin"
    upload_max_bytes: int = 100 * 1024 * 1024
    image_upload_max_bytes: int = 20 * 1024 * 1024
    generated_max_bytes: int = 100 * 1024 * 1024
    attachment_context_max_bytes: int = 20 * 1024 * 1024
    upload_presign_ttl_seconds: int = 900
    mcp_result_max_per_run: int = 20
    is_dev: bool = True


@dataclass(frozen=True, slots=True)
class CodeSandboxSettings:
    enabled: bool = True
    backend: str = "auto"
    service_url: str = ""
    service_api_key: str = ""
    image: str = "y-point-code-sandbox:1"
    timeout_seconds: int = 300
    memory_mib: int = 2048
    cpus: float = 2.0
    heavy_memory_mib: int = 4096
    heavy_cpus: float = 4.0
    heavy_input_threshold_bytes: int = 5 * 1024 * 1024
    max_active_containers: int = 8
    max_concurrent_creates: int = 2
    admission_wait_seconds: float = 30.0
    provisioning_stale_seconds: int = 120
    max_input_bytes: int = 50 * 1024 * 1024
    idle_ttl_seconds: int = 1200
    warm_pool_max_idle: int = 1
    enable_network_deny_policy: bool = False
    storage_dir: str = ".run-private/tool-sandbox"
    skill_cache_volume: str = ""
    workspace_volume: str = ""
    workspace_dir: str = ""
    workspace_max_bytes: int = 1024 * 1024 * 1024
    workspace_max_files: int = 5000
    resource_grace_seconds: int = 300
    resource_reconcile_seconds: int = 60

    @property
    def platform_max_cpus(self) -> float:
        """平台沙箱实例绝对 CPU 上限（取标准档与高配档上界，避免标准档隐式覆盖高配档）。"""
        return max(float(self.cpus), float(self.heavy_cpus))

    @property
    def platform_max_memory_mib(self) -> int:
        """平台沙箱实例绝对内存上限（取标准档与高配档上界，避免标准档隐式覆盖高配档）。"""
        return max(int(self.memory_mib), int(self.heavy_memory_mib))


@dataclass(frozen=True, slots=True)
class McpSettings:

    tool_schema_mode: ToolSchemaMode = ToolSchemaMode.STATIC
    connect_timeout_seconds: int = 10
    discovery_timeout_seconds: int = 15
    call_timeout_seconds: int = 120
    discovery_max_tools: int = 128
    discovery_max_bytes: int = 256 * 1024
    force_approval: bool = False
    result_max_bytes: int = 8 * 1024 * 1024
    result_preview_bytes: int = 32768
    session_idle_seconds: int = 300
    session_max_seconds: int = 3600
    session_max_per_run: int = 8
    session_max_per_worker: int = 64
    session_allow_all: bool = True
    secret_key: str = "change-me"


@dataclass(frozen=True, slots=True)
class RunRuntimeSettings:

    recursion_limit: int = 9999
    request_limit: int | None = None
    stream_flush_interval_ms: int = 150
    stream_flush_max_chars: int = 2048
    redis_enabled: bool = False
    secret_key: str = "change-me"
    agent_default_model_timeout_seconds: int | None = None
    agent_max_model_timeout_seconds: int = 3600
    agent_default_tool_timeout_seconds: int = 120
    agent_max_tool_timeout_seconds: int = 3600
    agent_default_max_output_tokens: int | None = None
    model_retry_max_attempts: int = 1
    model_retry_delay_seconds: float = 1.0
    tool_call_global_limit: int = 32
    tool_call_user_limit: int = 8
    tool_call_run_limit: int = 4
    tool_call_wait_timeout_seconds: float = 30.0
    session_allow_all: bool = True
    force_tool_approval: bool = False
    max_parallel_subagents: int = 4
    max_subagents_per_wave: int = 4
    max_map_items_per_call: int = 24
    max_subagents_per_turn: int = 24
    max_subagents_per_session_window: int = 48
    max_delegation_depth: int = 2
    unknown_model_context_window: int = 32768
    default_root_max_total_actions: int = 200
    root_max_total_actions: int | None = None
    root_max_model_calls: int | None = None
    root_max_total_tokens: int | None = None
    max_pending_unknown_model_ops: int = field(default_factory=resolve_default_max_pending_unknown_model_ops)
    stagnation_window_steps: int = 4
    stagnation_strike2_window_steps: int = 3
    stagnation_error_collision_threshold: int = 3
    stagnation_min_window_tokens: int = 200

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_pending_unknown_model_ops, bool)
            or not isinstance(self.max_pending_unknown_model_ops, int)
            or not (1 <= self.max_pending_unknown_model_ops <= MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND)
        ):
            raise ValueError(
                f"max_pending_unknown_model_ops 必须位于 [1, {MAX_PENDING_UNKNOWN_MODEL_OPS_UPPER_BOUND}] 范围内"
            )

    @property
    def tool_call_concurrency(self) -> int:
        return min(self.tool_call_run_limit, self.tool_call_user_limit, self.tool_call_global_limit)


@dataclass(frozen=True, slots=True)
class WorkerSettings:

    run_concurrency: int = 10
    drain_seconds: int = 75
    heartbeat_seconds: float = 5.0
    stale_seconds: int = 45
    max_loop_lag_seconds: float = 180.0
    control_pool_timeout_seconds: float = 5.0
    cancel_grace_seconds: int = 30
    cancel_poll_seconds: float = 10.0
    max_recovery_attempts: int = 3
    fallback_lease_seconds: int = 300
    job_lease_seconds: int = 120
    lease_seconds: int = 30
    lease_renew_seconds: float = 10.0
    maintenance_lease_seconds: int = 45
    snapshot_retention_days: int = 7
    snapshot_archive_to_s3: bool = False
    runtime_dir: str = ""
    instance_id: str = ""


@dataclass(frozen=True, slots=True)
class AutomationSettings:

    max_per_user: int = 20
    min_interval_seconds: int = 300
    dispatch_poll_seconds: float = 5.0
    misfire_grace_seconds: int = 300
    once_misfire_grace_seconds: int = 86400
    max_consecutive_failures: int = 5
    webhook_max_body_bytes: int = 256 * 1024
    webhook_max_per_minute: int = 10
    webhook_replay_window_seconds: int = 300
    max_concurrent_runs: int = 3
    dispatch_retention_days: int = 90


@dataclass(frozen=True, slots=True)
class TelemetrySettings:

    otlp_endpoint: str = ""
    otlp_headers: str = ""
    service_name: str = "y-point"
    timeout_seconds: int = 10


@dataclass(frozen=True, slots=True)
class MemorySettings:

    enabled: bool = True
    recall_budget_ratio: float = 0.05
    default_context_window: int = 32768
    search_depth: int = 8
    index_generation: str = "g1"
    query_timeout_seconds: float = 0.3
    rerank_enabled: bool = False
    rerank_timeout_seconds: float = 0.3
    automation_recall_enabled: bool = False
    job_lease_seconds: int = 120
    job_max_attempts: int = 5
    extract_concurrency: int = 2
    index_concurrency: int = 2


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


SKILL_PACKAGE_CACHE_SUBDIR = "packages"


def resolve_sandbox_root(storage_dir: str | Path = ".run-private/tool-sandbox") -> Path:
    root = Path(storage_dir).expanduser()
    if not root.is_absolute():
        return BASE_DIR / root
    return root


_SAFE_WORKER_INSTANCE_RE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_worker_instance_id(raw: str) -> str:
    """将 Worker 实例标识清洗为安全的单层目录/文件名片段（纯标准库，供探针与预检零开销复用）。"""
    cleaned = _SAFE_WORKER_INSTANCE_RE.sub("-", (raw or "").strip()).strip("-.")
    return cleaned[:64] if cleaned else f"worker-{os.getpid()}"


@dataclass(frozen=True, slots=True)
class WorkerRuntimePaths:
    """单个 Worker 实例隔离的运行命名空间（健康文件、就绪标记与专属临时目录）。"""

    instance_id: str
    instance_dir: Path | None
    tmp_dir: Path | None
    health_file: Path | None
    readiness_file: Path | None


def resolve_worker_runtime_paths(
    *,
    worker_id: str,
    runtime_dir: Path | str | None = None,
    health_file: Path | str | None = None,
    instance_id: str | None = None,
) -> WorkerRuntimePaths:
    """计算当前 Worker 独占的健康标识、就绪标记与临时目录路径，杜绝多副本共享目录互相覆盖。"""
    resolved_instance = sanitize_worker_instance_id(instance_id or worker_id)
    raw_runtime = str(runtime_dir).strip() if runtime_dir is not None else ""
    raw_health = str(health_file).strip() if health_file is not None else ""

    if raw_runtime:
        inst_dir = Path(raw_runtime) / f"instance-{resolved_instance}"
        tmp_dir = inst_dir / "tmp"
        resolved_health = Path(raw_health) if raw_health else (inst_dir / "health.json")
        resolved_ready = inst_dir / "ready"
        return WorkerRuntimePaths(
            instance_id=resolved_instance,
            instance_dir=inst_dir,
            tmp_dir=tmp_dir,
            health_file=resolved_health,
            readiness_file=resolved_ready,
        )

    if raw_health:
        hf = Path(raw_health)
        return WorkerRuntimePaths(
            instance_id=resolved_instance,
            instance_dir=None,
            tmp_dir=None,
            health_file=hf,
            readiness_file=hf.parent / f".{resolved_instance}.ready",
        )

    return WorkerRuntimePaths(
        instance_id=resolved_instance,
        instance_dir=None,
        tmp_dir=None,
        health_file=None,
        readiness_file=None,
    )


def read_worker_health_marker(path: Path) -> dict[str, Any] | None:
    """解析 Worker 健康标记文件（兼容新版 JSON 与旧版纯 UUID 文本）。"""
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw:
        return None
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and isinstance(parsed.get("worker_id"), str) and parsed["worker_id"].strip():
                return parsed
        except ValueError:
            return None
        return None
    return {"worker_id": raw, "state": "ready"}
