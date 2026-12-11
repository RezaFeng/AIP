from dataclasses import dataclass, field
from pathlib import Path

from app.core.enums.tool import ToolSchemaMode

BASE_DIR = Path(__file__).resolve().parents[2]
MIN_CONTEXT_INPUT_TOKENS = 512
CONTEXT_OVERHEAD_TOKENS = 512


@dataclass(frozen=True, slots=True)
class ArtifactStorageSettings:

    storage_dir: str = ".run-private/artifacts"
    retention_days: int = 30
    owner_max_bytes: int = 1024 * 1024 * 1024
    owner_max_files: int = 1000
    require_malware_scan: bool = False
    storage_backend: str = "local"
    s3_bucket: str = ""
    s3_prefix: str = "y-point/artifacts/"
    s3_endpoint_url: str = ""
    s3_region: str = ""
    s3_access_key_id: str = ""
    s3_secret_access_key: str = ""
    upload_max_bytes: int = 20 * 1024 * 1024
    attachment_context_max_bytes: int = 20 * 1024 * 1024
    mcp_result_max_per_run: int = 20
    is_dev: bool = True


@dataclass(frozen=True, slots=True)
class ScriptSandboxSettings:

    image: str = "y-point-script-sandbox:1"
    storage_dir: str = ".run-private/tool-sandbox"
    memory_mib: int = 128
    cpus: float = 1.0
    execution_timeout_seconds: int = 30
    test_timeout_seconds: int = 10
    resource_grace_seconds: int = 300
    resource_reconcile_seconds: int = 60


@dataclass(frozen=True, slots=True)
class CodeSandboxSettings:
    enabled: bool = True
    backend: str = "auto"
    service_url: str = ""
    service_api_key: str = ""
    image: str = "y-point-code-sandbox:1"
    timeout_seconds: int = 60
    memory_mib: int = 512
    cpus: float = 1.0
    max_input_bytes: int = 50 * 1024 * 1024
    idle_ttl_seconds: int = 1200
    warm_pool_max_idle: int = 1
    enable_network_deny_policy: bool = True
    storage_dir: str = ".run-private/tool-sandbox"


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
    stream_flush_interval_ms: int = 150
    stream_flush_max_chars: int = 2048
    redis_enabled: bool = False
    secret_key: str = "change-me"
    agent_default_model_timeout_seconds: int | None = None
    agent_max_model_timeout_seconds: int = 3600
    agent_default_tool_timeout_seconds: int = 120
    agent_max_tool_timeout_seconds: int = 3600
    agent_default_max_output_tokens: int = 4096
    model_retry_max_attempts: int = 1
    model_retry_delay_seconds: float = 1.0
    tool_call_global_limit: int = 16
    tool_call_user_limit: int = 4
    tool_call_run_limit: int = 2
    script_result_max_bytes: int = 64 * 1024
    script_result_preview_bytes: int = 32768
    session_allow_all: bool = True
    force_tool_approval: bool = False
    checkpoint_backend: str = "sqlite"
    checkpoint_postgres_dsn: str = ""
    checkpoint_sqlite_path: Path = BASE_DIR / ".run-private" / "checkpoints.sqlite"
    max_parallel_subagents: int = 4

    @property
    def tool_call_concurrency(self) -> int:
        return min(self.tool_call_run_limit, self.tool_call_user_limit, self.tool_call_global_limit)


@dataclass(frozen=True, slots=True)
class WorkerSettings:

    run_concurrency: int = 10
    eval_concurrency: int = 2
    drain_seconds: int = 60
    lease_seconds: int = 30
    lease_renew_seconds: float = 10.0
    maintenance_lease_seconds: int = 30
    checkpoint_pool_max_size: int = 0

    def effective_checkpoint_pool_max_size(self) -> int:
        if self.checkpoint_pool_max_size > 0:
            return self.checkpoint_pool_max_size
        return min(max(self.run_concurrency, 4), 20)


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
class ObservabilitySettings:

    enabled: bool = True
    retention_days: int = 90
    otlp_endpoint: str = ""
    otlp_headers: str = ""
    otlp_service_name: str = "y-point"
    otlp_capture_content: bool = False
    otlp_timeout_seconds: int = 10


@dataclass(frozen=True, slots=True)
class AppSettings:

    run: RunRuntimeSettings = field(default_factory=RunRuntimeSettings)
    artifact: ArtifactStorageSettings = field(default_factory=ArtifactStorageSettings)
    script_sandbox: ScriptSandboxSettings = field(default_factory=ScriptSandboxSettings)
    code_sandbox: CodeSandboxSettings = field(default_factory=CodeSandboxSettings)
    mcp: McpSettings = field(default_factory=McpSettings)
    worker: WorkerSettings = field(default_factory=WorkerSettings)
    automation: AutomationSettings = field(default_factory=AutomationSettings)
    observability: ObservabilitySettings = field(default_factory=ObservabilitySettings)


SKILL_PACKAGE_CACHE_SUBDIR = "packages"


def resolve_sandbox_root(storage_dir: str | Path = ".run-private/tool-sandbox") -> Path:
    root = Path(storage_dir).expanduser()
    if not root.is_absolute():
        return BASE_DIR / root
    return root
