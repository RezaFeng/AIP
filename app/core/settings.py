# -*- coding: utf-8 -*-
"""按业务领域划分的不可变运行配置快照。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from app.core.enums.knowledge import KnowledgeVectorBackend
from app.core.enums.mcp import McpToolSchemaMode

BASE_DIR = Path(__file__).resolve().parents[2]


@dataclass(frozen=True, slots=True)
class ArtifactStorageSettings:
    """上传附件、私有对象存储与生成产物保留策略。"""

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
    """受控脚本容器镜像、依赖构建与临时目录配置。"""

    image: str = "y-point-script-sandbox:1"
    storage_dir: str = ".run-private/tool-sandbox"
    memory_mib: int = 128
    cpus: float = 1.0
    pids_limit: int = 64
    tmpfs_mib: int = 8
    nofile_limit: int = 256
    execution_timeout_seconds: int = 30
    test_timeout_seconds: int = 10
    dependency_allow_network: bool = True
    dependency_index_url: str = "https://pypi.org/simple"
    dependency_allowed_hosts: tuple[str, ...] = ("pypi.org", "files.pythonhosted.org")
    dependency_wheelhouse: str = ""
    dependency_storage_dir: str = ".run-private/tool-environments"
    dependency_build_timeout_seconds: int = 180
    package_proxy_file: str = "sandbox/package_proxy.py"
    storage_max_bytes: int = 8 * 1024**3
    storage_min_free_bytes: int = 1024**3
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
    pids_limit: int = 128
    tmpfs_mib: int = 64
    nofile_limit: int = 512
    max_input_bytes: int = 50 * 1024 * 1024
    idle_ttl_seconds: int = 1200
    warm_pool_max_idle: int = 1
    enable_network_deny_policy: bool = True
    oci_runtime: str = ""
    storage_dir: str = ".run-private/tool-sandbox"
    dependency_storage_dir: str = ".run-private/tool-dependencies"


@dataclass(frozen=True, slots=True)
class McpSettings:
    """MCP 传输超时、安全边界、会话租约与端点策略。"""

    tool_schema_mode: McpToolSchemaMode = McpToolSchemaMode.STATIC
    connect_timeout_seconds: int = 10
    discovery_timeout_seconds: int = 15
    call_timeout_seconds: int = 120
    discovery_max_tools: int = 128
    discovery_max_bytes: int = 256 * 1024
    force_approval: bool = False
    response_max_bytes: int = 1024 * 1024
    result_max_bytes: int = 8 * 1024 * 1024
    result_preview_bytes: int = 32768
    session_idle_seconds: int = 300
    session_max_seconds: int = 3600
    session_max_per_run: int = 8
    session_max_per_worker: int = 64
    stdio_profiles: Mapping[str, Any] = field(default_factory=dict)
    session_allow_all: bool = True
    allow_private_networks: bool = True
    allowed_private_cidrs: tuple[str, ...] = ()
    trusted_read_endpoints: tuple[str, ...] = ()
    secret_key: str = "change-me"
    sandbox_storage_dir: str = ".run-private/tool-sandbox"
    dependency_storage_dir: str = ".run-private/tool-dependencies"


@dataclass(frozen=True, slots=True)
class KnowledgeSettings:
    """知识库向量检索、PDF OCR 与个人记忆嵌入配置。"""

    vector_backend: KnowledgeVectorBackend = KnowledgeVectorBackend.EXACT
    search_timeout_seconds: int = 60
    embedding_timeout_seconds: int = 60
    pdf_ocr_enabled: bool = True
    pdf_ocr_command: str = "tesseract"
    pdf_ocr_languages: str = "chi_sim+eng"
    pdf_ocr_min_confidence: int = 60
    pdf_ocr_max_pages: int = 20
    pdf_ocr_dpi: int = 180
    memory_embedding_model_id: int | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceSettings:
    """工作区主对话调度与清理保留配置。"""

    dispatch_enabled: bool = True
    followup_enabled: bool = True
    deleted_retention_days: int = 30
    default_max_output_tokens: int = 4096
    code_sandbox_enabled: bool = True


@dataclass(frozen=True, slots=True)
class RunRuntimeSettings:
    """运行图执行、流式刷盘、重试、并发门控与工具结果缓存配置。"""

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
    tool_preparation_global_limit: int = 2
    tool_preparation_user_limit: int = 1
    script_result_max_bytes: int = 64 * 1024
    script_result_preview_bytes: int = 32768
    tool_result_cache_enabled: bool = False
    tool_result_cache_key: str = ""
    tool_result_cache_ttl_seconds: int = 60
    checkpoint_backend: str = "sqlite"
    checkpoint_postgres_dsn: str = ""
    checkpoint_sqlite_path: Path = BASE_DIR / ".run-private" / "checkpoints.sqlite"

    @property
    def tool_call_concurrency(self) -> int:
        """返回单次运行允许的最大并发工具调用数。"""
        return min(self.tool_call_run_limit, self.tool_call_user_limit, self.tool_call_global_limit)


@dataclass(frozen=True, slots=True)
class AppSettings:
    """按运行或请求装配的不可变全领域配置聚合。"""

    run: RunRuntimeSettings = field(default_factory=RunRuntimeSettings)
    artifact: ArtifactStorageSettings = field(default_factory=ArtifactStorageSettings)
    script_sandbox: ScriptSandboxSettings = field(default_factory=ScriptSandboxSettings)
    code_sandbox: CodeSandboxSettings = field(default_factory=CodeSandboxSettings)
    mcp: McpSettings = field(default_factory=McpSettings)
    knowledge: KnowledgeSettings = field(default_factory=KnowledgeSettings)
    workspace: WorkspaceSettings = field(default_factory=WorkspaceSettings)


def resolve_sandbox_root(storage_dir: str | Path = ".run-private/tool-sandbox") -> Path:
    """将配置的沙箱工作目录解析为基于项目根目录的规范路径。"""
    root = Path(storage_dir).expanduser()
    if not root.is_absolute():
        return BASE_DIR / root
    return root
