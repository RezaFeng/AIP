# -*- coding: utf-8 -*-
# @Time    : 2026-10-20 14:55:26
# @Author  : yangyuexiong
# @File    : config.py

import os
from enum import Enum
from functools import lru_cache
from ipaddress import ip_network
from pathlib import Path
from typing import List, Optional

from loguru import logger
from pydantic import Field, SecretStr, field_validator, model_validator
from urllib.parse import quote_plus
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.enums.mcp import McpToolSchemaMode
from app.core.enums.knowledge import KnowledgeVectorBackend
from app.core.settings import (
    AppSettings,
    ArtifactStorageSettings,
    CodeSandboxSettings,
    KnowledgeSettings,
    McpSettings,
    RunRuntimeSettings,
    ScriptSandboxSettings,
    WorkspaceSettings,
)


class Environment(str, Enum):
    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


BASE_DIR = Path(__file__).resolve().parents[2]
DEFAULT_ENV = Environment.DEVELOPMENT.value
ENV_FILE_ENV_VAR = "ENV_FILE"
ENV_FILE_MAP = {
    Environment.DEVELOPMENT.value: ".env.development",
    Environment.TEST.value: ".env.test",
    Environment.STAGING.value: ".env.staging",
    Environment.PRODUCTION.value: ".env.production",
}


def normalize_env(env: Optional[str]) -> str:
    """将环境名称或别名规范化为受支持的配置环境。"""
    value = (env or "").strip().lower()
    mapping = {
        "dev": Environment.DEVELOPMENT.value,
        "development": Environment.DEVELOPMENT.value,
        "test": Environment.TEST.value,
        "testing": Environment.TEST.value,
        "stage": Environment.STAGING.value,
        "staging": Environment.STAGING.value,
        "prod": Environment.PRODUCTION.value,
        "production": Environment.PRODUCTION.value,
    }
    return mapping.get(value, value or DEFAULT_ENV)


def resolve_env_files(env_name: str) -> List[Path]:
    """按优先级装载环境配置，开发者本地配置最后覆盖。"""
    if env_name not in ENV_FILE_MAP:
        raise ValueError(f"Unsupported ENV: {env_name}")

    paths: List[Path] = []

    explicit = os.getenv(ENV_FILE_ENV_VAR)
    if explicit:
        explicit_path = Path(explicit)
        if not explicit_path.is_absolute():
            explicit_path = BASE_DIR / explicit_path
        if explicit_path.exists():
            paths.append(explicit_path)
        else:
            raise FileNotFoundError(f"{ENV_FILE_ENV_VAR} 指定的文件不存在: {explicit_path}")

    base_env = BASE_DIR / ".env"
    if base_env.exists():
        paths.append(base_env)

    env_specific = BASE_DIR / ENV_FILE_MAP[env_name]
    if env_specific.exists():
        paths.append(env_specific)

    if env_name == Environment.DEVELOPMENT.value:
        local_env = BASE_DIR / ".env.development.local"
        if local_env.exists():
            paths.append(local_env)

    if paths:
        return paths

    raise FileNotFoundError(f"未找到配置文件，请创建 {ENV_FILE_MAP.get(env_name)} 或设置 {ENV_FILE_ENV_VAR}")


BASE_SETTINGS_CONFIG = SettingsConfigDict(env_file_encoding="utf-8", case_sensitive=False, extra="ignore")


class BaseConfig(BaseSettings):
    model_config = BASE_SETTINGS_CONFIG

    DOCS_TITLE: str = "y-point"
    DOCS_DESCRIPTION: str = "description"
    DOCS_SUMMARY: str = "I hope every day is fulfilling, and everything follows best practices."
    DOCS_VERSION: str = "1.0.0"
    DOCS_OPENAPI_URL: str = "/api/v1/openapi.json"
    DOCS_ENABLE: bool = True

    APP_NAME: str = "yangyuexiong"
    ENV: str = "development"
    DB_BACKEND: str = "sqlite"
    SECRET_KEY: str = "change-me"
    CREDENTIAL_ENCRYPTION_KEY: str = ""
    DEBUG: bool = True
    RUN_HOST: str = "0.0.0.0"
    RUN_PORT: int = 8000

    # 跨域配置：如果 allow_credentials=True，则 allow_origins 不能设置为 ["*"]，必须明确指定允许的域名。
    ALLOW_ORIGINS: list[str] = ["*"]
    ALLOW_CREDENTIALS: bool = False
    ALLOW_METHODS: list[str] = ["*"]
    ALLOW_HEADERS: list[str] = ["*"]

    MYSQL_HOSTNAME: str = "127.0.0.1"
    MYSQL_USERNAME: str = "root"
    MYSQL_PASSWORD: str = "password"
    MYSQL_PORT: int = 3306
    MYSQL_DATABASE: str = "y_point"

    POSTGRESQL_HOSTNAME: str = "127.0.0.1"
    POSTGRESQL_USERNAME: str = "postgres"
    POSTGRESQL_PASSWORD: str = "password"
    POSTGRESQL_PORT: int = 5432
    POSTGRESQL_DATABASE: str = "y_point"

    REDIS_HOST: str = "127.0.0.1"
    REDIS_ENABLED: bool = False
    REDIS_PORT: int = 6379
    REDIS_PWD: str = ""
    REDIS_DB: int = 0
    DECODE_RESPONSES: bool = True
    CELERY_BROKER_URL: Optional[str] = None
    CELERY_RESULT_BACKEND: Optional[str] = None
    CELERY_TASK_QUEUE: str = "y_point_task_queue"

    SENSITIVE_HEADERS: str = "authorization,cookie,set-cookie,x-api-key"

    SQLITE_DATABASE: str = "y_point.db"
    CHECKPOINT_BACKEND: str = "sqlite"
    CHECKPOINT_POSTGRES_DSN: str = ""
    CHECKPOINT_SQLITE_PATH: Path = BASE_DIR / ".run-private" / "checkpoints.sqlite"
    RUNTIME_RECURSION_LIMIT: int = Field(default=9999, ge=1, description="每次运行或恢复的 LangGraph 最大图步数，非时间限制", examples=[9999])

    # 产物配置参数
    ARTIFACT_STORAGE_DIR: str = ".run-private/artifacts"
    ARTIFACT_RETENTION_DAYS: int = 30
    WORKSPACE_DELETED_RETENTION_DAYS: int = 30
    ARTIFACT_OWNER_MAX_BYTES: int = 1024 * 1024 * 1024
    ARTIFACT_OWNER_MAX_FILES: int = 1000
    ARTIFACT_REQUIRE_MALWARE_SCAN: bool = False
    ARTIFACT_STORAGE_BACKEND: str = "local"
    ARTIFACT_S3_BUCKET: str = ""
    ARTIFACT_S3_PREFIX: str = "y-point/artifacts/"
    ARTIFACT_S3_ENDPOINT_URL: str = ""
    ARTIFACT_S3_REGION: str = ""
    ARTIFACT_S3_ACCESS_KEY_ID: str = ""
    ARTIFACT_S3_SECRET_ACCESS_KEY: str = ""
    ARTIFACT_UPLOAD_MAX_BYTES: int = Field(default=20 * 1024 * 1024, gt=0, description="单个对话上传文件字节上限", examples=[20971520])
    ATTACHMENT_CONTEXT_MAX_BYTES: int = Field(default=20 * 1024 * 1024, gt=0, description="本轮附件提取文本及元数据的 UTF-8 字节上限", examples=[20971520])

    # 开发日志配置参数
    WORKER_LOG_FILE: str = ".logs/worker.log"
    WORKER_LOG_MAX_BYTES: int = Field(default=50 * 1024 * 1024, gt=0, description="worker 日志文件容量上限，单位字节", examples=[52428800])
    WORKER_LOG_STDOUT: bool = Field(default=False, description="容器部署直接输出标准流，由容器日志驱动控制容量", examples=[True])
    WORKER_HEALTH_FILE: str = Field(default="", description="当前 worker 心跳标识文件，留空不写入，容器探针逐进程核对", examples=["/tmp/y-point-worker-id"])
    WORKER_RUN_CONCURRENCY: int = Field(default=10, ge=1, description="单个 Worker 同时执行的对话运行上限", examples=[4, 1])
    WORKER_WORKSPACE_COORDINATION_CONCURRENCY: int = Field(default=8, ge=1, description="单个 Worker 同时推进的工作区汇总轮次上限", examples=[2, 1])
    WORKER_MEMORY_EXTRACTION_CONCURRENCY: int = Field(default=8, ge=1, description="单个 Worker 同时执行的记忆提炼任务上限", examples=[2, 1])
    WORKER_MEMORY_EMBEDDING_CONCURRENCY: int = Field(default=8, ge=1, description="单个 Worker 同时执行的记忆向量补建任务上限", examples=[1, 2])
    WORKER_KNOWLEDGE_INDEX_CONCURRENCY: int = Field(default=4, ge=1, description="单个 Worker 同时执行的知识索引任务上限", examples=[1, 2])
    WORKER_TOOL_ENVIRONMENT_CONCURRENCY: int = Field(default=4, ge=1, description="单个 Worker 同时准备的工具依赖环境上限", examples=[1, 2])

    # AGENT配置参数
    AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS: int | None = Field(
        default=None, gt=0, description="新建 Agent 或独立 Run 的默认单次模型超时秒数，空值不设置平台倒计时", examples=[300, None]
    )
    AGENT_MAX_MODEL_TIMEOUT_SECONDS: int = Field(default=3600, gt=0, description="允许设置的单次模型或供应商请求超时秒数上限", examples=[3600])
    AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS: int = Field(default=120, gt=0, description="新建 Agent 或独立 Run 的默认单次工具超时秒数", examples=[120])
    AGENT_MAX_TOOL_TIMEOUT_SECONDS: int = Field(default=3600, gt=0, description="允许设置的单次工具超时秒数上限，具体工具可有更严限制", examples=[3600])
    AGENT_DEFAULT_MAX_OUTPUT_TOKENS: int = Field(default=4096, gt=0, description="新建 Agent 或独立 Run 默认单次模型输出 Token 上限", examples=[8192])
    AGENT_MAX_OUTPUT_TOKENS: int = Field(default=65536, gt=0, description="允许设置的单次输出 Token 上限", examples=[65536])
    AGENT_MODEL_CONNECTION_MAX_RETRIES: int = Field(default=1, ge=0, le=3, description="模型返回数据前短暂故障的最多重试次数，0 为禁用", examples=[1])
    AGENT_MODEL_CONNECTION_RETRY_DELAY_SECONDS: float = Field(
        default=1,
        ge=0,
        le=30,
        description="模型短暂故障的指数退避基准秒数，计入原单次模型时限",
        examples=[1],
    )

    # SCRIPT配置参数
    SCRIPT_SANDBOX_IMAGE: str = "y-point-script-sandbox:1"
    SCRIPT_DEPENDENCY_ALLOW_NETWORK: bool = True
    SCRIPT_DEPENDENCY_INDEX_URL: str = "https://pypi.org/simple"
    SCRIPT_DEPENDENCY_ALLOWED_HOSTS: list[str] = ["pypi.org", "files.pythonhosted.org"]
    SCRIPT_DEPENDENCY_WHEELHOUSE: str = ""
    SCRIPT_DEPENDENCY_STORAGE_DIR: str = ".run-private/tool-environments"
    SCRIPT_DEPENDENCY_BUILD_TIMEOUT_SECONDS: int = 180
    SCRIPT_EXECUTION_TIMEOUT_SECONDS: int = Field(default=30, gt=0, description="单次正式脚本执行时限", examples=[120])
    SCRIPT_TEST_TIMEOUT_SECONDS: int = Field(default=10, gt=0, description="Tool 及 Skill 脚本试运行时限", examples=[30])
    SCRIPT_SANDBOX_STORAGE_DIR: str = Field(
        default=".run-private/tool-sandbox",
        min_length=1,
        description="脚本临时目录，须以同一绝对路径对 Docker 引擎可见",
        examples=["/srv/y-point/data/tool-sandbox"],
    )
    SCRIPT_PACKAGE_PROXY_FILE: str = Field(
        default="sandbox/package_proxy.py",
        min_length=1,
        description="受信任的依赖下载代理脚本，须以同一绝对路径对 Docker 引擎可见",
        examples=["/srv/y-point/data/runtime/package_proxy.py"],
    )

    SCRIPT_SANDBOX_MEMORY_MIB: int = Field(default=128, ge=32, le=4096, description="单个脚本容器内存上限 MiB，禁用额外 swap", examples=[256])
    SCRIPT_SANDBOX_CPUS: float = Field(default=1, gt=0, le=4, description="单个脚本容器 CPU 配额", examples=[1])
    SCRIPT_SANDBOX_PIDS_LIMIT: int = Field(default=64, ge=16, le=256, description="单个脚本容器进程数量上限", examples=[64])
    SCRIPT_SANDBOX_TMPFS_MIB: int = Field(default=8, ge=1, le=512, description="单个脚本容器临时目录容量 MiB，计入内存使用", examples=[16])
    SCRIPT_SANDBOX_NOFILE_LIMIT: int = Field(default=256, ge=64, le=65536, description="单个脚本进程打开文件描述符上限", examples=[256])

    CODE_SANDBOX_ENABLED: bool = Field(default=True, description="是否全局允许模型调用内置代码与命令行沙箱")
    SANDBOX_BACKEND: str = Field(default="auto", description="沙箱驱动模式：auto / opensandbox / bwrap")
    SANDBOX_SERVICE_URL: str = Field(default="", description="独立 OpenSandbox 服务地址，如 http://sandbox:8090")
    SANDBOX_SERVICE_API_KEY: str = Field(default="", description="OpenSandbox 服务认证密钥")
    SANDBOX_IDLE_TTL_SECONDS: int = Field(default=1200, ge=30, le=86400, description="会话沙箱空闲休眠阈值（秒）")
    SANDBOX_WARM_POOL_MAX_IDLE: int = Field(default=1, ge=0, le=32, description="OpenSandbox 预热池空闲实例数")
    SANDBOX_NETWORK_DENY_DEFAULT: bool = Field(default=True, description="是否对沙箱实例启用默认拒绝外网策略")
    SANDBOX_OCI_RUNTIME: str = Field(default="", description="可选 OCI 隔离运行时，如 runsc（gVisor）")
    CODE_SANDBOX_IMAGE: str = Field(default="y-point-code-sandbox:1", min_length=1, description="内置 Python 代码执行沙箱镜像名称或摘要")
    CODE_SANDBOX_TIMEOUT_SECONDS: int = Field(default=60, gt=0, le=600, description="单次内置 Python 代码执行时限（秒）")
    CODE_SANDBOX_MEMORY_MIB: int = Field(default=512, ge=128, le=8192, description="单次代码沙箱内存上限 MiB")
    CODE_SANDBOX_CPUS: float = Field(default=1.0, gt=0, le=8, description="单次代码沙箱 CPU 配额")
    CODE_SANDBOX_PIDS_LIMIT: int = Field(default=128, ge=16, le=512, description="单次代码沙箱进程数上限")
    CODE_SANDBOX_TMPFS_MIB: int = Field(default=64, ge=8, le=1024, description="单次代码沙箱临时工作空间容量 MiB")
    CODE_SANDBOX_NOFILE_LIMIT: int = Field(default=512, ge=64, le=65536, description="单次代码沙箱打开文件描述符上限")
    CODE_SANDBOX_MAX_INPUT_BYTES: int = Field(default=50 * 1024 * 1024, ge=1024 * 1024, le=200 * 1024 * 1024, description="单次挂载到 /input 的文件总字节上限")

    # MCP配置参数
    MCP_TOOL_SCHEMA_MODE: McpToolSchemaMode = Field(
        default=McpToolSchemaMode.STATIC,
        description="MCP Schema 加载模式：static 全量，dynamic 搜索后按需加载",
        examples=["static", "dynamic"],
    )
    MCP_CONNECT_TIMEOUT_SECONDS: int = Field(default=10, gt=0, description="MCP HTTP 建连、写入及连接池等待超时秒数", examples=[10])
    MCP_DISCOVERY_TIMEOUT_SECONDS: int = Field(default=15, gt=0, description="单次 MCP 发现总时限，含握手及分页", examples=[15])
    MCP_CALL_TIMEOUT_SECONDS: int = Field(default=120, gt=0, description="单次正式 MCP 调用时限，含连接、握手及结构复核", examples=[300])
    MCP_DISCOVERY_MAX_TOOLS: int = Field(default=128, ge=1, le=1024, description="MCP 发现工具数量上限", examples=[128])
    MCP_DISCOVERY_MAX_BYTES: int = Field(default=256 * 1024, ge=1024, le=1024 * 1024, description="MCP 发现结果总字节上限", examples=[262144])
    MCP_FORCE_APPROVAL: bool = Field(default=False, description="部署强制所有 MCP 调用审批，不允许连接或工具覆盖", examples=[False])
    MCP_RESPONSE_MAX_BYTES: int = Field(default=1024 * 1024, ge=1024, le=16 * 1024 * 1024, description="MCP 单次连接接收字节上限", examples=[1048576])
    MCP_RESULT_MAX_BYTES: int = Field(default=8 * 1024 * 1024, ge=1024, le=10 * 1024 * 1024, description="MCP 解码后单次响应序列化预算", examples=[8388608])
    MCP_RESULT_PREVIEW_BYTES: int = Field(default=32768, ge=1024, le=65536, description="MCP 模型可见预览正文预算，不包含有界元数据", examples=[32768])
    MCP_RESULT_MAX_PER_RUN: int = Field(default=20, ge=1, le=100, description="单 Run 可保存的 MCP 与脚本大结果总数（沿用原配置键）", examples=[20])
    SCRIPT_RESULT_MAX_BYTES: int = Field(default=64 * 1024, ge=1024, le=256 * 1024, description="脚本 JSON 序列化后的留存预算", examples=[65536])
    SCRIPT_RESULT_PREVIEW_BYTES: int = Field(default=32768, ge=1024, le=65536, description="脚本模型可见预览正文预算", examples=[32768])
    MCP_SESSION_IDLE_SECONDS: int = Field(default=300, ge=5, le=3600, description="Run MCP 会话空闲时限，不包含人工审批等待")
    MCP_SESSION_MAX_SECONDS: int = Field(default=3600, ge=10, le=86400, description="Run MCP 会话累计有效存活时限，不包含人工审批等待")
    MCP_SESSION_MAX_PER_RUN: int = Field(default=8, ge=1, le=64, description="单 Run 同时拥有的 MCP 会话上限")
    MCP_SESSION_MAX_PER_WORKER: int = Field(default=64, ge=1, le=1024, description="单 Worker MCP 会话资源上限")
    MCP_STDIO_PROFILES: dict[str, dict] = Field(
        default_factory=dict,
        description="管理员提供的 stdio 配置，键为配置名，值含固定镜像 image、command、args 和允许注入的 env_keys；无网络或宿主目录挂载",
        examples=[
            {
                "local_tools": {
                    "image": "sha256:" + "a" * 64,
                    "command": ["python", "/app/server.py"],
                    "args": [],
                    "env_keys": [],
                },
            }
        ],
    )
    MCP_SESSION_ALLOW_ALL: bool = Field(default=True, description="允许用户在审批时授权本会话当前已选 MCP 工具集合", examples=[True])
    MCP_ALLOW_PRIVATE_NETWORKS: bool = Field(
        default=True,
        description="允许 HTTP MCP 访问内网和回环地址；公网多租户部署可设为 False",
        examples=[True],
    )
    MCP_ALLOWED_PRIVATE_CIDRS: list[str] = Field(
        default_factory=list,
        description="可选的内网 MCP 允许 CIDR 网段列表，为空时不限制内网网段",
        examples=[["192.168.0.0/16", "10.0.0.0/8"]],
    )
    MCP_TRUSTED_READ_ENDPOINTS: list[str] = Field(
        default_factory=list,
        description="可采信远端只读声明的完整 HTTPS MCP 端点",
        examples=[["https://tools.example.com/mcp"]],
    )

    # 知识库配置参数
    KNOWLEDGE_VECTOR_BACKEND: KnowledgeVectorBackend = Field(
        default=KnowledgeVectorBackend.EXACT,
        description="知识向量距离后端，pgvector 须在 PostgreSQL 显式安装",
        examples=["exact"],
    )
    KNOWLEDGE_SEARCH_TIMEOUT_SECONDS: int = Field(default=60, gt=0, description="单次知识检索时限，HTTP 与 Agent 共用", examples=[60])
    KNOWLEDGE_EMBEDDING_TIMEOUT_SECONDS: int = Field(default=60, gt=0, description="单批嵌入请求时限，检索及索引共用", examples=[60])

    KNOWLEDGE_PDF_OCR_ENABLED: bool = Field(default=True, description="允许 PDF 扫描页使用本地 OCR，仍须安装引擎和语言包", examples=[True])
    KNOWLEDGE_PDF_OCR_COMMAND: str = Field(default="tesseract", min_length=1, description="本地 Tesseract 可执行文件名称或绝对路径", examples=["tesseract"])
    KNOWLEDGE_PDF_OCR_LANGUAGES: str = Field(
        default="chi_sim+eng",
        pattern=r"^[A-Za-z0-9_]+(?:\+[A-Za-z0-9_]+)*$",
        description="本地 OCR 语言包组合，缺失时明确失败，不自动下载",
        examples=["chi_sim+eng"],
    )
    KNOWLEDGE_PDF_OCR_MIN_CONFIDENCE: int = Field(default=60, ge=0, le=100, description="PDF 页 OCR 字符加权最低置信度，低于阈值不发布", examples=[60])
    KNOWLEDGE_PDF_OCR_MAX_PAGES: int = Field(default=20, ge=1, le=50, description="单份 PDF 最多执行 OCR 的页数", examples=[20])
    KNOWLEDGE_PDF_OCR_DPI: int = Field(default=180, ge=120, le=240, description="PDF OCR 渲染分辨率，另受单页像素上限约束", examples=[180])

    # TOOL配置参数
    TOOL_CALL_GLOBAL_LIMIT: int = Field(default=16, ge=1, le=1024, description="全部进程的工具调用并发上限", examples=[16])
    TOOL_CALL_USER_LIMIT: int = Field(default=4, ge=1, le=1024, description="单用户工具调用并发上限", examples=[4])
    TOOL_CALL_RUN_LIMIT: int = Field(default=2, ge=1, le=128, description="单 Run 工具调用并发上限", examples=[2])
    TOOL_PREPARATION_GLOBAL_LIMIT: int = Field(default=2, ge=1, le=128, description="全部进程的依赖准备并发上限", examples=[2])
    TOOL_PREPARATION_USER_LIMIT: int = Field(default=1, ge=1, le=128, description="单用户依赖准备并发上限", examples=[1])
    TOOL_STORAGE_MAX_BYTES: int = Field(default=8 * 1024**3, ge=1024, description="依赖缓存和准备目录的应用容量预算", examples=[8589934592])
    TOOL_STORAGE_MIN_FREE_BYTES: int = Field(default=1024**3, ge=0, description="准备前必须保留的文件系统可用字节", examples=[1073741824])
    TOOL_RESOURCE_RECONCILE_SECONDS: int = Field(default=60, ge=1, description="工具资源核对间隔秒数", examples=[60])
    TOOL_RESOURCE_GRACE_SECONDS: int = Field(default=300, ge=30, description="过期资源清理宽限秒数", examples=[300])
    TOOL_RESULT_CACHE_ENABLED: bool = Field(default=False, description="是否启用统一只读工具结果缓存", examples=[False])
    TOOL_RESULT_CACHE_KEY: SecretStr = Field(default=SecretStr(""), description="结果缓存使用的独立 32 字节随机密钥，以 64 个十六进制字符表示")
    TOOL_RESULT_CACHE_TTL_SECONDS: int = Field(default=60, ge=1, le=300, description="工具结果缓存固定有效期，单位为秒", examples=[60])

    # SSE 票据 Cookie 配置参数
    STREAM_COOKIE_SECURE: bool | None = Field(default=None, description="SSE 票据 Cookie 是否仅通过 HTTPS 发送；未配置时由应用环境决定")

    # 个人记忆配置参数
    MEMORY_EMBEDDING_MODEL_ID: int | None = Field(default=None, gt=0, description="显式指定个人记忆使用的已验证嵌入模型 ID", examples=[None, 12])

    # 工作区对话配置参数
    WORKSPACE_CHAT_DISPATCH_ENABLED: bool = Field(default=True, description="允许工作区提交新轮次", examples=[True])
    WORKSPACE_CHAT_FOLLOWUP_ENABLED: bool = Field(default=True, description="允许工作区成员补证与复核", examples=[True])

    RUN_STREAM_FLUSH_INTERVAL_MS: int = Field(
        default=150,
        ge=20,
        le=1000,
        description="流式文本与思考事件内存合并刷盘时间窗口，单位毫秒",
        examples=[150],
    )
    RUN_STREAM_FLUSH_MAX_CHARS: int = Field(
        default=2048,
        ge=128,
        le=16384,
        description="流式事件单次触发立即刷盘的内存字符上限",
        examples=[2048],
    )

    @field_validator("AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", mode="before")
    @classmethod
    def normalize_optional_model_timeout(cls, value):
        """环境变量留空时不设置平台单次模型倒计时。"""
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("MCP_ALLOWED_PRIVATE_CIDRS")
    @classmethod
    def validate_allowed_private_cidrs(cls, values: list[str]) -> list[str]:
        """校验并规范化内网 MCP 允许的 CIDR 网段列表。"""
        return [str(ip_network(item.strip(), strict=False)) for item in values if item and item.strip()]

    @model_validator(mode="after")
    def validate_runtime_defaults(self) -> "BaseConfig":
        """启动时拒绝默认值大于对应可配置上限的配置。"""
        for name in ("MODEL_TIMEOUT_SECONDS", "TOOL_TIMEOUT_SECONDS", "MAX_OUTPUT_TOKENS"):
            maximum = "AGENT_MAX_OUTPUT_TOKENS" if name == "MAX_OUTPUT_TOKENS" else f"AGENT_MAX_{name}"
            default = getattr(self, f"AGENT_DEFAULT_{name}")
            if default is not None and default > getattr(self, maximum):
                raise ValueError(f"AGENT_DEFAULT_{name} 不能超过 {maximum}")
        return self

    @property
    def ENV_NAME(self) -> str:
        """返回当前环境的规范名称。"""
        return normalize_env(self.ENV)

    @property
    def IS_DEV(self) -> bool:
        """判断当前是否为开发环境。"""
        return self.ENV_NAME == "development"

    @property
    def IS_TEST(self) -> bool:
        """判断当前是否为测试环境。"""
        return self.ENV_NAME == "test"

    @property
    def IS_PROD(self) -> bool:
        """判断当前是否为生产环境。"""
        return self.ENV_NAME == "production"

    @property
    def IS_STAGING(self) -> bool:
        """判断当前是否为预发布环境。"""
        return self.ENV_NAME == "staging"

    @property
    def stream_cookie_secure(self) -> bool:
        """显式协议配置优先，未配置时保留生产和预发布的 Secure Cookie 默认值。"""
        return self.STREAM_COOKIE_SECURE if self.STREAM_COOKIE_SECURE is not None else self.ENV_NAME not in {"development", "test"}

    @property
    def MASK_SENSITIVE_HEADERS(self) -> bool:
        """判断当前环境是否需要屏蔽敏感请求头。"""
        return self.IS_PROD or self.IS_STAGING

    @property
    def redis_url(self) -> str:
        """构建包含解码选项的 Redis 连接地址。"""
        auth = f":{self.REDIS_PWD}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}?decode_responses={self.DECODE_RESPONSES}"

    @property
    def redis_transport_url(self) -> str:
        """构建供任务传输层使用的 Redis 连接地址。"""
        auth = f":{self.REDIS_PWD}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"

    @property
    def celery_broker_url(self) -> str:
        """返回显式配置或基于 Redis 的任务代理地址。"""
        return self.CELERY_BROKER_URL or self.redis_transport_url

    @property
    def celery_result_backend(self) -> str:
        """返回显式配置或基于 Redis 的任务结果存储地址。"""
        return self.CELERY_RESULT_BACKEND or self.redis_transport_url

    @property
    def mysql_url(self) -> str:
        """
        Mysql连接(同步)
        :return:
        """
        return "mysql://{}:{}@{}:{}/{}".format(
            self.MYSQL_USERNAME,
            quote_plus(self.MYSQL_PASSWORD),
            self.MYSQL_HOSTNAME,
            self.MYSQL_PORT,
            self.MYSQL_DATABASE,
        )

    @property
    def mysql_async_url(self) -> str:
        """
        Mysql连接(异步)
        :return:
        """
        return "mysql+asyncmy://{}:{}@{}:{}/{}".format(
            self.MYSQL_USERNAME,
            quote_plus(self.MYSQL_PASSWORD),
            self.MYSQL_HOSTNAME,
            self.MYSQL_PORT,
            self.MYSQL_DATABASE,
        )

    @property
    def pg_url(self) -> str:
        """
        PostgreSQL(同步)
        :return:
        """
        return "postgres://{}:{}@{}:{}/{}".format(
            self.POSTGRESQL_USERNAME,
            quote_plus(self.POSTGRESQL_PASSWORD),
            self.POSTGRESQL_HOSTNAME,
            self.POSTGRESQL_PORT,
            self.POSTGRESQL_DATABASE,
        )

    @property
    def pg_async_url(self) -> str:
        """
        PostgreSQL(异步)
        :return:
        """
        return "postgresql+asyncpg://{}:{}@{}:{}/{}".format(
            self.POSTGRESQL_USERNAME,
            quote_plus(self.POSTGRESQL_PASSWORD),
            self.POSTGRESQL_HOSTNAME,
            self.POSTGRESQL_PORT,
            self.POSTGRESQL_DATABASE,
        )

    @property
    def sqlite_async_url(self) -> str:
        """
        sqlite(异步)
        :return:
        """
        if self.SQLITE_DATABASE == ":memory:":
            return "sqlite+aiosqlite:///:memory:"
        path = Path(self.SQLITE_DATABASE).expanduser()
        if not path.is_absolute():
            path = BASE_DIR / path
        return f"sqlite+aiosqlite:///{path}"

    @property
    def database_url(self) -> str:
        """数据库连接"""

        backend = (self.DB_BACKEND or "mysql").lower()
        if backend == "mysql":
            return self.mysql_async_url
        if backend in {"postgres", "postgresql"}:
            return self.pg_async_url
        if backend == "sqlite":
            return self.sqlite_async_url
        raise ValueError(f"Unsupported DB_BACKEND: {self.DB_BACKEND}")

    def to_artifact_settings(self) -> ArtifactStorageSettings:
        """导出不可变的附件与产物存储配置快照。"""
        return ArtifactStorageSettings(
            storage_dir=self.ARTIFACT_STORAGE_DIR,
            retention_days=self.ARTIFACT_RETENTION_DAYS,
            owner_max_bytes=self.ARTIFACT_OWNER_MAX_BYTES,
            owner_max_files=self.ARTIFACT_OWNER_MAX_FILES,
            require_malware_scan=self.ARTIFACT_REQUIRE_MALWARE_SCAN,
            storage_backend=self.ARTIFACT_STORAGE_BACKEND,
            s3_bucket=self.ARTIFACT_S3_BUCKET,
            s3_prefix=self.ARTIFACT_S3_PREFIX,
            s3_endpoint_url=self.ARTIFACT_S3_ENDPOINT_URL,
            s3_region=self.ARTIFACT_S3_REGION,
            s3_access_key_id=self.ARTIFACT_S3_ACCESS_KEY_ID,
            s3_secret_access_key=self.ARTIFACT_S3_SECRET_ACCESS_KEY,
            upload_max_bytes=self.ARTIFACT_UPLOAD_MAX_BYTES,
            attachment_context_max_bytes=self.ATTACHMENT_CONTEXT_MAX_BYTES,
            mcp_result_max_per_run=self.MCP_RESULT_MAX_PER_RUN,
            is_dev=self.IS_DEV,
        )

    def to_script_sandbox_settings(self) -> ScriptSandboxSettings:
        """导出不可变的受控脚本沙箱与依赖构建配置快照。"""
        return ScriptSandboxSettings(
            image=self.SCRIPT_SANDBOX_IMAGE,
            storage_dir=self.SCRIPT_SANDBOX_STORAGE_DIR,
            memory_mib=self.SCRIPT_SANDBOX_MEMORY_MIB,
            cpus=self.SCRIPT_SANDBOX_CPUS,
            pids_limit=self.SCRIPT_SANDBOX_PIDS_LIMIT,
            tmpfs_mib=self.SCRIPT_SANDBOX_TMPFS_MIB,
            nofile_limit=self.SCRIPT_SANDBOX_NOFILE_LIMIT,
            execution_timeout_seconds=self.SCRIPT_EXECUTION_TIMEOUT_SECONDS,
            test_timeout_seconds=self.SCRIPT_TEST_TIMEOUT_SECONDS,
            dependency_allow_network=self.SCRIPT_DEPENDENCY_ALLOW_NETWORK,
            dependency_index_url=self.SCRIPT_DEPENDENCY_INDEX_URL,
            dependency_allowed_hosts=tuple(self.SCRIPT_DEPENDENCY_ALLOWED_HOSTS),
            dependency_wheelhouse=self.SCRIPT_DEPENDENCY_WHEELHOUSE,
            dependency_storage_dir=self.SCRIPT_DEPENDENCY_STORAGE_DIR,
            dependency_build_timeout_seconds=self.SCRIPT_DEPENDENCY_BUILD_TIMEOUT_SECONDS,
            package_proxy_file=self.SCRIPT_PACKAGE_PROXY_FILE,
            storage_max_bytes=self.TOOL_STORAGE_MAX_BYTES,
            storage_min_free_bytes=self.TOOL_STORAGE_MIN_FREE_BYTES,
            resource_grace_seconds=self.TOOL_RESOURCE_GRACE_SECONDS,
            resource_reconcile_seconds=self.TOOL_RESOURCE_RECONCILE_SECONDS,
        )

    def to_code_sandbox_settings(self) -> CodeSandboxSettings:
        return CodeSandboxSettings(
            enabled=self.CODE_SANDBOX_ENABLED,
            backend=self.SANDBOX_BACKEND,
            service_url=self.SANDBOX_SERVICE_URL,
            service_api_key=self.SANDBOX_SERVICE_API_KEY,
            image=self.CODE_SANDBOX_IMAGE,
            timeout_seconds=self.CODE_SANDBOX_TIMEOUT_SECONDS,
            memory_mib=self.CODE_SANDBOX_MEMORY_MIB,
            cpus=self.CODE_SANDBOX_CPUS,
            pids_limit=self.CODE_SANDBOX_PIDS_LIMIT,
            tmpfs_mib=self.CODE_SANDBOX_TMPFS_MIB,
            nofile_limit=self.CODE_SANDBOX_NOFILE_LIMIT,
            max_input_bytes=self.CODE_SANDBOX_MAX_INPUT_BYTES,
            idle_ttl_seconds=self.SANDBOX_IDLE_TTL_SECONDS,
            warm_pool_max_idle=self.SANDBOX_WARM_POOL_MAX_IDLE,
            enable_network_deny_policy=self.SANDBOX_NETWORK_DENY_DEFAULT,
            oci_runtime=self.SANDBOX_OCI_RUNTIME,
            storage_dir=self.SCRIPT_SANDBOX_STORAGE_DIR,
            dependency_storage_dir=self.SCRIPT_DEPENDENCY_STORAGE_DIR,
        )

    def to_mcp_settings(self) -> McpSettings:
        """导出不可变的 MCP 传输与安全策略配置快照。"""
        return McpSettings(
            tool_schema_mode=self.MCP_TOOL_SCHEMA_MODE,
            connect_timeout_seconds=self.MCP_CONNECT_TIMEOUT_SECONDS,
            discovery_timeout_seconds=self.MCP_DISCOVERY_TIMEOUT_SECONDS,
            call_timeout_seconds=self.MCP_CALL_TIMEOUT_SECONDS,
            discovery_max_tools=self.MCP_DISCOVERY_MAX_TOOLS,
            discovery_max_bytes=self.MCP_DISCOVERY_MAX_BYTES,
            force_approval=self.MCP_FORCE_APPROVAL,
            response_max_bytes=self.MCP_RESPONSE_MAX_BYTES,
            result_max_bytes=self.MCP_RESULT_MAX_BYTES,
            result_preview_bytes=self.MCP_RESULT_PREVIEW_BYTES,
            session_idle_seconds=self.MCP_SESSION_IDLE_SECONDS,
            session_max_seconds=self.MCP_SESSION_MAX_SECONDS,
            session_max_per_run=self.MCP_SESSION_MAX_PER_RUN,
            session_max_per_worker=self.MCP_SESSION_MAX_PER_WORKER,
            stdio_profiles={k: dict(v) for k, v in self.MCP_STDIO_PROFILES.items()},
            session_allow_all=self.MCP_SESSION_ALLOW_ALL,
            allow_private_networks=self.MCP_ALLOW_PRIVATE_NETWORKS,
            allowed_private_cidrs=tuple(self.MCP_ALLOWED_PRIVATE_CIDRS),
            trusted_read_endpoints=tuple(self.MCP_TRUSTED_READ_ENDPOINTS),
            secret_key=self.SECRET_KEY,
            sandbox_storage_dir=self.SCRIPT_SANDBOX_STORAGE_DIR,
            dependency_storage_dir=self.SCRIPT_DEPENDENCY_STORAGE_DIR,
        )

    def to_knowledge_settings(self) -> KnowledgeSettings:
        """导出不可变的知识库与记忆嵌入配置快照。"""
        return KnowledgeSettings(
            vector_backend=self.KNOWLEDGE_VECTOR_BACKEND,
            search_timeout_seconds=self.KNOWLEDGE_SEARCH_TIMEOUT_SECONDS,
            embedding_timeout_seconds=self.KNOWLEDGE_EMBEDDING_TIMEOUT_SECONDS,
            pdf_ocr_enabled=self.KNOWLEDGE_PDF_OCR_ENABLED,
            pdf_ocr_command=self.KNOWLEDGE_PDF_OCR_COMMAND,
            pdf_ocr_languages=self.KNOWLEDGE_PDF_OCR_LANGUAGES,
            pdf_ocr_min_confidence=self.KNOWLEDGE_PDF_OCR_MIN_CONFIDENCE,
            pdf_ocr_max_pages=self.KNOWLEDGE_PDF_OCR_MAX_PAGES,
            pdf_ocr_dpi=self.KNOWLEDGE_PDF_OCR_DPI,
            memory_embedding_model_id=self.MEMORY_EMBEDDING_MODEL_ID,
        )

    def to_workspace_settings(self) -> WorkspaceSettings:
        """导出不可变的工作区协作配置快照。"""
        return WorkspaceSettings(
            dispatch_enabled=self.WORKSPACE_CHAT_DISPATCH_ENABLED,
            followup_enabled=self.WORKSPACE_CHAT_FOLLOWUP_ENABLED,
            deleted_retention_days=self.WORKSPACE_DELETED_RETENTION_DAYS,
            default_max_output_tokens=self.AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
            code_sandbox_enabled=self.CODE_SANDBOX_ENABLED,
        )

    def to_run_runtime_settings(self) -> RunRuntimeSettings:
        """导出不可变的运行期控制与并发配置快照。"""
        return RunRuntimeSettings(
            recursion_limit=self.RUNTIME_RECURSION_LIMIT,
            stream_flush_interval_ms=self.RUN_STREAM_FLUSH_INTERVAL_MS,
            stream_flush_max_chars=self.RUN_STREAM_FLUSH_MAX_CHARS,
            redis_enabled=self.REDIS_ENABLED,
            secret_key=self.SECRET_KEY,
            agent_default_model_timeout_seconds=self.AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
            agent_max_model_timeout_seconds=self.AGENT_MAX_MODEL_TIMEOUT_SECONDS,
            agent_default_tool_timeout_seconds=self.AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
            agent_max_tool_timeout_seconds=self.AGENT_MAX_TOOL_TIMEOUT_SECONDS,
            agent_default_max_output_tokens=self.AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
            model_retry_max_attempts=self.AGENT_MODEL_CONNECTION_MAX_RETRIES,
            model_retry_delay_seconds=self.AGENT_MODEL_CONNECTION_RETRY_DELAY_SECONDS,
            tool_call_global_limit=self.TOOL_CALL_GLOBAL_LIMIT,
            tool_call_user_limit=self.TOOL_CALL_USER_LIMIT,
            tool_call_run_limit=self.TOOL_CALL_RUN_LIMIT,
            tool_preparation_global_limit=self.TOOL_PREPARATION_GLOBAL_LIMIT,
            tool_preparation_user_limit=self.TOOL_PREPARATION_USER_LIMIT,
            script_result_max_bytes=self.SCRIPT_RESULT_MAX_BYTES,
            script_result_preview_bytes=self.SCRIPT_RESULT_PREVIEW_BYTES,
            tool_result_cache_enabled=self.TOOL_RESULT_CACHE_ENABLED,
            tool_result_cache_key=self.TOOL_RESULT_CACHE_KEY.get_secret_value(),
            tool_result_cache_ttl_seconds=self.TOOL_RESULT_CACHE_TTL_SECONDS,
            checkpoint_backend=self.CHECKPOINT_BACKEND,
            checkpoint_postgres_dsn=self.CHECKPOINT_POSTGRES_DSN,
            checkpoint_sqlite_path=self.CHECKPOINT_SQLITE_PATH,
        )

    def to_app_settings(self) -> AppSettings:
        """导出聚合全领域快照的不可变配置对象。"""
        return AppSettings(
            run=self.to_run_runtime_settings(),
            artifact=self.to_artifact_settings(),
            script_sandbox=self.to_script_sandbox_settings(),
            code_sandbox=self.to_code_sandbox_settings(),
            mcp=self.to_mcp_settings(),
            knowledge=self.to_knowledge_settings(),
            workspace=self.to_workspace_settings(),
        )


@lru_cache
def get_config(env: Optional[str] = None) -> BaseConfig:
    """按环境和本地覆盖文件加载并缓存应用配置。"""
    fast_api_env = normalize_env(env or os.getenv("FAST_API_ENV", DEFAULT_ENV))
    env_files = resolve_env_files(fast_api_env)
    logger.info(f"加载配置: env={fast_api_env}, files={[str(p) for p in env_files]}")
    conf = BaseConfig(_env_file=[str(p) for p in env_files])
    if conf.ENV_NAME != fast_api_env:
        logger.warning(f"ENV 不一致：FAST_API_ENV={fast_api_env}, 配置 ENV={conf.ENV_NAME}")
    return conf


if __name__ == "__main__":
    dev_config = get_config("development")
    print(dev_config.model_dump())
    print(dev_config.APP_NAME)
    print(dev_config.MYSQL_HOSTNAME)

    pro_config = get_config("production")
    print(pro_config.model_dump())
