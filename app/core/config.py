import os
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import List, Optional

from loguru import logger
from pydantic import Field, field_validator, model_validator
from urllib.parse import quote_plus
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.enums.tool import ToolSchemaMode
from app.core.settings import (
    AppSettings,
    ArtifactStorageSettings,
    AutomationSettings,
    CodeSandboxSettings,
    McpSettings,
    ObservabilitySettings,
    RunRuntimeSettings,
    ScriptSandboxSettings,
    WorkerSettings,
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
    DOCS_VERSION: str = "2.0.0"
    DOCS_OPENAPI_URL: str = "/api/v2/openapi.json"
    DOCS_ENABLE: bool = True

    APP_NAME: str = "yangyuexiong"
    ENV: str = "development"
    DB_BACKEND: str = "sqlite"
    SECRET_KEY: str = "change-me"
    CREDENTIAL_ENCRYPTION_KEY: str = ""
    DEBUG: bool = True
    RUN_HOST: str = "0.0.0.0"
    RUN_PORT: int = 8000

    ALLOW_ORIGINS: list[str] = ["*"]
    ALLOW_CREDENTIALS: bool = False
    ALLOW_METHODS: list[str] = ["GET", "POST", "OPTIONS", "HEAD"]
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

    DB_POOL_SIZE: int = Field(default=10, ge=1, le=200, description="非 SQLite 异步数据库连接池常驻大小", examples=[10])
    DB_MAX_OVERFLOW: int = Field(default=20, ge=0, le=200, description="非 SQLite 异步数据库连接池最大溢出连接数", examples=[20])

    SENSITIVE_HEADERS: str = "authorization,cookie,set-cookie,x-api-key,x-webhook-secret,x-webhook-signature"

    SQLITE_DATABASE: str = "y_point.db"
    CHECKPOINT_BACKEND: str = "sqlite"
    CHECKPOINT_POSTGRES_DSN: str = ""
    CHECKPOINT_SQLITE_PATH: Path = BASE_DIR / ".run-private" / "checkpoints.sqlite"
    CHECKPOINT_POOL_MAX_SIZE: int = Field(default=0, ge=0, le=100, description="共享 Checkpointer 连接池上限，0 表示按运行并发自动推导", examples=[0, 12])
    RUNTIME_RECURSION_LIMIT: int = Field(default=9999, ge=1, description="每次运行或恢复的 LangGraph 最大图步数，非时间限制", examples=[9999])

    ARTIFACT_STORAGE_DIR: str = ".run-private/artifacts"
    ARTIFACT_RETENTION_DAYS: int = 30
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

    WORKER_LOG_FILE: str = ".logs/worker.log"
    WORKER_LOG_MAX_BYTES: int = Field(default=50 * 1024 * 1024, gt=0, description="worker 日志文件容量上限，单位字节", examples=[52428800])
    WORKER_LOG_STDOUT: bool = Field(default=False, description="容器部署直接输出标准流，由容器日志驱动控制容量", examples=[True])
    WORKER_HEALTH_FILE: str = Field(default="", description="当前 worker 心跳标识文件，留空不写入，容器探针逐进程核对", examples=["/tmp/y-point-worker-id"])
    WORKER_RUN_CONCURRENCY: int = Field(default=10, ge=1, description="单个 Worker 同时执行的对话运行上限", examples=[4, 1])
    WORKER_EVAL_CONCURRENCY: int = Field(default=2, ge=1, le=16, description="单个 Worker 异步评测作业并发上限", examples=[2])
    WORKER_DRAIN_SECONDS: int = Field(default=60, ge=1, le=600, description="Worker 收到停机信号后等待存量任务自然排空的秒数", examples=[60])
    WORKER_LEASE_SECONDS: int = Field(default=30, ge=10, le=300, description="单个运行租约有效期（秒）", examples=[30])
    WORKER_LEASE_RENEW_SECONDS: float = Field(default=10.0, gt=0, description="Worker 集中批量续租周期（秒）", examples=[10.0])
    WORKER_MAINTENANCE_LEASE_SECONDS: int = Field(default=30, ge=10, le=300, description="集群运维选主分布式租约 TTL（秒）", examples=[30])
    MAX_PARALLEL_SUBAGENTS: int = Field(default=4, ge=1, le=32, description="单轮多 Agent 委派允许并发执行的子运行上限", examples=[4, 8])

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

    SCRIPT_SANDBOX_IMAGE: str = "y-point-script-sandbox:1"
    SCRIPT_EXECUTION_TIMEOUT_SECONDS: int = Field(default=30, gt=0, description="单次正式脚本执行时限", examples=[120])
    SCRIPT_TEST_TIMEOUT_SECONDS: int = Field(default=10, gt=0, description="脚本工具试运行时限", examples=[30])
    SCRIPT_SANDBOX_STORAGE_DIR: str = Field(
        default=".run-private/tool-sandbox",
        min_length=1,
        description="沙箱临时工作目录（用于本地 bwrap 与技能包缓存）",
        examples=["/srv/y-point/data/tool-sandbox"],
    )

    SCRIPT_SANDBOX_MEMORY_MIB: int = Field(default=128, ge=32, le=4096, description="单个脚本容器内存上限 MiB", examples=[256])
    SCRIPT_SANDBOX_CPUS: float = Field(default=1, gt=0, le=4, description="单个脚本容器 CPU 配额", examples=[1])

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
    CODE_SANDBOX_MAX_INPUT_BYTES: int = Field(default=50 * 1024 * 1024, ge=1024 * 1024, le=200 * 1024 * 1024, description="单次挂载到 /input 的文件总字节上限")

    MCP_TOOL_SCHEMA_MODE: ToolSchemaMode = Field(
        default=ToolSchemaMode.STATIC,
        description="MCP Schema 加载模式：static 全量，dynamic 搜索后按需加载",
        examples=["static", "dynamic"],
    )
    MCP_CONNECT_TIMEOUT_SECONDS: int = Field(default=10, gt=0, description="MCP HTTP 建连、写入及连接池等待超时秒数", examples=[10])
    MCP_DISCOVERY_TIMEOUT_SECONDS: int = Field(default=15, gt=0, description="单次 MCP 发现总时限，含握手及分页", examples=[15])
    MCP_CALL_TIMEOUT_SECONDS: int = Field(default=120, gt=0, description="单次正式 MCP 调用时限，含连接、握手及执行", examples=[300])
    MCP_DISCOVERY_MAX_TOOLS: int = Field(default=128, ge=1, le=1024, description="MCP 发现工具数量上限", examples=[128])
    MCP_DISCOVERY_MAX_BYTES: int = Field(default=256 * 1024, ge=1024, le=1024 * 1024, description="MCP 发现结果总字节上限", examples=[262144])
    MCP_FORCE_APPROVAL: bool = Field(default=False, description="部署强制所有 MCP 调用审批，不允许连接或工具覆盖", examples=[False])
    MCP_RESULT_MAX_BYTES: int = Field(default=8 * 1024 * 1024, ge=1024, le=10 * 1024 * 1024, description="MCP 解码后单次响应序列化预算", examples=[8388608])
    MCP_RESULT_PREVIEW_BYTES: int = Field(default=32768, ge=1024, le=65536, description="MCP 模型可见预览正文预算，不包含有界元数据", examples=[32768])
    MCP_RESULT_MAX_PER_RUN: int = Field(default=20, ge=1, le=100, description="单 Run 可保存的 MCP 与脚本大结果总数（沿用原配置键）", examples=[20])
    SCRIPT_RESULT_MAX_BYTES: int = Field(default=64 * 1024, ge=1024, le=256 * 1024, description="脚本 JSON 序列化后的留存预算", examples=[65536])
    SCRIPT_RESULT_PREVIEW_BYTES: int = Field(default=32768, ge=1024, le=65536, description="脚本模型可见预览正文预算", examples=[32768])
    MCP_SESSION_IDLE_SECONDS: int = Field(default=300, ge=5, le=3600, description="Run MCP 会话空闲时限，不包含人工审批等待")
    MCP_SESSION_MAX_SECONDS: int = Field(default=3600, ge=10, le=86400, description="Run MCP 会话累计有效存活时限，不包含人工审批等待")
    MCP_SESSION_MAX_PER_RUN: int = Field(default=8, ge=1, le=64, description="单 Run 同时拥有的 MCP 会话上限")
    MCP_SESSION_MAX_PER_WORKER: int = Field(default=64, ge=1, le=1024, description="单 Worker MCP 会话资源上限")
    MCP_SESSION_ALLOW_ALL: bool = Field(default=True, description="允许用户在审批时授权本会话当前已选 MCP 工具集合", examples=[True])

    TOOL_CALL_GLOBAL_LIMIT: int = Field(default=16, ge=1, le=1024, description="全部进程的工具调用并发上限", examples=[16])
    TOOL_CALL_USER_LIMIT: int = Field(default=4, ge=1, le=1024, description="单用户工具调用并发上限", examples=[4])
    TOOL_CALL_RUN_LIMIT: int = Field(default=2, ge=1, le=128, description="单 Run 工具调用并发上限", examples=[2])
    TOOL_RESOURCE_RECONCILE_SECONDS: int = Field(default=60, ge=1, description="工具资源核对间隔秒数", examples=[60])
    TOOL_RESOURCE_GRACE_SECONDS: int = Field(default=300, ge=30, description="过期资源清理宽限秒数", examples=[300])

    STREAM_COOKIE_SECURE: bool | None = Field(default=None, description="SSE 票据 Cookie 是否仅通过 HTTPS 发送；未配置时由应用环境决定")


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

    AUTOMATION_MAX_PER_USER: int = Field(default=20, ge=1, le=500, description="单用户最多创建的未删除自动化数量上限", examples=[20])
    AUTOMATION_MIN_INTERVAL_SECONDS: int = Field(default=300, ge=60, le=86400, description="周期 Cron 与固定间隔自动化的最短触发间隔秒数", examples=[300])
    AUTOMATION_DISPATCH_POLL_SECONDS: float = Field(default=5.0, ge=1.0, le=60.0, description="Worker 集群 Leader 扫描到期自动化的周期秒数", examples=[5.0])
    AUTOMATION_MISFIRE_GRACE_SECONDS: int = Field(default=300, ge=30, le=86400, description="周期自动化停机补跑宽限窗口秒数", examples=[300])
    AUTOMATION_ONCE_MISFIRE_GRACE_SECONDS: int = Field(default=86400, ge=60, le=604800, description="一次性定时自动化停机补跑宽限窗口秒数", examples=[86400])
    AUTOMATION_MAX_CONSECUTIVE_FAILURES: int = Field(default=5, ge=1, le=50, description="自动化连续失败自动熔断暂停阈值", examples=[5])
    AUTOMATION_WEBHOOK_MAX_BODY_BYTES: int = Field(default=256 * 1024, ge=1024, le=4 * 1024 * 1024, description="Inbound Webhook 单次请求体字节上限", examples=[262144])
    AUTOMATION_WEBHOOK_MAX_PER_MINUTE: int = Field(default=10, ge=1, le=600, description="单条 Inbound Webhook 每分钟最大触发次数", examples=[10])
    AUTOMATION_WEBHOOK_REPLAY_WINDOW_SECONDS: int = Field(default=300, ge=30, le=3600, description="HMAC-SHA256 签名时间戳防重放窗口秒数", examples=[300])
    AUTOMATION_MAX_CONCURRENT_RUNS: int = Field(default=3, ge=1, le=32, description="fresh 模式下单条自动化允许的最大并行运行数", examples=[3])
    AUTOMATION_DISPATCH_RETENTION_DAYS: int = Field(default=90, ge=1, le=3650, description="自动化触发审计记录保留天数", examples=[90])

    OBSERVABILITY_ENABLED: bool = Field(default=True, description="是否启用智能体运行 Span 可观测性采集", examples=[True])
    OBSERVABILITY_RETENTION_DAYS: int = Field(default=90, ge=1, le=3650, description="运行追踪 Span 记录保留天数", examples=[90])
    OBSERVABILITY_OTLP_ENDPOINT: str = Field(default="", description="可选 OTLP/HTTP 追踪导出端点 URL，留空则仅落库", examples=[""])
    OBSERVABILITY_OTLP_HEADERS: str = Field(default="", description="可选 OTLP/HTTP 请求头（逗号分隔 key=value）", examples=[""])
    OBSERVABILITY_OTLP_SERVICE_NAME: str = Field(default="y-point", min_length=1, description="OTLP 上报服务名称", examples=["y-point"])
    OBSERVABILITY_OTLP_CAPTURE_CONTENT: bool = Field(default=False, description="是否允许在 OTLP Span 中附带脱敏正文内容", examples=[False])
    OBSERVABILITY_OTLP_TIMEOUT_SECONDS: int = Field(default=10, ge=1, le=120, description="OTLP/HTTP 导出超时秒数", examples=[10])

    @field_validator("AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", mode="before")
    @classmethod
    def normalize_optional_model_timeout(cls, value):
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def validate_runtime_defaults(self) -> "BaseConfig":
        for name in ("MODEL_TIMEOUT_SECONDS", "TOOL_TIMEOUT_SECONDS", "MAX_OUTPUT_TOKENS"):
            maximum = "AGENT_MAX_OUTPUT_TOKENS" if name == "MAX_OUTPUT_TOKENS" else f"AGENT_MAX_{name}"
            default = getattr(self, f"AGENT_DEFAULT_{name}")
            if default is not None and default > getattr(self, maximum):
                raise ValueError(f"AGENT_DEFAULT_{name} 不能超过 {maximum}")
        if self.WORKER_LEASE_RENEW_SECONDS >= self.WORKER_LEASE_SECONDS / 2:
            raise ValueError("WORKER_LEASE_RENEW_SECONDS 必须小于 WORKER_LEASE_SECONDS 的一半")
        return self

    @property
    def ENV_NAME(self) -> str:
        return normalize_env(self.ENV)

    @property
    def IS_DEV(self) -> bool:
        return self.ENV_NAME == "development"

    @property
    def IS_TEST(self) -> bool:
        return self.ENV_NAME == "test"

    @property
    def IS_PROD(self) -> bool:
        return self.ENV_NAME == "production"

    @property
    def IS_STAGING(self) -> bool:
        return self.ENV_NAME == "staging"

    @property
    def stream_cookie_secure(self) -> bool:
        return self.STREAM_COOKIE_SECURE if self.STREAM_COOKIE_SECURE is not None else self.ENV_NAME not in {"development", "test"}

    @property
    def MASK_SENSITIVE_HEADERS(self) -> bool:
        return self.IS_PROD or self.IS_STAGING

    @property
    def redis_url(self) -> str:
        auth = f":{self.REDIS_PWD}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}?decode_responses={self.DECODE_RESPONSES}"

    @property
    def redis_transport_url(self) -> str:
        auth = f":{self.REDIS_PWD}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"

    @property
    def mysql_url(self) -> str:
        return "mysql://{}:{}@{}:{}/{}".format(
            self.MYSQL_USERNAME,
            quote_plus(self.MYSQL_PASSWORD),
            self.MYSQL_HOSTNAME,
            self.MYSQL_PORT,
            self.MYSQL_DATABASE,
        )

    @property
    def mysql_async_url(self) -> str:
        return "mysql+asyncmy://{}:{}@{}:{}/{}".format(
            self.MYSQL_USERNAME,
            quote_plus(self.MYSQL_PASSWORD),
            self.MYSQL_HOSTNAME,
            self.MYSQL_PORT,
            self.MYSQL_DATABASE,
        )

    @property
    def pg_url(self) -> str:
        return "postgres://{}:{}@{}:{}/{}".format(
            self.POSTGRESQL_USERNAME,
            quote_plus(self.POSTGRESQL_PASSWORD),
            self.POSTGRESQL_HOSTNAME,
            self.POSTGRESQL_PORT,
            self.POSTGRESQL_DATABASE,
        )

    @property
    def pg_async_url(self) -> str:
        return "postgresql+asyncpg://{}:{}@{}:{}/{}".format(
            self.POSTGRESQL_USERNAME,
            quote_plus(self.POSTGRESQL_PASSWORD),
            self.POSTGRESQL_HOSTNAME,
            self.POSTGRESQL_PORT,
            self.POSTGRESQL_DATABASE,
        )

    @property
    def sqlite_async_url(self) -> str:
        if self.SQLITE_DATABASE == ":memory:":
            return "sqlite+aiosqlite:///:memory:"
        path = Path(self.SQLITE_DATABASE).expanduser()
        if not path.is_absolute():
            path = BASE_DIR / path
        return f"sqlite+aiosqlite:///{path}"

    @property
    def database_url(self) -> str:

        backend = (self.DB_BACKEND or "mysql").lower()
        if backend == "mysql":
            return self.mysql_async_url
        if backend in {"postgres", "postgresql"}:
            return self.pg_async_url
        if backend == "sqlite":
            return self.sqlite_async_url
        raise ValueError(f"Unsupported DB_BACKEND: {self.DB_BACKEND}")

    def to_artifact_settings(self) -> ArtifactStorageSettings:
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
        return ScriptSandboxSettings(
            image=self.SCRIPT_SANDBOX_IMAGE,
            storage_dir=self.SCRIPT_SANDBOX_STORAGE_DIR,
            memory_mib=self.SCRIPT_SANDBOX_MEMORY_MIB,
            cpus=self.SCRIPT_SANDBOX_CPUS,
            execution_timeout_seconds=self.SCRIPT_EXECUTION_TIMEOUT_SECONDS,
            test_timeout_seconds=self.SCRIPT_TEST_TIMEOUT_SECONDS,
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
            max_input_bytes=self.CODE_SANDBOX_MAX_INPUT_BYTES,
            idle_ttl_seconds=self.SANDBOX_IDLE_TTL_SECONDS,
            warm_pool_max_idle=self.SANDBOX_WARM_POOL_MAX_IDLE,
            enable_network_deny_policy=self.SANDBOX_NETWORK_DENY_DEFAULT,
            storage_dir=self.SCRIPT_SANDBOX_STORAGE_DIR,
        )

    def to_mcp_settings(self) -> McpSettings:
        return McpSettings(
            tool_schema_mode=self.MCP_TOOL_SCHEMA_MODE,
            connect_timeout_seconds=self.MCP_CONNECT_TIMEOUT_SECONDS,
            discovery_timeout_seconds=self.MCP_DISCOVERY_TIMEOUT_SECONDS,
            call_timeout_seconds=self.MCP_CALL_TIMEOUT_SECONDS,
            discovery_max_tools=self.MCP_DISCOVERY_MAX_TOOLS,
            discovery_max_bytes=self.MCP_DISCOVERY_MAX_BYTES,
            force_approval=self.MCP_FORCE_APPROVAL,
            result_max_bytes=self.MCP_RESULT_MAX_BYTES,
            result_preview_bytes=self.MCP_RESULT_PREVIEW_BYTES,
            session_idle_seconds=self.MCP_SESSION_IDLE_SECONDS,
            session_max_seconds=self.MCP_SESSION_MAX_SECONDS,
            session_max_per_run=self.MCP_SESSION_MAX_PER_RUN,
            session_max_per_worker=self.MCP_SESSION_MAX_PER_WORKER,
            session_allow_all=self.MCP_SESSION_ALLOW_ALL,
            secret_key=self.SECRET_KEY,
        )

    def to_run_runtime_settings(self) -> RunRuntimeSettings:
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
            script_result_max_bytes=self.SCRIPT_RESULT_MAX_BYTES,
            script_result_preview_bytes=self.SCRIPT_RESULT_PREVIEW_BYTES,
            session_allow_all=self.MCP_SESSION_ALLOW_ALL,
            force_tool_approval=self.MCP_FORCE_APPROVAL,
            checkpoint_backend=self.CHECKPOINT_BACKEND,
            checkpoint_postgres_dsn=self.CHECKPOINT_POSTGRES_DSN,
            checkpoint_sqlite_path=self.CHECKPOINT_SQLITE_PATH,
            max_parallel_subagents=self.MAX_PARALLEL_SUBAGENTS,
        )

    def to_worker_settings(self) -> WorkerSettings:
        return WorkerSettings(
            run_concurrency=self.WORKER_RUN_CONCURRENCY,
            eval_concurrency=self.WORKER_EVAL_CONCURRENCY,
            drain_seconds=self.WORKER_DRAIN_SECONDS,
            lease_seconds=self.WORKER_LEASE_SECONDS,
            lease_renew_seconds=self.WORKER_LEASE_RENEW_SECONDS,
            maintenance_lease_seconds=self.WORKER_MAINTENANCE_LEASE_SECONDS,
            checkpoint_pool_max_size=self.CHECKPOINT_POOL_MAX_SIZE,
        )

    def to_automation_settings(self) -> AutomationSettings:
        return AutomationSettings(
            max_per_user=self.AUTOMATION_MAX_PER_USER,
            min_interval_seconds=self.AUTOMATION_MIN_INTERVAL_SECONDS,
            dispatch_poll_seconds=self.AUTOMATION_DISPATCH_POLL_SECONDS,
            misfire_grace_seconds=self.AUTOMATION_MISFIRE_GRACE_SECONDS,
            once_misfire_grace_seconds=self.AUTOMATION_ONCE_MISFIRE_GRACE_SECONDS,
            max_consecutive_failures=self.AUTOMATION_MAX_CONSECUTIVE_FAILURES,
            webhook_max_body_bytes=self.AUTOMATION_WEBHOOK_MAX_BODY_BYTES,
            webhook_max_per_minute=self.AUTOMATION_WEBHOOK_MAX_PER_MINUTE,
            webhook_replay_window_seconds=self.AUTOMATION_WEBHOOK_REPLAY_WINDOW_SECONDS,
            max_concurrent_runs=self.AUTOMATION_MAX_CONCURRENT_RUNS,
            dispatch_retention_days=self.AUTOMATION_DISPATCH_RETENTION_DAYS,
        )

    def to_observability_settings(self) -> ObservabilitySettings:
        return ObservabilitySettings(
            enabled=self.OBSERVABILITY_ENABLED,
            retention_days=self.OBSERVABILITY_RETENTION_DAYS,
            otlp_endpoint=self.OBSERVABILITY_OTLP_ENDPOINT,
            otlp_headers=self.OBSERVABILITY_OTLP_HEADERS,
            otlp_service_name=self.OBSERVABILITY_OTLP_SERVICE_NAME,
            otlp_capture_content=self.OBSERVABILITY_OTLP_CAPTURE_CONTENT,
            otlp_timeout_seconds=self.OBSERVABILITY_OTLP_TIMEOUT_SECONDS,
        )

    def to_app_settings(self) -> AppSettings:
        return AppSettings(
            run=self.to_run_runtime_settings(),
            artifact=self.to_artifact_settings(),
            script_sandbox=self.to_script_sandbox_settings(),
            code_sandbox=self.to_code_sandbox_settings(),
            mcp=self.to_mcp_settings(),
            worker=self.to_worker_settings(),
            automation=self.to_automation_settings(),
            observability=self.to_observability_settings(),
        )


@lru_cache
def get_config(env: Optional[str] = None) -> BaseConfig:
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
