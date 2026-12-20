import os
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import List, Optional

from loguru import logger
from pydantic import AliasChoices, Field, field_validator, model_validator
from urllib.parse import quote_plus
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.enums.tool import ToolSchemaMode
from app.core.settings import (
    AppSettings,
    ArtifactStorageSettings,
    AutomationSettings,
    CodeSandboxSettings,
    McpSettings,
    MemorySettings,
    RunRuntimeSettings,
    TelemetrySettings,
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
_VALID_ENVS = frozenset(item.value for item in Environment)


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


def resolve_env_files(env_name: Optional[str] = None) -> List[Path]:
    """按 12-Factor 规则解析环境文件：优先显式 ENV_FILE，其次仓库根目录 .env，不存在则使用纯环境变量与默认值。"""
    if env_name is not None:
        normalized = normalize_env(env_name)
        if normalized not in _VALID_ENVS:
            raise ValueError(f"Unsupported ENV: {env_name}")

    explicit = os.getenv(ENV_FILE_ENV_VAR)
    if explicit:
        explicit_path = Path(explicit)
        if not explicit_path.is_absolute():
            explicit_path = BASE_DIR / explicit_path
        if explicit_path.exists():
            return [explicit_path]
        raise FileNotFoundError(f"{ENV_FILE_ENV_VAR} 指定的文件不存在: {explicit_path}")

    base_env = BASE_DIR / ".env"
    if base_env.exists():
        return [base_env]
    return []


BASE_SETTINGS_CONFIG = SettingsConfigDict(env_file_encoding="utf-8", case_sensitive=False, extra="ignore")


class BaseConfig(BaseSettings):
    model_config = BASE_SETTINGS_CONFIG

    DOCS_TITLE: str = "y-point"
    DOCS_DESCRIPTION: str = "Y-Point Agent 后端 API"
    DOCS_SUMMARY: str = "Y-Point Pydantic AI Agent 后端服务"
    DOCS_VERSION: str = "2.0.0"
    DOCS_OPENAPI_URL: str = "/api/v2/openapi.json"
    DOCS_ENABLE: bool = True

    APP_NAME: str = "y-point"
    ENV: str = "development"
    DB_BACKEND: str = "postgresql"
    SECRET_KEY: str = "change-me"
    CREDENTIAL_ENCRYPTION_KEY: str = ""
    DEBUG: bool = True
    RUN_HOST: str = "0.0.0.0"
    RUN_PORT: int = 8000

    ALLOW_ORIGINS: list[str] = ["*"]
    ALLOW_CREDENTIALS: bool = False
    ALLOW_METHODS: list[str] = ["GET", "POST", "OPTIONS", "HEAD"]
    ALLOW_HEADERS: list[str] = ["*"]

    POSTGRESQL_HOSTNAME: str = "127.0.0.1"
    POSTGRESQL_USERNAME: str = Field(default="postgres", validation_alias=AliasChoices("POSTGRESQL_USERNAME", "POSTGRES_USER"))
    POSTGRESQL_PASSWORD: str = Field(default="password", validation_alias=AliasChoices("POSTGRESQL_PASSWORD", "POSTGRES_PASSWORD"))
    POSTGRESQL_PORT: int = 5432
    POSTGRESQL_DATABASE: str = Field(default="y_point", validation_alias=AliasChoices("POSTGRESQL_DATABASE", "POSTGRES_DB"))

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
    RUNTIME_RECURSION_LIMIT: int = Field(default=9999, ge=1, description="每次运行或恢复的最大步数上限，非时间限制", examples=[9999])

    ARTIFACT_RETENTION_DAYS: int = 30
    ARTIFACT_OWNER_MAX_BYTES: int = 10 * 1024 * 1024 * 1024
    ARTIFACT_OWNER_MAX_FILES: int = 5000
    ARTIFACT_S3_BUCKET: str = "y-point"
    ARTIFACT_S3_PREFIX: str = "y-point/artifacts/"
    ARTIFACT_S3_ENDPOINT_URL: str = "http://127.0.0.1:9000"
    ARTIFACT_S3_PUBLIC_ENDPOINT_URL: str = Field(
        default="",
        description="浏览器直传 S3 预签名 URL 使用的外部可达端点地址，留空时回退请求来源或内部 S3 端点",
        examples=["https://s3.example.com", ""],
    )
    ARTIFACT_S3_REGION: str = "us-east-1"
    ARTIFACT_S3_ACCESS_KEY_ID: str = "rustfsadmin"
    ARTIFACT_S3_SECRET_ACCESS_KEY: str = "rustfsadmin"
    ARTIFACT_UPLOAD_MAX_BYTES: int = Field(default=100 * 1024 * 1024, gt=0, description="单个对话上传文件字节上限", examples=[104857600])
    ARTIFACT_IMAGE_UPLOAD_MAX_BYTES: int = Field(default=20 * 1024 * 1024, gt=0, description="单个对话上传图片文件字节上限", examples=[20971520])
    ARTIFACT_GENERATED_MAX_BYTES: int = Field(
        default=100 * 1024 * 1024,
        gt=0,
        description="单个生成交付物文件字节上限（始终不低于上传上限）",
        examples=[104857600],
    )
    ATTACHMENT_CONTEXT_MAX_BYTES: int = Field(default=20 * 1024 * 1024, gt=0, description="本轮附件提取文本及元数据的 UTF-8 字节上限", examples=[20971520])
    ARTIFACT_UPLOAD_PRESIGN_TTL_SECONDS: int = Field(default=900, gt=0, description="S3 预签名直传 URL 有效期秒数", examples=[900])

    WORKER_LOG_FILE: str = ".logs/worker.log"
    WORKER_LOG_MAX_BYTES: int = Field(default=50 * 1024 * 1024, gt=0, description="worker 日志文件容量上限，单位字节", examples=[52428800])
    WORKER_LOG_STDOUT: bool = Field(default=False, description="容器部署直接输出标准流，由容器日志驱动控制容量", examples=[True])
    WORKER_HEALTH_FILE: str = Field(
        default="",
        description="当前 worker 健康标识文件显式覆盖路径（留空时若配置 WORKER_RUNTIME_DIR 则按实例自动隔离生成）",
        examples=["/tmp/yp-worker-runtime/instance-worker-1/health.json"],
    )
    WORKER_RUNTIME_DIR: str = Field(
        default="",
        description="Worker 实例级隔离运行目录根路径（每个副本独立创建 instance-<id>/health.json、ready 与 tmp 命名空间）",
        examples=["/tmp/yp-worker-runtime"],
    )
    WORKER_INSTANCE_ID: str = Field(
        default="",
        description="Worker 实例稳定身份标识（留空时依次取 HOSTNAME 或随机 UUID，用于隔离健康文件与清理命名空间）",
        examples=["worker-replica-1"],
    )
    WORKER_RUN_CONCURRENCY: int = Field(default=10, ge=1, description="单个 Worker 同时执行的对话运行上限", examples=[4, 1])
    WORKER_DRAIN_SECONDS: int = Field(default=75, ge=1, le=600, description="Worker 收到停机信号后等待存量任务自然排空的秒数", examples=[75])
    WORKER_HEARTBEAT_SECONDS: float = Field(
        default=5.0, gt=0.0, le=60.0, description="独立控制面心跳线程刷新 yp_run_worker_heartbeat 的固定节拍秒数", examples=[5.0]
    )
    WORKER_STALE_SECONDS: int = Field(default=45, ge=15, le=600, description="判定 Worker 实例失联的唯一阈值秒数", examples=[45])
    WORKER_MAX_LOOP_LAG_SECONDS: float = Field(
        default=180.0, ge=15.0, le=600.0, description="主事件循环自检探针判定彻底死锁并停止代发存活心跳的兜底阈值秒数", examples=[180.0]
    )
    WORKER_CONTROL_POOL_TIMEOUT_SECONDS: float = Field(default=5.0, gt=0.0, le=30.0, description="控制面独立微型数据库连接池获取连接超时秒数", examples=[5.0])
    WORKER_CANCEL_GRACE_SECONDS: int = Field(default=30, ge=5, le=300, description="进入 cancel_requested 后的有界优雅清理宽限秒数", examples=[30])
    WORKER_CANCEL_POLL_SECONDS: float = Field(default=10.0, gt=0.0, le=60.0, description="Redis 控制流丢包兜底的本地在跑任务只读状态轮询秒数", examples=[10.0])
    WORKER_MAX_RECOVERY_ATTEMPTS: int = Field(
        default=3, ge=0, le=10, description="单个 Run 因 Worker 失联允许从最新闭合步骤快照自动回退 QUEUED 续跑的最大次数", examples=[3]
    )
    WORKER_FALLBACK_LEASE_SECONDS: int = Field(default=300, ge=30, le=3600, description="仅在 worker_id 为空的直调模式下生效的兜底租约秒数", examples=[300])
    WORKER_JOB_LEASE_SECONDS: int = Field(default=120, ge=15, le=1800, description="兄弟后台短作业统一认领租约秒数", examples=[120])
    WORKER_LEASE_SECONDS: int = Field(default=30, ge=10, le=300, description="向后兼容保留的旧版运行租约参数（秒）", examples=[30])
    WORKER_LEASE_RENEW_SECONDS: float = Field(default=10.0, gt=0, description="向后兼容保留的旧版续租周期参数（秒）", examples=[10.0])
    WORKER_MAINTENANCE_LEASE_SECONDS: int = Field(default=45, ge=10, le=300, description="集群运维选主分布式租约 TTL（秒）", examples=[45])
    WORKER_SNAPSHOT_RETENTION_DAYS: int = Field(default=7, ge=0, le=3650, description="终态运行中间步骤快照与孤儿消息分块保留天数", examples=[7])
    WORKER_SNAPSHOT_ARCHIVE_TO_S3: bool = Field(default=False, description="清理中间步骤快照前是否将轨迹 gzip 归档至 S3", examples=[False])
    MAX_PARALLEL_SUBAGENTS: int = Field(default=4, ge=1, le=32, description="单轮多 Agent 委派允许并发执行的子运行上限", examples=[4, 8])
    MAX_SUBAGENTS_PER_WAVE: int = Field(default=4, ge=1, le=16, description="delegate_to_agent 单次调用允许扇出的子任务硬上限", examples=[4])
    MAX_MAP_ITEMS_PER_CALL: int = Field(
        default=24, ge=1, le=64, description="map_subagents 单次批处理条目硬上限（服务端自动按并发槽位滑动窗口流控）", examples=[24]
    )
    MAX_SUBAGENTS_PER_TURN: int = Field(default=24, ge=1, le=128, description="单个顶层主 Run 跨波次累计允许派生的子代理总数上限", examples=[24])
    MAX_SUBAGENTS_PER_SESSION_WINDOW: int = Field(default=48, ge=1, le=256, description="单次人类用户轮次窗口同会话累计子代理配额上限", examples=[48])
    MAX_DELEGATION_DEPTH: int = Field(
        default=2,
        ge=1,
        le=5,
        description="任务监督树允许的最大子代理嵌套委派深度（1 表示仅主控可委派；默认 2 允许获授委派能力的子代理继续向下委派一级）",
        examples=[2],
    )
    UNKNOWN_MODEL_CONTEXT_WINDOW: int = Field(
        default=32768,
        ge=2048,
        le=2_000_000,
        description="模型未显式声明且探测/标准目录均未知时的全系统统一保守上下文窗口基线（Token 数）",
        examples=[32768],
    )
    RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS: int | None = Field(
        default=None,
        ge=1,
        le=100_000,
        description="兼容旧部署的可选根任务累计动作上限；留空表示默认不设累计动作硬上限（优先级低于 RUN_ROOT_MAX_TOTAL_ACTIONS）",
        examples=[None, 500],
    )
    RUN_ROOT_MAX_TOTAL_ACTIONS: int | None = Field(
        default=None,
        ge=1,
        le=100_000,
        description="根任务跨子代理与跨重试累计工具/子代理动作预算上限；留空表示不设累计动作上限",
        examples=[None, 200],
    )
    RUN_ROOT_MAX_MODEL_CALLS: int | None = Field(
        default=None,
        ge=1,
        le=100_000,
        description="根任务跨子代理与跨重试累计模型调用次数上限；留空表示不设根级模型调用次数封顶",
        examples=[64, None],
    )
    RUN_ROOT_MAX_TOTAL_TOKENS: int | None = Field(
        default=None,
        ge=1,
        le=100_000_000,
        description="根任务跨子代理与跨重试累计 Token 消耗上限；留空表示不设根级 Token 封顶",
        examples=[500000, None],
    )
    RUN_MAX_PENDING_UNKNOWN_MODEL_OPS: int = Field(
        default=256,
        ge=1,
        le=100_000,
        description="根任务允许积压的待结清 UNKNOWN 模型调用笔数上限，触达后触发请求前背压拒绝新预留",
        examples=[256, 1024],
    )
    STAGNATION_WINDOW_STEPS: int = Field(default=4, ge=2, le=50, description="语义停滞检测首次滑窗步数阈值", examples=[4])
    STAGNATION_STRIKE2_WINDOW_STEPS: int = Field(default=3, ge=2, le=50, description="语义停滞二次触发滑窗步数阈值", examples=[3])
    STAGNATION_ERROR_COLLISION_THRESHOLD: int = Field(default=3, ge=2, le=20, description="语义停滞同类错误连续碰撞次数阈值", examples=[3])
    STAGNATION_MIN_WINDOW_TOKENS: int = Field(default=200, ge=0, le=100_000, description="语义停滞零进展滑窗最低 Token 消耗门槛", examples=[200])

    AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS: int | None = Field(
        default=None, gt=0, description="新建 Agent 或独立 Run 的默认单次模型超时秒数，空值不设置平台倒计时", examples=[300, None]
    )
    AGENT_MAX_MODEL_TIMEOUT_SECONDS: int = Field(default=3600, gt=0, description="允许设置的单次模型或供应商请求超时秒数上限", examples=[3600])
    AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS: int = Field(default=120, gt=0, description="新建 Agent 或独立 Run 的默认单次工具超时秒数", examples=[120])
    AGENT_MAX_TOOL_TIMEOUT_SECONDS: int = Field(default=3600, gt=0, description="允许设置的单次工具超时秒数上限，具体工具可有更严限制", examples=[3600])
    AGENT_DEFAULT_MAX_OUTPUT_TOKENS: int | None = Field(
        default=None,
        gt=0,
        description="新建 Agent 或独立 Run 默认单次模型输出 Token 上限；空值表示遵循模型原生最大输出",
        examples=[None, 8192],
    )
    AGENT_MAX_OUTPUT_TOKENS: int = Field(default=65536, gt=0, description="允许设置的单次输出 Token 上限", examples=[65536])
    AGENT_MODEL_CONNECTION_MAX_RETRIES: int = Field(default=1, ge=0, le=3, description="模型返回数据前短暂故障的最多重试次数，0 为禁用", examples=[1])
    AGENT_MODEL_CONNECTION_RETRY_DELAY_SECONDS: float = Field(
        default=1,
        ge=0,
        le=30,
        description="模型短暂故障的指数退避基准秒数，计入原单次模型时限",
        examples=[1],
    )

    SANDBOX_STORAGE_DIR: str = Field(
        default=".run-private/tool-sandbox",
        min_length=1,
        description="沙箱临时工作目录（用于本地 bwrap 与技能包缓存）",
        examples=["/var/cache/y-point-sandbox"],
    )
    SANDBOX_SKILL_CACHE_VOLUME: str = Field(
        default="",
        description="OpenSandbox 共享只读 Skill CAS 缓存卷名（Docker Named Volume / K8s PVC claimName）",
        examples=["y-point-skill-cache"],
    )
    SANDBOX_WORKSPACE_VOLUME: str = Field(
        default="",
        description="OpenSandbox 会话持久化工作区卷名（Docker Named Volume / K8s PVC claimName）",
        examples=["y-point-workspaces"],
    )
    SANDBOX_WORKSPACE_DIR: str = Field(
        default="",
        description="Worker/API 容器内对应的持久化工作区卷挂载目录，与 SANDBOX_WORKSPACE_VOLUME 配对启用零 tar 持久化工作区",
        examples=["/var/lib/y-point-workspaces"],
    )
    SANDBOX_WORKSPACE_MAX_BYTES: int = Field(
        default=1024 * 1024 * 1024,
        gt=0,
        description="单会话工作区在回退快照或单次写入模式下的总字节上限",
        examples=[1073741824],
    )
    SANDBOX_WORKSPACE_MAX_FILES: int = Field(
        default=5000,
        gt=0,
        description="单会话工作区在回退快照或单次写入模式下的最大文件数上限",
        examples=[5000],
    )

    CODE_SANDBOX_ENABLED: bool = Field(default=True, description="是否全局允许模型调用内置代码与命令行沙箱")
    SANDBOX_BACKEND: str = Field(default="auto", description="沙箱驱动模式：auto / opensandbox / bwrap")
    SANDBOX_SERVICE_URL: str = Field(default="", description="独立 OpenSandbox 服务地址，如 http://sandbox:8090")
    SANDBOX_SERVICE_API_KEY: str = Field(default="", description="OpenSandbox 服务认证密钥")
    SANDBOX_IDLE_TTL_SECONDS: int = Field(default=1200, ge=30, le=86400, description="会话沙箱空闲休眠阈值（秒）")
    SANDBOX_WARM_POOL_MAX_IDLE: int = Field(default=1, ge=0, le=32, description="OpenSandbox 预热池空闲实例数")
    SANDBOX_NETWORK_DENY_DEFAULT: bool = Field(
        default=False,
        description="是否对沙箱实例启用默认拒绝外网策略（默认 False，跟随宿主机网络与 DNS 策略；设为 True 可启用严格断网隔离）",
    )
    SANDBOX_OCI_RUNTIME: str = Field(default="", description="可选 OCI 隔离运行时，如 runsc（gVisor）")
    CODE_SANDBOX_IMAGE: str = Field(default="y-point-code-sandbox:1", min_length=1, description="内置 Python 代码执行沙箱镜像名称或摘要")
    CODE_SANDBOX_TIMEOUT_SECONDS: int = Field(default=300, gt=0, le=1800, description="单次内置代码与命令行沙箱执行时限（秒）")
    CODE_SANDBOX_MEMORY_MIB: int = Field(default=2048, ge=128, le=32768, description="标准档代码沙箱内存突发上限 MiB")
    CODE_SANDBOX_CPUS: float = Field(default=2.0, gt=0, le=16, description="标准档代码沙箱 CPU 突发配额")
    CODE_SANDBOX_HEAVY_MEMORY_MIB: int = Field(default=4096, ge=256, le=65536, description="高配档代码沙箱内存突发上限 MiB")
    CODE_SANDBOX_HEAVY_CPUS: float = Field(default=4.0, gt=0, le=32, description="高配档代码沙箱 CPU 突发配额")
    CODE_SANDBOX_HEAVY_INPUT_THRESHOLD_BYTES: int = Field(
        default=5 * 1024 * 1024,
        ge=0,
        le=200 * 1024 * 1024,
        description="本轮上传附件总字节数达到该阈值时自动选用 heavy 高配沙箱（0 表示关闭自动升档）",
    )
    CODE_SANDBOX_MAX_ACTIVE_CONTAINERS: int = Field(
        default=8,
        ge=0,
        le=256,
        description="全局允许同时处于活跃态的会话沙箱上限，超限时优先回收最久空闲实例（0 表示不限制）",
    )
    CODE_SANDBOX_MAX_CONCURRENT_CREATES: int = Field(
        default=2,
        ge=1,
        le=32,
        description="单进程对 OpenSandbox 控制面并发 Sandbox.create 冷启动硬信号量上限",
        examples=[2],
    )
    CODE_SANDBOX_ADMISSION_WAIT_SECONDS: float = Field(
        default=30.0,
        ge=0.0,
        le=300.0,
        description="全局容器达 max_active_containers 硬上限且无可驱逐空闲沙箱时的排队背压等待秒数",
        examples=[30.0],
    )
    CODE_SANDBOX_PROVISIONING_STALE_SECONDS: int = Field(
        default=120,
        ge=30,
        le=600,
        description="PROVISIONING 预写租约判定超时孤儿并触发控制面对账强杀的阈值秒数",
        examples=[120],
    )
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
    MCP_RESULT_MAX_PER_RUN: int = Field(default=20, ge=1, le=100, description="单 Run 可保存的 MCP 大结果总数", examples=[20])
    MCP_SESSION_IDLE_SECONDS: int = Field(default=300, ge=5, le=3600, description="Run MCP 会话空闲时限，不包含人工审批等待")
    MCP_SESSION_MAX_SECONDS: int = Field(default=3600, ge=10, le=86400, description="Run MCP 会话累计有效存活时限，不包含人工审批等待")
    MCP_SESSION_MAX_PER_RUN: int = Field(default=8, ge=1, le=64, description="单 Run 同时拥有的 MCP 会话上限")
    MCP_SESSION_MAX_PER_WORKER: int = Field(default=64, ge=1, le=1024, description="单 Worker MCP 会话资源上限")
    MCP_SESSION_ALLOW_ALL: bool = Field(default=True, description="允许用户在审批时授权本会话当前已选 MCP 工具集合", examples=[True])

    TOOL_CALL_GLOBAL_LIMIT: int = Field(default=32, ge=1, le=1024, description="全部进程的工具调用并发上限", examples=[32])
    TOOL_CALL_USER_LIMIT: int = Field(default=8, ge=1, le=1024, description="单用户工具调用并发上限", examples=[8])
    TOOL_CALL_RUN_LIMIT: int = Field(default=4, ge=1, le=128, description="单 Run 工具调用并发上限", examples=[4])
    TOOL_CALL_WAIT_TIMEOUT_SECONDS: float = Field(default=30.0, ge=0.0, le=300.0, description="后台运行工具并发槽位最长排队等待秒数", examples=[30.0])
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
    AUTOMATION_WEBHOOK_MAX_BODY_BYTES: int = Field(
        default=256 * 1024,
        ge=1024,
        le=4 * 1024 * 1024,
        description="Inbound Webhook 单次请求体字节上限",
        examples=[262144],
    )
    AUTOMATION_WEBHOOK_MAX_PER_MINUTE: int = Field(default=10, ge=1, le=600, description="单条 Inbound Webhook 每分钟最大触发次数", examples=[10])
    AUTOMATION_WEBHOOK_REPLAY_WINDOW_SECONDS: int = Field(default=300, ge=30, le=3600, description="HMAC-SHA256 签名时间戳防重放窗口秒数", examples=[300])
    AUTOMATION_MAX_CONCURRENT_RUNS: int = Field(default=3, ge=1, le=32, description="fresh 模式下单条自动化允许的最大并行运行数", examples=[3])
    AUTOMATION_DISPATCH_RETENTION_DAYS: int = Field(default=90, ge=1, le=3650, description="自动化触发审计记录保留天数", examples=[90])

    OTEL_EXPORTER_OTLP_ENDPOINT: str = Field(default="", description="可选 OTLP/HTTP 追踪导出端点 URL，留空则关闭遥测导出", examples=[""])
    OTEL_EXPORTER_OTLP_HEADERS: str = Field(default="", description="可选 OTLP/HTTP 请求头（逗号分隔 key=value）", examples=[""])
    OTEL_SERVICE_NAME: str = Field(default="y-point", min_length=1, description="OTLP 上报服务名称", examples=["y-point"])
    OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS: int = Field(default=10, ge=1, le=120, description="OTLP/HTTP 导出超时秒数", examples=[10])

    MEMORY_ENABLED: bool = Field(default=True, description="是否启用多租户五维长期记忆子系统", examples=[True])
    MEMORY_RECALL_BUDGET_RATIO: float = Field(default=0.05, gt=0.0, le=1.0, description="单轮召回记忆占模型上下文窗口的动态预算比例", examples=[0.05])
    MEMORY_DEFAULT_CONTEXT_WINDOW: int = Field(
        default=32768,
        gt=0,
        description="模型上下文窗口未知时用于计算记忆召回预算的保守默认窗口（与全系统未知窗口基线对齐）",
        examples=[32768],
    )
    MEMORY_SEARCH_DEPTH: int = Field(default=8, ge=1, le=100, description="记忆双路 RRF 检索候选深度", examples=[8])
    MEMORY_INDEX_GENERATION: str = Field(default="g1", min_length=1, max_length=64, description="记忆检索派生投影当前索引代号", examples=["g1"])
    MEMORY_QUERY_TIMEOUT_SECONDS: float = Field(default=0.3, gt=0.0, le=30.0, description="在线召回检索超时秒数", examples=[0.3])
    MEMORY_RERANK_ENABLED: bool = Field(default=False, description="是否启用模型网关 Rerank 重排（带硬超时自动回退）", examples=[False])
    MEMORY_RERANK_TIMEOUT_SECONDS: float = Field(default=0.3, gt=0.0, le=30.0, description="在线 Rerank 重排硬超时秒数", examples=[0.3])
    MEMORY_AUTOMATION_RECALL_ENABLED: bool = Field(default=False, description="是否允许自动化运行按授权只读召回记忆", examples=[False])
    MEMORY_JOB_LEASE_SECONDS: int = Field(default=120, ge=10, le=3600, description="记忆后台提炼与索引任务单次认领租约秒数", examples=[120])
    MEMORY_JOB_MAX_ATTEMPTS: int = Field(default=5, ge=1, le=50, description="记忆后台任务最大重试次数", examples=[5])
    MEMORY_EXTRACT_CONCURRENCY: int = Field(default=2, ge=1, le=32, description="Worker 记忆后台提炼作业池并发数", examples=[2])
    MEMORY_INDEX_CONCURRENCY: int = Field(default=2, ge=1, le=32, description="Worker 记忆后台索引作业池并发数", examples=[2])

    @field_validator(
        "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS",
        "AGENT_DEFAULT_MAX_OUTPUT_TOKENS",
        "RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS",
        "RUN_ROOT_MAX_TOTAL_ACTIONS",
        "RUN_ROOT_MAX_MODEL_CALLS",
        "RUN_ROOT_MAX_TOTAL_TOKENS",
        mode="before",
    )
    @classmethod
    def normalize_optional_runtime_int(cls, value):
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
        if not (self.WORKER_CONTROL_POOL_TIMEOUT_SECONDS < self.WORKER_HEARTBEAT_SECONDS * 3 <= self.WORKER_STALE_SECONDS):
            raise ValueError("必须满足 WORKER_CONTROL_POOL_TIMEOUT_SECONDS < WORKER_HEARTBEAT_SECONDS * 3 <= WORKER_STALE_SECONDS")
        if self.WORKER_MAINTENANCE_LEASE_SECONDS <= 30:
            raise ValueError("WORKER_MAINTENANCE_LEASE_SECONDS 必须严格大于 30 秒以避免双 Leader 重叠执行")
        if not (self.MAX_SUBAGENTS_PER_WAVE <= self.MAX_SUBAGENTS_PER_TURN <= self.MAX_SUBAGENTS_PER_SESSION_WINDOW):
            raise ValueError("必须满足 MAX_SUBAGENTS_PER_WAVE <= MAX_SUBAGENTS_PER_TURN <= MAX_SUBAGENTS_PER_SESSION_WINDOW")
        if self.MAX_MAP_ITEMS_PER_CALL > self.MAX_SUBAGENTS_PER_TURN:
            raise ValueError("必须满足 MAX_MAP_ITEMS_PER_CALL <= MAX_SUBAGENTS_PER_TURN")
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
        backend = (self.DB_BACKEND or "postgresql").lower()
        if backend in {"postgres", "postgresql"}:
            return self.pg_async_url
        if backend == "sqlite":
            return self.sqlite_async_url
        raise ValueError(f"Unsupported DB_BACKEND: {self.DB_BACKEND}")

    def to_artifact_settings(self) -> ArtifactStorageSettings:
        return ArtifactStorageSettings(
            retention_days=self.ARTIFACT_RETENTION_DAYS,
            owner_max_bytes=self.ARTIFACT_OWNER_MAX_BYTES,
            owner_max_files=self.ARTIFACT_OWNER_MAX_FILES,
            s3_bucket=self.ARTIFACT_S3_BUCKET,
            s3_prefix=self.ARTIFACT_S3_PREFIX,
            s3_endpoint_url=self.ARTIFACT_S3_ENDPOINT_URL,
            s3_public_endpoint_url=self.ARTIFACT_S3_PUBLIC_ENDPOINT_URL,
            s3_region=self.ARTIFACT_S3_REGION,
            s3_access_key_id=self.ARTIFACT_S3_ACCESS_KEY_ID,
            s3_secret_access_key=self.ARTIFACT_S3_SECRET_ACCESS_KEY,
            upload_max_bytes=self.ARTIFACT_UPLOAD_MAX_BYTES,
            image_upload_max_bytes=self.ARTIFACT_IMAGE_UPLOAD_MAX_BYTES,
            generated_max_bytes=self.ARTIFACT_GENERATED_MAX_BYTES,
            attachment_context_max_bytes=self.ATTACHMENT_CONTEXT_MAX_BYTES,
            upload_presign_ttl_seconds=self.ARTIFACT_UPLOAD_PRESIGN_TTL_SECONDS,
            mcp_result_max_per_run=self.MCP_RESULT_MAX_PER_RUN,
            is_dev=self.IS_DEV,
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
            heavy_memory_mib=self.CODE_SANDBOX_HEAVY_MEMORY_MIB,
            heavy_cpus=self.CODE_SANDBOX_HEAVY_CPUS,
            heavy_input_threshold_bytes=self.CODE_SANDBOX_HEAVY_INPUT_THRESHOLD_BYTES,
            max_active_containers=self.CODE_SANDBOX_MAX_ACTIVE_CONTAINERS,
            max_concurrent_creates=self.CODE_SANDBOX_MAX_CONCURRENT_CREATES,
            admission_wait_seconds=self.CODE_SANDBOX_ADMISSION_WAIT_SECONDS,
            provisioning_stale_seconds=self.CODE_SANDBOX_PROVISIONING_STALE_SECONDS,
            max_input_bytes=self.CODE_SANDBOX_MAX_INPUT_BYTES,
            idle_ttl_seconds=self.SANDBOX_IDLE_TTL_SECONDS,
            warm_pool_max_idle=self.SANDBOX_WARM_POOL_MAX_IDLE,
            enable_network_deny_policy=self.SANDBOX_NETWORK_DENY_DEFAULT,
            storage_dir=self.SANDBOX_STORAGE_DIR,
            skill_cache_volume=self.SANDBOX_SKILL_CACHE_VOLUME,
            workspace_volume=self.SANDBOX_WORKSPACE_VOLUME,
            workspace_dir=self.SANDBOX_WORKSPACE_DIR,
            workspace_max_bytes=self.SANDBOX_WORKSPACE_MAX_BYTES,
            workspace_max_files=self.SANDBOX_WORKSPACE_MAX_FILES,
            resource_grace_seconds=self.TOOL_RESOURCE_GRACE_SECONDS,
            resource_reconcile_seconds=self.TOOL_RESOURCE_RECONCILE_SECONDS,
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
            tool_call_wait_timeout_seconds=self.TOOL_CALL_WAIT_TIMEOUT_SECONDS,
            session_allow_all=self.MCP_SESSION_ALLOW_ALL,
            force_tool_approval=self.MCP_FORCE_APPROVAL,
            max_parallel_subagents=self.MAX_PARALLEL_SUBAGENTS,
            max_subagents_per_wave=self.MAX_SUBAGENTS_PER_WAVE,
            max_map_items_per_call=self.MAX_MAP_ITEMS_PER_CALL,
            max_subagents_per_turn=self.MAX_SUBAGENTS_PER_TURN,
            max_subagents_per_session_window=self.MAX_SUBAGENTS_PER_SESSION_WINDOW,
            max_delegation_depth=self.MAX_DELEGATION_DEPTH,
            unknown_model_context_window=self.UNKNOWN_MODEL_CONTEXT_WINDOW,
            default_root_max_total_actions=self.RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS,
            root_max_total_actions=self.RUN_ROOT_MAX_TOTAL_ACTIONS,
            root_max_model_calls=self.RUN_ROOT_MAX_MODEL_CALLS,
            root_max_total_tokens=self.RUN_ROOT_MAX_TOTAL_TOKENS,
            max_pending_unknown_model_ops=self.RUN_MAX_PENDING_UNKNOWN_MODEL_OPS,
            stagnation_window_steps=self.STAGNATION_WINDOW_STEPS,
            stagnation_strike2_window_steps=self.STAGNATION_STRIKE2_WINDOW_STEPS,
            stagnation_error_collision_threshold=self.STAGNATION_ERROR_COLLISION_THRESHOLD,
            stagnation_min_window_tokens=self.STAGNATION_MIN_WINDOW_TOKENS,
        )

    def to_worker_settings(self) -> WorkerSettings:
        return WorkerSettings(
            run_concurrency=self.WORKER_RUN_CONCURRENCY,
            drain_seconds=self.WORKER_DRAIN_SECONDS,
            heartbeat_seconds=self.WORKER_HEARTBEAT_SECONDS,
            stale_seconds=self.WORKER_STALE_SECONDS,
            max_loop_lag_seconds=self.WORKER_MAX_LOOP_LAG_SECONDS,
            control_pool_timeout_seconds=self.WORKER_CONTROL_POOL_TIMEOUT_SECONDS,
            cancel_grace_seconds=self.WORKER_CANCEL_GRACE_SECONDS,
            cancel_poll_seconds=self.WORKER_CANCEL_POLL_SECONDS,
            max_recovery_attempts=self.WORKER_MAX_RECOVERY_ATTEMPTS,
            fallback_lease_seconds=self.WORKER_FALLBACK_LEASE_SECONDS,
            job_lease_seconds=self.WORKER_JOB_LEASE_SECONDS,
            lease_seconds=self.WORKER_LEASE_SECONDS,
            lease_renew_seconds=self.WORKER_LEASE_RENEW_SECONDS,
            maintenance_lease_seconds=self.WORKER_MAINTENANCE_LEASE_SECONDS,
            snapshot_retention_days=self.WORKER_SNAPSHOT_RETENTION_DAYS,
            snapshot_archive_to_s3=self.WORKER_SNAPSHOT_ARCHIVE_TO_S3,
            runtime_dir=self.WORKER_RUNTIME_DIR,
            instance_id=self.WORKER_INSTANCE_ID,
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

    def to_telemetry_settings(self) -> TelemetrySettings:
        return TelemetrySettings(
            otlp_endpoint=self.OTEL_EXPORTER_OTLP_ENDPOINT,
            otlp_headers=self.OTEL_EXPORTER_OTLP_HEADERS,
            service_name=self.OTEL_SERVICE_NAME,
            timeout_seconds=self.OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS,
        )

    def to_memory_settings(self) -> MemorySettings:
        return MemorySettings(
            enabled=self.MEMORY_ENABLED,
            recall_budget_ratio=self.MEMORY_RECALL_BUDGET_RATIO,
            default_context_window=self.MEMORY_DEFAULT_CONTEXT_WINDOW,
            search_depth=self.MEMORY_SEARCH_DEPTH,
            index_generation=self.MEMORY_INDEX_GENERATION,
            query_timeout_seconds=self.MEMORY_QUERY_TIMEOUT_SECONDS,
            rerank_enabled=self.MEMORY_RERANK_ENABLED,
            rerank_timeout_seconds=self.MEMORY_RERANK_TIMEOUT_SECONDS,
            automation_recall_enabled=self.MEMORY_AUTOMATION_RECALL_ENABLED,
            job_lease_seconds=self.MEMORY_JOB_LEASE_SECONDS,
            job_max_attempts=self.MEMORY_JOB_MAX_ATTEMPTS,
            extract_concurrency=self.MEMORY_EXTRACT_CONCURRENCY,
            index_concurrency=self.MEMORY_INDEX_CONCURRENCY,
        )

    def to_app_settings(self) -> AppSettings:
        return AppSettings(
            run=self.to_run_runtime_settings(),
            artifact=self.to_artifact_settings(),
            code_sandbox=self.to_code_sandbox_settings(),
            mcp=self.to_mcp_settings(),
            worker=self.to_worker_settings(),
            automation=self.to_automation_settings(),
            telemetry=self.to_telemetry_settings(),
            memory=self.to_memory_settings(),
        )


@lru_cache
def get_config(env: Optional[str] = None) -> BaseConfig:
    env_files = resolve_env_files(env)
    conf = BaseConfig(_env_file=[str(p) for p in env_files] if env_files else None)
    requested = env or os.getenv("FAST_API_ENV")
    if requested:
        normalized = normalize_env(requested)
        if normalized not in _VALID_ENVS:
            raise ValueError(f"Unsupported ENV: {requested}")
        if conf.ENV_NAME != normalized:
            logger.warning("ENV 不一致：请求环境={}, 配置 ENV={}", normalized, conf.ENV_NAME)
    logger.info("加载配置: env={}, files={}", conf.ENV_NAME, [str(p) for p in env_files])
    return conf


if __name__ == "__main__":
    cfg = get_config()
    print(cfg.model_dump())
    print(cfg.APP_NAME, cfg.DB_BACKEND)
