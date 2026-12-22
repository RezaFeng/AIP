from dataclasses import fields as dataclass_fields
from enum import Enum
from functools import lru_cache
import os
from pathlib import Path
from typing import Any, cast, get_type_hints
from urllib.parse import quote_plus

from loguru import logger
from pydantic import AliasChoices, Field, create_model, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core import settings as _s

BASE_DIR, _D = _s.BASE_DIR, _s.AppSettings()


class Environment(str, Enum):
    DEVELOPMENT, TEST, STAGING, PRODUCTION = "development", "test", "staging", "production"


DEFAULT_ENV, ENV_FILE_ENV_VAR = Environment.DEVELOPMENT.value, "ENV_FILE"
_VALID_ENVS = frozenset(item.value for item in Environment)
_ENV_ALIASES = {"dev": "development", "testing": "test", "stage": "staging", "prod": "production"}
BASE_SETTINGS_CONFIG = SettingsConfigDict(env_file_encoding="utf-8", case_sensitive=False, extra="ignore")
_SETTINGS_MAP: dict[str, tuple[type[Any], str, dict[str, str]]] = {
    "artifact": (
        _s.ArtifactStorageSettings,
        "ARTIFACT_",
        {"attachment_context_max_bytes": "ATTACHMENT_CONTEXT_MAX_BYTES", "mcp_result_max_per_run": "MCP_RESULT_MAX_PER_RUN", "is_dev": "IS_DEV"},
    ),
    "code_sandbox": (
        _s.CodeSandboxSettings,
        "CODE_SANDBOX_",
        {
            "backend": "SANDBOX_BACKEND",
            "service_url": "SANDBOX_SERVICE_URL",
            "service_api_key": "SANDBOX_SERVICE_API_KEY",
            "idle_ttl_seconds": "SANDBOX_IDLE_TTL_SECONDS",
            "warm_pool_max_idle": "SANDBOX_WARM_POOL_MAX_IDLE",
            "enable_network_deny_policy": "SANDBOX_NETWORK_DENY_DEFAULT",
            "storage_dir": "SANDBOX_STORAGE_DIR",
            "skill_cache_volume": "SANDBOX_SKILL_CACHE_VOLUME",
            "workspace_max_bytes": "SANDBOX_WORKSPACE_MAX_BYTES",
            "workspace_max_files": "SANDBOX_WORKSPACE_MAX_FILES",
            "resource_grace_seconds": "TOOL_RESOURCE_GRACE_SECONDS",
            "resource_reconcile_seconds": "TOOL_RESOURCE_RECONCILE_SECONDS",
        },
    ),
    "mcp": (_s.McpSettings, "MCP_", {"secret_key": "SECRET_KEY"}),
    "run": (
        _s.RunRuntimeSettings,
        "",
        {
            "recursion_limit": "RUNTIME_RECURSION_LIMIT",
            "stream_flush_interval_ms": "RUN_STREAM_FLUSH_INTERVAL_MS",
            "stream_flush_max_chars": "RUN_STREAM_FLUSH_MAX_CHARS",
            "model_retry_max_attempts": "AGENT_MODEL_CONNECTION_MAX_RETRIES",
            "model_retry_delay_seconds": "AGENT_MODEL_CONNECTION_RETRY_DELAY_SECONDS",
            "session_allow_all": "MCP_SESSION_ALLOW_ALL",
            "force_tool_approval": "MCP_FORCE_APPROVAL",
            "root_max_total_actions": "RUN_ROOT_MAX_TOTAL_ACTIONS",
            "root_max_model_calls": "RUN_ROOT_MAX_MODEL_CALLS",
            "root_max_total_tokens": "RUN_ROOT_MAX_TOTAL_TOKENS",
            "max_pending_unknown_model_ops": "RUN_MAX_PENDING_UNKNOWN_MODEL_OPS",
        },
    ),
    "worker": (_s.WorkerSettings, "WORKER_", {}),
    "automation": (_s.AutomationSettings, "AUTOMATION_", {}),
    "telemetry": (
        _s.TelemetrySettings,
        "",
        {
            "otlp_endpoint": "OTEL_EXPORTER_OTLP_ENDPOINT",
            "otlp_headers": "OTEL_EXPORTER_OTLP_HEADERS",
            "content_run_ids": "OTEL_CONTENT_RUN_IDS",
            "service_name": "OTEL_SERVICE_NAME",
            "timeout_seconds": "OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS",
        },
    ),
    "memory": (_s.MemorySettings, "MEMORY_", {}),
}
_BOUNDS: dict[str, dict[str, Any]] = {
    "RUN_ROOT_MAX_TOTAL_ACTIONS": {
        "ge": 1,
        "le": 100_000,
        "validation_alias": AliasChoices("RUN_ROOT_MAX_TOTAL_ACTIONS", "RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS"),
    },  # noqa: E501
    "RUN_ROOT_MAX_MODEL_CALLS": {"ge": 1, "le": 100_000},
    "RUN_ROOT_MAX_TOTAL_TOKENS": {"ge": 1, "le": 100_000_000},
    "RUN_MAX_PENDING_UNKNOWN_MODEL_OPS": {"ge": 1, "le": 100_000},
    "WORKER_RUN_CONCURRENCY": {"ge": 1},
    "WORKER_DRAIN_SECONDS": {"ge": 1, "le": 600},
    "WORKER_HEARTBEAT_SECONDS": {"gt": 0.0, "le": 60.0},
    "WORKER_STALE_SECONDS": {"ge": 15, "le": 600},
    "WORKER_MAX_LOOP_LAG_SECONDS": {"ge": 15.0, "le": 600.0},
    "WORKER_CONTROL_POOL_TIMEOUT_SECONDS": {"gt": 0.0, "le": 30.0},
    "WORKER_MAINTENANCE_LEASE_SECONDS": {"ge": 10, "le": 300},
    "RUNTIME_RECURSION_LIMIT": {"ge": 1},
    "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS": {"gt": 0},
    "AGENT_MAX_MODEL_TIMEOUT_SECONDS": {"gt": 0},
    "AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS": {"gt": 0},
    "AGENT_MAX_TOOL_TIMEOUT_SECONDS": {"gt": 0},
    "AGENT_DEFAULT_MAX_OUTPUT_TOKENS": {"gt": 0},
    "MAX_DELEGATION_DEPTH": {"ge": 1, "le": 5},
    "MAX_SUBAGENTS_PER_WAVE": {"ge": 1, "le": 16},
    "MAX_SUBAGENTS_PER_TURN": {"ge": 1, "le": 128},
    "MAX_SUBAGENTS_PER_SESSION_WINDOW": {"ge": 1, "le": 256},
    "MAX_MAP_ITEMS_PER_CALL": {"ge": 1, "le": 64},
    "MEMORY_RECALL_BUDGET_RATIO": {"gt": 0.0, "le": 1.0},
}


def normalize_env(env: str | None) -> str:
    value = (env or "").strip().lower()
    return _ENV_ALIASES.get(value, value or DEFAULT_ENV)


def resolve_env_files(env_name: str | None = None) -> list[Path]:
    if env_name is not None and normalize_env(env_name) not in _VALID_ENVS:
        raise ValueError(f"Unsupported ENV: {env_name}")
    if explicit := os.getenv(ENV_FILE_ENV_VAR):
        p = Path(explicit)
        p = p if p.is_absolute() else BASE_DIR / p
        if not p.exists():
            raise FileNotFoundError(f"{ENV_FILE_ENV_VAR} 指定的文件不存在: {p}")
        return [p]
    return [p] if (p := BASE_DIR / ".env").exists() else []


class _BaseConfigCore(BaseSettings):
    model_config = BASE_SETTINGS_CONFIG
    DOCS_TITLE: str = "y-point"
    DOCS_DESCRIPTION: str = "Y-Point Agent 后端 API"
    DOCS_SUMMARY: str = "Y-Point Pydantic AI Agent 后端服务"
    DOCS_VERSION: str = "2.0.0"
    DOCS_OPENAPI_URL: str = "/api/v2/openapi.json"
    DOCS_ENABLE: bool = True
    APP_NAME: str = "y-point"
    ENV: str = DEFAULT_ENV
    SECRET_KEY: str = _D.run.secret_key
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
    REDIS_PORT: int = 6379
    REDIS_PWD: str = ""
    REDIS_DB: int = 0
    DECODE_RESPONSES: bool = True
    DB_POOL_SIZE: int = Field(default=10, ge=1, le=200)
    DB_MAX_OVERFLOW: int = Field(default=20, ge=0, le=200)
    SENSITIVE_HEADERS: str = "authorization,cookie,set-cookie,x-api-key,x-webhook-secret,x-webhook-signature"
    WORKER_LOG_FILE: str = ".logs/worker.log"
    WORKER_LOG_MAX_BYTES: int = Field(default=50 * 1024 * 1024, gt=0)
    WORKER_LOG_STDOUT: bool = False
    WORKER_HEALTH_FILE: str = ""
    AGENT_MAX_OUTPUT_TOKENS: int = Field(default=65536, gt=0)

    def __getattr__(self, name: str) -> Any:
        return super().__getattr__(name)

    ENV_NAME = property(lambda self: normalize_env(self.ENV))
    IS_DEV = property(lambda self: self.ENV_NAME == "development")
    redis_url = property(
        lambda s: f"redis://{f':{s.REDIS_PWD}@' if s.REDIS_PWD else ''}{s.REDIS_HOST}:{s.REDIS_PORT}/{s.REDIS_DB}?decode_responses={s.DECODE_RESPONSES}"
    )  # noqa: E501
    pg_async_url = property(
        lambda s: (
            f"postgresql+asyncpg://{s.POSTGRESQL_USERNAME}:{quote_plus(s.POSTGRESQL_PASSWORD)}@{s.POSTGRESQL_HOSTNAME}:{s.POSTGRESQL_PORT}/{s.POSTGRESQL_DATABASE}"
        )
    )  # noqa: E501
    database_url = property(lambda self: self.pg_async_url)

    def _build(self, key: str) -> Any:
        cls, prefix, ov = _SETTINGS_MAP[key]
        return cls(**{f.name: getattr(self, a) for f in dataclass_fields(cls) if hasattr(self, (a := ov.get(f.name, f"{prefix}{f.name.upper()}")))})

    to_artifact_settings = lambda self: self._build("artifact")  # noqa: E731
    to_code_sandbox_settings = lambda self: self._build("code_sandbox")  # noqa: E731
    to_mcp_settings = lambda self: self._build("mcp")  # noqa: E731
    to_run_runtime_settings = lambda self: self._build("run")  # noqa: E731
    to_worker_settings = lambda self: self._build("worker")  # noqa: E731
    to_automation_settings = lambda self: self._build("automation")  # noqa: E731
    to_telemetry_settings = lambda self: self._build("telemetry")  # noqa: E731
    to_memory_settings = lambda self: self._build("memory")  # noqa: E731
    to_app_settings = lambda self: _s.AppSettings(**{f.name: self._build(f.name) for f in dataclass_fields(_s.AppSettings)})  # noqa: E731


def _derive_dc_env_fields() -> dict[str, tuple[Any, Any]]:
    existing, derived = set(_BaseConfigCore.model_fields) | {"IS_DEV"}, {}
    for key, (cls, prefix, ov) in _SETTINGS_MAP.items():
        defaults, hints = getattr(_D, key), get_type_hints(cls)
        for f in dataclass_fields(cls):
            if key == "run" and f.name == "request_limit":
                continue
            env = ov.get(f.name, f"{prefix}{f.name.upper()}")
            if env not in existing and env not in derived:
                val, c = getattr(defaults, f.name), _BOUNDS.get(env)
                derived[env] = (hints[f.name], Field(default=val, **c) if c else val)
    return derived


def _validate_runtime_defaults(self: Any) -> Any:
    for name in ("MODEL_TIMEOUT_SECONDS", "TOOL_TIMEOUT_SECONDS", "MAX_OUTPUT_TOKENS"):
        maximum = "AGENT_MAX_OUTPUT_TOKENS" if name == "MAX_OUTPUT_TOKENS" else f"AGENT_MAX_{name}"
        if (default := getattr(self, f"AGENT_DEFAULT_{name}")) is not None and default > getattr(self, maximum):
            raise ValueError(f"AGENT_DEFAULT_{name} 不能超过 {maximum}")
    if not (self.WORKER_CONTROL_POOL_TIMEOUT_SECONDS < self.WORKER_HEARTBEAT_SECONDS * 3 <= self.WORKER_STALE_SECONDS):
        raise ValueError("必须满足 WORKER_CONTROL_POOL_TIMEOUT_SECONDS < WORKER_HEARTBEAT_SECONDS * 3 <= WORKER_STALE_SECONDS")
    if self.WORKER_MAINTENANCE_LEASE_SECONDS <= 30:
        raise ValueError("WORKER_MAINTENANCE_LEASE_SECONDS 必须严格大于 30 秒以避免双 Leader 重叠执行")
    if not (self.MAX_SUBAGENTS_PER_WAVE <= self.MAX_SUBAGENTS_PER_TURN <= self.MAX_SUBAGENTS_PER_SESSION_WINDOW):
        raise ValueError("必须满足 MAX_SUBAGENTS_PER_WAVE <= MAX_SUBAGENTS_PER_TURN <= MAX_SUBAGENTS_PER_SESSION_WINDOW")
    if self.MAX_MAP_ITEMS_PER_CALL > self.MAX_SUBAGENTS_PER_TURN:
        raise ValueError("必须满足 MAX_MAP_ITEMS_PER_CALL <= MAX_SUBAGENTS_PER_TURN")
    return self


BaseConfig: Any = cast(Any, create_model)(
    "BaseConfig",
    __base__=_BaseConfigCore,
    __validators__={
        "normalize_optional_runtime_int": field_validator(
            "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS",
            "AGENT_DEFAULT_MAX_OUTPUT_TOKENS",
            "RUN_ROOT_MAX_TOTAL_ACTIONS",
            "RUN_ROOT_MAX_MODEL_CALLS",
            "RUN_ROOT_MAX_TOTAL_TOKENS",
            mode="before",
        )(lambda cls, v: None if isinstance(v, str) and not v.strip() else v),
        "validate_runtime_defaults": model_validator(mode="after")(_validate_runtime_defaults),
    },
    **_derive_dc_env_fields(),
)


@lru_cache
def get_config(env: str | None = None) -> _BaseConfigCore:
    env_files = resolve_env_files(env)
    conf = BaseConfig(_env_file=[str(p) for p in env_files] if env_files else None)
    if requested := (env or os.getenv("FAST_API_ENV")):
        normalized = normalize_env(requested)
        if normalized not in _VALID_ENVS:
            raise ValueError(f"Unsupported ENV: {requested}")
        if conf.ENV_NAME != normalized:
            logger.warning("ENV 不一致：请求环境={}, 配置 ENV={}", normalized, conf.ENV_NAME)
    logger.info("加载配置: env={}, files={}", conf.ENV_NAME, [str(p) for p in env_files])
    return conf
