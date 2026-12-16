# -*- coding: utf-8 -*-
"""FastAPI 应用入口：注册领域插件、启动钩子、健康探针与 API v2 路由。"""

from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.staticfiles import StaticFiles
from loguru import logger
from sqlalchemy.exc import OperationalError, ProgrammingError

from app.api import api
from app.api.health import router as health_router
from app.core.concurrency import QoSLane
from app.core.config import get_config
from app.core.exception_handlers import register_exception_handlers
from app.core.lifespan import lifespan, register_shutdown_hook, register_startup_hook
from app.core.middleware import ArtifactUploadLimitMiddleware, MyMiddleware
from app.core.telemetry import configure_telemetry, shutdown_telemetry
from app.core.tenant import system_cross_tenant_scope
from app.db.session import AsyncSessionLocal, engine
from app.schemas.runtime_limits import HealthLiveOut
from app.services.agents.service import register_agent_governance_plugins
from app.services.artifacts.codecs import MAX_FILES
from app.services.artifacts.store import register_artifact_plugins
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import ensure_default_tenant
from app.services.automations.dispatcher import register_automation_plugins
from app.services.mcp.tool_source import register_mcp_tool_source
from app.services.memory.extractor import build_default_memory_model_resolver
from app.services.memory.hooks import build_memory_deps, register_memory_plugins
from app.services.memory.service import MemoryRuntimeSettings
from app.services.projects.hooks import register_project_plugins, register_project_session_digest_updater
from app.services.providers.catalog import register_provider_governance_plugins
from app.services.providers.gateway import RequestContext, register_provider_lifecycle
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.sandbox.sessions import register_sandbox_plugins
from app.services.sessions.blackboard import register_session_blackboard_plugin
from app.services.sessions.delegation import (
    register_delegation_plugins,
    set_delegation_artifact_settings,
    set_max_parallel_subagents,
)
from app.services.sessions.service import register_session_plugins, update_session_reply_digest
from app.services.sessions.workspace_tasks import register_workspace_task_plugins
from app.services.skills.package import MAX_PACKAGE_BYTES
from app.services.skills.registry import MAX_IMPORT_FILES
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.spaces.hooks import register_session_digest_updater, register_space_plugins
from app.services.tools.approval import register_tool_approval_interrupt_handler
from app.services.tools.assembly import register_builtin_tool_sources

project_config = get_config()
set_max_parallel_subagents(project_config.MAX_PARALLEL_SUBAGENTS)
set_delegation_artifact_settings(project_config.to_artifact_settings())

register_builtin_tool_sources()
register_artifact_plugins()
register_sandbox_plugins()
register_session_plugins()
register_session_blackboard_plugin()
register_delegation_plugins()
register_workspace_task_plugins()
register_skill_tool_sources()
register_mcp_tool_source()
register_ag_ui_delivery_hook()
register_tool_approval_interrupt_handler()
register_automation_plugins(settings=project_config.to_automation_settings())
register_space_plugins(redis_enabled=project_config.REDIS_ENABLED)
register_session_digest_updater(update_session_reply_digest)
register_project_plugins()
register_project_session_digest_updater(update_session_reply_digest)
register_agent_governance_plugins()
register_provider_governance_plugins()
register_provider_lifecycle()
_memory_settings = project_config.to_memory_settings()
_memory_runtime_defaults = MemoryRuntimeSettings()
_memory_deps = build_memory_deps(
    AsyncSessionLocal,
    dialect_name=engine.dialect.name,
    settings=MemoryRuntimeSettings(
        enabled=_memory_settings.enabled,
        recall_budget_ratio=_memory_settings.recall_budget_ratio,
        default_context_window=_memory_settings.default_context_window,
        search_depth=_memory_settings.search_depth,
        index_generation=_memory_settings.index_generation,
        query_timeout_seconds=_memory_settings.query_timeout_seconds,
        rerank_timeout_seconds=_memory_settings.rerank_timeout_seconds,
        automation_recall_enabled=_memory_settings.automation_recall_enabled,
        job_lease_seconds=_memory_settings.job_lease_seconds,
        job_max_attempts=_memory_settings.job_max_attempts,
        job_retry_base_seconds=float(getattr(_memory_settings, "job_retry_base_seconds", _memory_runtime_defaults.job_retry_base_seconds)),
        extraction_existing_limit=int(getattr(_memory_settings, "extraction_existing_limit", _memory_runtime_defaults.extraction_existing_limit)),
        redis_enabled=project_config.REDIS_ENABLED,
    ),
    model_resolver=build_default_memory_model_resolver(
        AsyncSessionLocal,
        redis_enabled=project_config.REDIS_ENABLED,
        rerank_enabled=_memory_settings.rerank_enabled,
        interactive_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P0_INTERACTIVE),
        background_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P2_BACKGROUND),
    ),
)
register_memory_plugins(_memory_deps)
async def _shutdown_telemetry_runtime() -> None:
    shutdown_telemetry()


register_shutdown_hook("shutdown_telemetry", _shutdown_telemetry_runtime)


async def _configure_telemetry_runtime() -> None:
    """应用启动阶段初始化 Pydantic AI 原生 OTLP 遥测（未配置端点时零开销关闭）。"""
    configure_telemetry(project_config.to_telemetry_settings())


register_startup_hook("configure_telemetry_runtime", _configure_telemetry_runtime)


async def _bootstrap_tenant_foundation() -> None:
    """启动时幂等初始化默认租户与系统内置角色定义。"""
    try:
        with system_cross_tenant_scope("startup_bootstrap"):
            async with AsyncSessionLocal() as db:
                await ensure_default_tenant(db)
                await ensure_builtin_roles(db)
                await db.commit()
    except (OperationalError, ProgrammingError) as exc:
        logger.warning("跳过启动时租户与内置角色引导（数据库表尚未就绪）: {}", type(exc).__name__)


register_startup_hook("bootstrap_tenant_foundation", _bootstrap_tenant_foundation)


def _resolve_upload_limit(method: str, path: str) -> int | None:
    if method != "POST":
        return None
    if (
        path == "/api/v2/artifacts"
        or (path.startswith("/api/v2/spaces/") and path.endswith("/files/upload"))
        or (path.startswith("/api/v2/projects/") and path.endswith("/files/upload"))
    ):
        return MAX_FILES * get_config().ARTIFACT_UPLOAD_MAX_BYTES + 1024 * 1024
    if path == "/api/v2/skills":
        return MAX_IMPORT_FILES * MAX_PACKAGE_BYTES + 1024 * 1024
    if path.startswith("/api/v2/skills/") and path.endswith("/versions"):
        return MAX_PACKAGE_BYTES + 1024 * 1024
    return None


def create_app() -> FastAPI:
    """创建 FastAPI 应用并注册中间件、路由及静态资源。"""
    debug = project_config.DEBUG

    app = FastAPI(
        title=project_config.DOCS_TITLE,
        description=project_config.DOCS_DESCRIPTION,
        summary=project_config.DOCS_SUMMARY,
        version=project_config.DOCS_VERSION,
        openapi_url=project_config.DOCS_OPENAPI_URL if project_config.DOCS_ENABLE else None,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
        debug=debug,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=project_config.ALLOW_ORIGINS,
        allow_credentials=project_config.ALLOW_CREDENTIALS,
        allow_methods=project_config.ALLOW_METHODS,
        allow_headers=project_config.ALLOW_HEADERS,
    )

    app.add_middleware(
        MyMiddleware,
        log_headers=debug,
        log_body=debug,
        exclude_paths=["/docs", "/api/v2/openapi.json", "/redoc", "/static*"],
        sensitive_headers=project_config.SENSITIVE_HEADERS,
        mask_sensitive_headers=True,
    )

    app.add_middleware(ArtifactUploadLimitMiddleware, limit_resolver=_resolve_upload_limit)

    register_exception_handlers(app, debug)

    app.include_router(health_router)
    app.include_router(api)

    static_dir = Path(__file__).resolve().parent / "static"
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @app.get("/", response_model=HealthLiveOut, summary="检查服务根入口", tags=["root"])
    async def root_status() -> HealthLiveOut:
        return HealthLiveOut(status="ok")

    if project_config.DOCS_ENABLE:

        @app.get("/docs", summary="查看接口文档", include_in_schema=False)
        async def custom_swagger_ui_html():
            return get_swagger_ui_html(
                openapi_url=app.openapi_url or "/openapi.json",
                title=f"{app.title} Swagger UI",
                swagger_js_url="/static/swagger-ui-bundle.js",
                swagger_css_url="/static/swagger-ui.css",
                swagger_favicon_url="/static/favicon.png",
            )

    return app


app = create_app()
