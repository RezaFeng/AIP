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
from app.assembly import assemble_plugins
from app.core.config import get_config
from app.core.exception_handlers import register_exception_handlers
from app.core.lifespan import lifespan, register_shutdown_hook, register_startup_hook
from app.core.middleware import ArtifactUploadLimitMiddleware, MyMiddleware
from app.core.telemetry import configure_telemetry, shutdown_telemetry
from app.core.tenant import system_cross_tenant_scope
from app.db.session import AsyncSessionLocal, engine
from app.schemas.runtime_limits import HealthLiveOut
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import ensure_default_tenant
from app.services.providers.gateway import register_provider_authority_sessions
from app.services.skills.package import MAX_PACKAGE_BYTES
from app.services.skills.registry import MAX_IMPORT_FILES

project_config = get_config()
_api_assembly = assemble_plugins(
    role="api",
    settings=project_config.to_app_settings(),
    sessions=AsyncSessionLocal,
    dialect_name=engine.dialect.name,
)
_memory_deps = _api_assembly.memory_deps
async def _shutdown_telemetry_runtime() -> None:
    shutdown_telemetry()


register_shutdown_hook("shutdown_telemetry", _shutdown_telemetry_runtime)


async def _configure_telemetry_runtime() -> None:
    """应用启动阶段初始化 Pydantic AI 原生 OTLP 遥测（未配置端点时零开销关闭）。"""
    configure_telemetry(project_config.to_telemetry_settings())


async def _register_provider_authority() -> None:
    """应用启动阶段绑定供应商版本权威校验会话工厂，确保跨进程配置/密钥变更即使漏播也能即时拦截。"""
    register_provider_authority_sessions(AsyncSessionLocal)


register_startup_hook("configure_telemetry_runtime", _configure_telemetry_runtime)
register_startup_hook("provider_authority_sessions", _register_provider_authority)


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
