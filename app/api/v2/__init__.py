# -*- coding: utf-8 -*-
"""API v2 路由聚合：按业务域扁平挂载，全量遵循纯 GET/POST 与裸类型 JSON 契约。"""

from fastapi import APIRouter

from app.api.v2.ag_ui import router as ag_ui_router
from app.api.v2.agents import router as agents_router
from app.api.v2.artifacts import router as artifacts_router
from app.api.v2.auth import router as auth_router
from app.api.v2.automations import router as automations_router
from app.api.v2.mcp_connections import router as mcp_connections_router
from app.api.v2.models import router as models_router
from app.api.v2.observability import router as observability_router
from app.api.v2.platform import router as platform_router
from app.api.v2.providers import router as providers_router
from app.api.v2.runs import router as runs_router
from app.api.v2.sessions import router as sessions_router
from app.api.v2.skills import router as skills_router
from app.api.v2.tools import router as tools_router
from app.api.v2.users import router as users_router

api_router = APIRouter(prefix="/v2")

api_router.include_router(platform_router)
api_router.include_router(auth_router)
api_router.include_router(users_router)
api_router.include_router(providers_router)
api_router.include_router(models_router)
api_router.include_router(agents_router)
api_router.include_router(automations_router)
api_router.include_router(sessions_router)
api_router.include_router(runs_router)
api_router.include_router(ag_ui_router)
api_router.include_router(artifacts_router)
api_router.include_router(skills_router)
api_router.include_router(tools_router)
api_router.include_router(mcp_connections_router)
api_router.include_router(observability_router)
