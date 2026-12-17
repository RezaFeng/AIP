# -*- coding: utf-8 -*-
"""Kubernetes / 负载均衡健康检查探针（无鉴权、无业务信封）。"""

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.db.session import get_db_session
from app.schemas.runtime_limits import HealthLiveOut, HealthReadyOut
from app.services.worker.monitor import worker_available

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live", response_model=HealthLiveOut, summary="存活探针")
async def health_live() -> HealthLiveOut:
    """检查 API 进程存活状态。"""
    return HealthLiveOut(status="ok")


@router.get("/ready", response_model=HealthReadyOut, summary="就绪探针")
async def health_ready(db: AsyncSession = Depends(get_db_session)):
    """检查业务数据库连通性与后台执行器活跃状态；未就绪时返回 503。"""
    db_ok = False
    worker_ok = False
    try:
        await db.execute(text("SELECT 1"))
        db_ok = True
        worker_ok = await worker_available(db, stale_after_seconds=get_config().WORKER_STALE_SECONDS)
    except Exception:
        db_ok = False
        worker_ok = False
    payload = HealthReadyOut(
        status="ok" if (db_ok and worker_ok) else "degraded",
        database=db_ok,
        worker_available=worker_ok,
    )
    if not (db_ok and worker_ok):
        return JSONResponse(status_code=503, content=payload.model_dump(mode="json"))
    return payload
