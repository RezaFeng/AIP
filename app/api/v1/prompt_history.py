# -*- coding: utf-8 -*-
"""智能体系统指令版本、运行快照与并发双版本对比评测薄路由。"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import UserRole
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.agent import PromptCompareIn, PromptReviewIn
from app.services.agents.prompt_history import (
    get_prompt_version_detail,
    get_run_prompt_snapshot,
    list_prompt_evaluations,
    review_prompt_evaluation,
    run_prompt_evaluation,
)

router = APIRouter(prefix="/agents/{agent_id}/prompts", tags=["系统指令版本"])


def _private(data, status: int = 200):
    """私有正文和报告禁止缓存。"""
    response = api_response(data=data, code=status, http_code=status, is_pop=False, datetime_format=False)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@router.get("/versions/{version}", summary="查看指定版本正文与差异")
async def version_detail(
    agent_id: int,
    version: int,
    base: int | None = Query(None, ge=1),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return _private(
        await get_prompt_version_detail(
            db,
            agent_id,
            version,
            actor.id,
            base=base,
            is_admin=actor.role == UserRole.ADMIN,
        )
    )


@router.get("/runs/{run_id}", summary="查看本人运行的系统指令快照")
async def run_prompt(
    agent_id: int,
    run_id: str,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return _private(
        await get_run_prompt_snapshot(
            db,
            agent_id,
            run_id,
            actor.id,
            is_admin=actor.role == UserRole.ADMIN,
        )
    )


@router.get("/evaluations", summary="分页查看指令评测报告")
async def evaluations(
    agent_id: int,
    page: int = Query(1, ge=1),
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return _private(
        await list_prompt_evaluations(
            db,
            agent_id,
            actor.id,
            page=page,
            is_admin=actor.role == UserRole.ADMIN,
        )
    )


@router.put("/evaluations/{report_id}/review", summary="记录指令评测人工判定")
async def review(
    agent_id: int,
    report_id: str,
    body: PromptReviewIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return _private(
        await review_prompt_evaluation(
            db,
            agent_id,
            report_id,
            actor.id,
            body,
            is_admin=actor.role == UserRole.ADMIN,
        )
    )


@router.post("/evaluations", summary="在自定义样本上并发比较系统指令")
async def evaluate(
    agent_id: int,
    body: PromptCompareIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return _private(
        await run_prompt_evaluation(
            db,
            agent_id,
            actor.id,
            body,
            is_admin=actor.role == UserRole.ADMIN,
        ),
        201,
    )
