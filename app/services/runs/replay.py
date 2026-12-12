# -*- coding: utf-8 -*-
"""运行步骤快照查询与无脱敏评测样本提取服务（runs 域薄模块，严禁反向依赖 sessions）。"""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.models.run import AgentRunMessage, RunStepSnapshot
from app.schemas.run import RunEvalSampleOut, RunStepListOut, RunStepOut
from app.services.runs.lifecycle import TERMINAL_STATES
from app.services.runs.streaming.sse import get_authorized_run


def _suggest_expected_contains(reference_answer: str | None) -> str | None:
    if not reference_answer:
        return None
    for line in reference_answer.splitlines():
        cleaned = line.strip().lstrip("#*-•> ").strip()
        if cleaned:
            return cleaned[:80]
    cleaned_all = reference_answer.strip()
    return cleaned_all[:80] if cleaned_all else None


async def list_run_steps(db: AsyncSession, run_id: str, actor_id: int) -> RunStepListOut:
    """列出单次运行已持久化的全部步骤快照及可分叉状态（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    rows = (
        await db.scalars(
            select(RunStepSnapshot)
            .where(
                RunStepSnapshot.run_id == run.id,
                RunStepSnapshot.owner_id == actor_id,
                RunStepSnapshot.is_deleted == 0,
            )
            .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
        )
    ).all()
    can_fork_run = run.parent_run_id is None and bool(run.session_id) and run.state in TERMINAL_STATES
    steps = [
        RunStepOut(
            id=row.id,
            run_id=row.run_id,
            step_index=int(row.step_index),
            node_name=row.node_name,
            parent_checkpoint_id=row.parent_checkpoint_id,
            has_pending_interrupt=row.pending_interrupt_json is not None,
            forkable=can_fork_run and row.pending_interrupt_json is None,
            created_at=row.create_time,
        )
        for row in rows
    ]
    return RunStepListOut(run_id=run.id, steps=steps)


async def extract_evaluation_sample(db: AsyncSession, run_id: str, actor_id: int) -> RunEvalSampleOut:
    """从单次运行直接提取原始用户输入与助手回答，生成提示词评测样本（零脱敏，严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    messages = (
        await db.scalars(
            select(AgentRunMessage)
            .where(
                AgentRunMessage.run_id == run.id,
                AgentRunMessage.owner_id == actor_id,
                AgentRunMessage.is_deleted == 0,
            )
            .order_by(AgentRunMessage.id.asc())
        )
    ).all()

    user_content: str | None = None
    assistant_content: str | None = None
    for msg in messages:
        if msg.role == MessageRole.USER.value:
            user_content = msg.content
        elif msg.role == MessageRole.ASSISTANT.value:
            assistant_content = msg.content

    question = (user_content or "").strip()
    if not question:
        raise CustomException(status_code=409, custom_code=10005, detail="该运行缺少用户输入内容，无法提取评测样本")

    reference_answer = assistant_content.strip() if assistant_content and assistant_content.strip() else None
    return RunEvalSampleOut(
        agent_id=run.agent_id,
        source_run_id=run.id,
        question=question,
        reference_answer=reference_answer,
        expected_contains=_suggest_expected_contains(reference_answer),
    )
