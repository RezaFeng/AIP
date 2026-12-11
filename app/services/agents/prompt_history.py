# -*- coding: utf-8 -*-
"""智能体双修订版异步对比评测与人工复核服务（Worker 驱动）。"""

import asyncio
from contextlib import suppress
from datetime import timedelta
from time import monotonic
from typing import Any
from uuid import uuid4

from langchain_core.messages import HumanMessage, SystemMessage
from loguru import logger
from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.agent import EvaluationState
from app.models.agent import AgentConfig, PromptEvaluation
from app.models.base import shanghai_now
from app.models.provider import ProviderConnection
from app.schemas.agent import (
    AgentEvaluationCreateIn,
    AgentEvaluationOut,
    AgentEvaluationPageOut,
    EvaluationSampleReviewIn,
)
from app.services.agents.revisions import read_agent_revision
from app.services.agents.service import get_owned_agent, require_available_text_model
from app.services.providers.availability import list_eligible_text_models
from app.services.providers.gateway import build_chat_model
from app.services.runs.streaming.bus import notify_worker_wakeup

_MAX_CONCURRENT_EVAL_CALLS = 4
_EVAL_LEASE_SECONDS = 300
_EVAL_HEARTBEAT_SECONDS = 15.0


def _serialize_evaluation(row: PromptEvaluation) -> AgentEvaluationOut:
    report = dict(row.report or {})
    return AgentEvaluationOut(
        id=row.id,
        agent_id=row.agent_id,
        state=EvaluationState(row.state),
        base_revision=row.source_revision if row.source_revision is not None else report.get("base"),
        candidate_revision=row.target_revision if row.target_revision is not None else report.get("candidate"),
        version=row.revision,
        error_message=row.error_message,
        report=report,
        started_at=row.started_at,
        finished_at=row.finished_at,
        created_at=row.saved_at,
    )


async def enqueue_agent_evaluation(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: AgentEvaluationCreateIn,
    *,
    idempotency_key: str,
    is_admin: bool = False,
    redis_enabled: bool = False,
) -> tuple[AgentEvaluationOut, bool]:
    """幂等提交异步修订版对比评测任务，立即入队等待 Worker 执行。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    if body.base_revision == body.candidate_revision:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="请选择两个不同的修订版本")

    existing = await db.scalar(
        select(PromptEvaluation).where(
            PromptEvaluation.agent_id == agent_id,
            PromptEvaluation.idempotency_key == idempotency_key,
        )
    )
    if existing is not None:
        return _serialize_evaluation(existing), False

    await read_agent_revision(db, agent_id, body.base_revision)
    await read_agent_revision(db, agent_id, body.candidate_revision)

    cap = min(agent.max_output_tokens or 512, 512)
    if agent.default_model_id is not None:
        model = await require_available_text_model(db, agent.default_model_id, cap, agent.thinking_mode)
    else:
        eligible = await list_eligible_text_models(db, default_max_output_tokens=cap)
        if not eligible:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="当前无可用的文本模型用于评测")
        model = await require_available_text_model(db, eligible[0][0].id, cap, agent.thinking_mode)

    provider = await db.get(ProviderConnection, model.provider_id)
    if provider is None or provider.is_deleted != 0 or provider.status != 1:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="模型所属推理通道不可用")
    timeout = min(agent.model_timeout_seconds or 30, provider.first_token_timeout_seconds, 30)

    report: dict[str, Any] = {
        "base": body.base_revision,
        "candidate": body.candidate_revision,
        "suite": "revision-eval-v2",
        "model_id": model.id,
        "model_name": model.external_id,
        "provider_id": provider.id,
        "temperature": str(agent.temperature),
        "thinking_mode": agent.thinking_mode,
        "max_output_tokens": cap,
        "timeout_seconds": timeout,
        "samples": [
            {
                "label": f"样本 {idx + 1}",
                "question": sample.question,
                "expected_contains": sample.expected_contains,
                "expected": f"回答包含「{sample.expected_contains}」" if sample.expected_contains is not None else "人工判读",
                "answers": [],
            }
            for idx, sample in enumerate(body.samples)
        ],
    }
    entry = PromptEvaluation(
        id=str(uuid4()),
        agent_id=agent_id,
        owner_id=actor_id,
        state=EvaluationState.QUEUED,
        source_revision=body.base_revision,
        target_revision=body.candidate_revision,
        idempotency_key=idempotency_key,
        report=report,
        revision=1,
    )
    db.add(entry)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        existing = await db.scalar(
            select(PromptEvaluation).where(
                PromptEvaluation.agent_id == agent_id,
                PromptEvaluation.idempotency_key == idempotency_key,
            )
        )
        if existing is not None:
            return _serialize_evaluation(existing), False
        raise
    await db.refresh(entry)
    await notify_worker_wakeup("eval_queued", redis_enabled=redis_enabled)
    return _serialize_evaluation(entry), True


async def list_agent_evaluations(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    page: int = 1,
    page_size: int = 20,
    is_admin: bool = False,
) -> AgentEvaluationPageOut:
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    total = await db.scalar(select(func.count()).select_from(PromptEvaluation).where(PromptEvaluation.agent_id == agent_id))
    rows = list(
        (
            await db.scalars(
                select(PromptEvaluation)
                .where(PromptEvaluation.agent_id == agent_id)
                .order_by(PromptEvaluation.saved_at.desc(), PromptEvaluation.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    return AgentEvaluationPageOut(
        items=[_serialize_evaluation(row) for row in rows],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_agent_evaluation(
    db: AsyncSession,
    agent_id: int,
    evaluation_id: str,
    actor_id: int,
    *,
    is_admin: bool = False,
) -> AgentEvaluationOut:
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    row = await db.scalar(
        select(PromptEvaluation).where(PromptEvaluation.id == evaluation_id, PromptEvaluation.agent_id == agent_id)
    )
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="评测任务不存在")
    return _serialize_evaluation(row)


async def cancel_agent_evaluation(
    db: AsyncSession,
    agent_id: int,
    evaluation_id: str,
    actor_id: int,
    *,
    is_admin: bool = False,
) -> AgentEvaluationOut:
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    row = await db.scalar(
        select(PromptEvaluation).where(PromptEvaluation.id == evaluation_id, PromptEvaluation.agent_id == agent_id)
    )
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="评测任务不存在")
    if row.state in {EvaluationState.COMPLETED, EvaluationState.FAILED, EvaluationState.CANCELLED}:
        return _serialize_evaluation(row)
    row.state = EvaluationState.CANCELLED
    row.finished_at = shanghai_now(naive=True)
    row.lease_owner = None
    row.lease_expires_at = None
    await db.commit()
    await db.refresh(row)
    return _serialize_evaluation(row)


async def review_evaluation_sample(
    db: AsyncSession,
    agent_id: int,
    evaluation_id: str,
    sample_index: int,
    actor_id: int,
    body: EvaluationSampleReviewIn,
    *,
    expected_version: int,
    is_admin: bool = False,
) -> AgentEvaluationOut:
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    row = await db.scalar(
        select(PromptEvaluation).where(PromptEvaluation.id == evaluation_id, PromptEvaluation.agent_id == agent_id)
    )
    if row is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="评测任务不存在")
    if row.state != EvaluationState.COMPLETED:
        raise CustomException(status_code=409, error_code="EVALUATION_NOT_COMPLETED", detail="评测尚未完成，暂不可人工复核")
    report = dict(row.report or {})
    samples = list(report.get("samples") or [])
    if sample_index < 0 or sample_index >= len(samples):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="样本不存在")
    answer = next((item for item in samples[sample_index].get("answers", []) if item.get("version") == body.revision), None)
    if answer is None or answer.get("error"):
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="未取得可复核的回答")
    answer["manual_pass"] = body.passed
    report["samples"] = samples
    changed = await db.execute(
        update(PromptEvaluation)
        .where(
            PromptEvaluation.id == evaluation_id,
            PromptEvaluation.agent_id == agent_id,
            PromptEvaluation.revision == expected_version,
        )
        .values(report=report, revision=PromptEvaluation.revision + 1)
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount != 1:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="报告版本已变化，请刷新后复核")
    await db.commit()
    await db.refresh(row)
    return _serialize_evaluation(row)


async def _invoke_eval_once(
    model: Any,
    *,
    version: int,
    system_prompt: str,
    question: HumanMessage,
    expected_contains: str | None,
    timeout: float,
    semaphore: asyncio.Semaphore,
) -> dict[str, Any]:
    async with semaphore:
        started = monotonic()
        ttft_ms: int | None = None
        result: dict[str, Any] = {
            "version": version,
            "answer": "",
            "total_tokens": None,
            "automatic_pass": None,
            "ttft_ms": None,
            "error": None,
        }
        try:
            messages = [SystemMessage(content=system_prompt), question]
            async with asyncio.timeout(timeout):
                if hasattr(model, "astream"):
                    chunks: list[str] = []
                    total_tokens: int | None = None
                    async for chunk in model.astream(messages):
                        piece = str(getattr(chunk, "text", None) or getattr(chunk, "content", "") or "")
                        if piece and ttft_ms is None:
                            ttft_ms = round((monotonic() - started) * 1000)
                        if piece:
                            chunks.append(piece)
                        usage = getattr(chunk, "usage_metadata", None) or {}
                        if usage.get("total_tokens") is not None:
                            total_tokens = int(usage["total_tokens"])
                    answer = "".join(chunks)
                    result["total_tokens"] = total_tokens
                else:
                    response = await model.ainvoke(messages)
                    answer = str(getattr(response, "text", None) or getattr(response, "content", "") or "")
                    ttft_ms = round((monotonic() - started) * 1000)
                    result["total_tokens"] = (getattr(response, "usage_metadata", None) or {}).get("total_tokens")
            result["answer"] = answer
            result["ttft_ms"] = ttft_ms
            if not answer.strip():
                result["error"] = "模型未返回正文"
            elif expected_contains is not None:
                result["automatic_pass"] = expected_contains in answer
        except Exception as exc:
            logger.warning("指令评测调用失败 error_type={}", type(exc).__name__)
            result["error"] = "模型调用超时" if isinstance(exc, TimeoutError) else "模型调用失败"
        result["elapsed_ms"] = round((monotonic() - started) * 1000)
        return result


async def compare_samples(model: Any, versions: list[tuple[int, str]], timeout: float, samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """并发在多样本上执行双修订版对比评测，并记录首字延迟 ttft_ms 与总耗时。"""
    semaphore = asyncio.Semaphore(_MAX_CONCURRENT_EVAL_CALLS)
    tasks = []
    for sample in samples:
        question = HumanMessage(content=sample["question"])
        for version, content in versions:
            tasks.append(
                _invoke_eval_once(
                    model,
                    version=version,
                    system_prompt=content,
                    question=question,
                    expected_contains=sample.get("expected_contains"),
                    timeout=timeout,
                    semaphore=semaphore,
                )
            )
    flat_answers = await asyncio.gather(*tasks)
    version_count = len(versions)
    results: list[dict[str, Any]] = []
    for index, sample in enumerate(samples):
        offset = index * version_count
        answers = list(flat_answers[offset : offset + version_count])
        results.append(
            {
                "label": sample.get("label") or f"样本 {index + 1}",
                "question": sample["question"],
                "expected_contains": sample.get("expected_contains"),
                "expected": sample.get("expected") or "人工判读",
                "answers": answers,
            }
        )
    return results


async def _watch_eval_lease_and_cancel(
    sessions: async_sessionmaker[AsyncSession],
    eval_id: str,
    worker_id: str,
    exec_task: asyncio.Task,
    *,
    lease_seconds: int = _EVAL_LEASE_SECONDS,
    poll_seconds: float = _EVAL_HEARTBEAT_SECONDS,
) -> None:
    """评测执行期间持续续租，并在用户取消或租约丢失时立即中断在飞 LLM 请求。"""
    while not exec_task.done():
        await asyncio.sleep(poll_seconds)
        if exec_task.done():
            return
        try:
            now = shanghai_now(naive=True)
            async with sessions.begin() as db:
                renewed = await db.execute(
                    update(PromptEvaluation)
                    .where(
                        PromptEvaluation.id == eval_id,
                        PromptEvaluation.state == EvaluationState.RUNNING,
                        PromptEvaluation.lease_owner == worker_id,
                    )
                    .values(lease_expires_at=now + timedelta(seconds=lease_seconds))
                    .execution_options(synchronize_session=False)
                )
            if renewed.rowcount != 1:
                exec_task.cancel()
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("评测任务 {} 续租巡检失败 error_type={}", eval_id, type(exc).__name__)


async def claim_next_evaluation(
    sessions: async_sessionmaker[AsyncSession],
    *,
    worker_id: str = "worker",
) -> str | None:
    """原子领取一条排队中或租约过期的修订对比评测任务，返回 eval_id（全方言严格 CAS）。"""
    now = shanghai_now(naive=True)
    lease_until = now + timedelta(seconds=_EVAL_LEASE_SECONDS)
    async with sessions.begin() as db:
        bind = db.get_bind()
        dialect = bind.dialect.name if bind is not None else ""
        stmt = (
            select(PromptEvaluation)
            .where(
                or_(
                    PromptEvaluation.state == EvaluationState.QUEUED,
                    (PromptEvaluation.state == EvaluationState.RUNNING)
                    & (PromptEvaluation.lease_expires_at.is_not(None))
                    & (PromptEvaluation.lease_expires_at <= now),
                )
            )
            .order_by(PromptEvaluation.saved_at.asc(), PromptEvaluation.id.asc())
            .limit(1)
        )
        if dialect in {"postgresql", "mysql", "mariadb"}:
            stmt = stmt.with_for_update(skip_locked=True)
        candidate = await db.scalar(stmt)
        if candidate is None:
            return None
        owner_cond = (
            PromptEvaluation.lease_owner == candidate.lease_owner
            if candidate.lease_owner is not None
            else PromptEvaluation.lease_owner.is_(None)
        )
        expires_cond = (
            PromptEvaluation.lease_expires_at == candidate.lease_expires_at
            if candidate.lease_expires_at is not None
            else PromptEvaluation.lease_expires_at.is_(None)
        )
        claimed = await db.execute(
            update(PromptEvaluation)
            .where(
                PromptEvaluation.id == candidate.id,
                PromptEvaluation.state == candidate.state,
                owner_cond,
                expires_cond,
            )
            .values(
                state=EvaluationState.RUNNING,
                lease_owner=worker_id,
                lease_expires_at=lease_until,
                started_at=candidate.started_at or now,
            )
            .execution_options(synchronize_session=False)
        )
        if claimed.rowcount != 1:
            return None
        return candidate.id


async def execute_claimed_evaluation(
    sessions: async_sessionmaker[AsyncSession],
    eval_id: str,
    *,
    worker_id: str = "worker",
    model_factory: Any = None,
    heartbeat_seconds: float = _EVAL_HEARTBEAT_SECONDS,
) -> PromptEvaluation | None:
    """执行已认领的修订对比评测任务（自动续租并响应用户中途取消）。"""
    try:
        async with sessions() as db:
            row = await db.get(PromptEvaluation, eval_id)
            if row is None or row.state != EvaluationState.RUNNING or row.lease_owner != worker_id:
                return None
            agent = await db.get(AgentConfig, row.agent_id)
            if agent is None or agent.is_deleted != 0:
                raise RuntimeError("智能体已删除")
            report = dict(row.report or {})
            base_rev = row.source_revision or int(report["base"])
            cand_rev = row.target_revision or int(report["candidate"])
            base_record = await read_agent_revision(db, row.agent_id, base_rev)
            cand_record = await read_agent_revision(db, row.agent_id, cand_rev)
            versions = [(base_rev, base_record.prompt_content), (cand_rev, cand_record.prompt_content)]
            samples = list(report.get("samples") or [])
            cap = int(report.get("max_output_tokens") or 512)
            timeout = float(report.get("timeout_seconds") or 30)
            model_id = report.get("model_id")
            if model_factory is not None:
                adapter = model_factory()
            else:
                model = await require_available_text_model(db, int(model_id), cap, agent.thinking_mode)
                provider = await db.get(ProviderConnection, model.provider_id)
                if provider is None or provider.is_deleted != 0 or provider.status != 1:
                    raise RuntimeError("模型所属推理通道不可用")
                adapter = build_chat_model(
                    model,
                    provider,
                    temperature=agent.temperature,
                    max_output_tokens=cap,
                    thinking_mode=agent.thinking_mode,
                )
        exec_task = asyncio.create_task(compare_samples(adapter, versions, timeout, samples))
        watcher = asyncio.create_task(
            _watch_eval_lease_and_cancel(
                sessions,
                eval_id,
                worker_id,
                exec_task,
                poll_seconds=heartbeat_seconds,
            )
        )
        try:
            evaluated_samples = await exec_task
        finally:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher
        async with sessions() as db:
            row = await db.get(PromptEvaluation, eval_id)
            if row is None or row.state == EvaluationState.CANCELLED or row.lease_owner != worker_id:
                return row
            updated_report = dict(row.report or {})
            updated_report["samples"] = evaluated_samples
            row.report = updated_report
            row.state = EvaluationState.COMPLETED
            row.error_message = None
            row.finished_at = shanghai_now(naive=True)
            row.lease_owner = None
            row.lease_expires_at = None
            await db.commit()
            await db.refresh(row)
            return row
    except asyncio.CancelledError:
        async with sessions() as db:
            row = await db.get(PromptEvaluation, eval_id)
            if row is not None and row.state == EvaluationState.CANCELLED:
                return row
        raise
    except Exception as exc:
        logger.warning("异步评测任务 {} 执行失败 error_type={}", eval_id, type(exc).__name__)
        async with sessions() as db:
            row = await db.get(PromptEvaluation, eval_id)
            if row is not None and row.state != EvaluationState.CANCELLED:
                row.state = EvaluationState.FAILED
                row.error_message = str(exc)[:512] or "评测执行失败"
                row.finished_at = shanghai_now(naive=True)
                row.lease_owner = None
                row.lease_expires_at = None
                await db.commit()
                await db.refresh(row)
            return row


async def claim_and_execute_next_evaluation(
    sessions: async_sessionmaker[AsyncSession],
    *,
    worker_id: str = "worker",
    model_factory: Any = None,
    heartbeat_seconds: float = _EVAL_HEARTBEAT_SECONDS,
) -> PromptEvaluation | None:
    """领取并执行一条排队中的智能体修订对比评测任务。"""
    eval_id = await claim_next_evaluation(sessions, worker_id=worker_id)
    if eval_id is None:
        return None
    return await execute_claimed_evaluation(
        sessions,
        eval_id,
        worker_id=worker_id,
        model_factory=model_factory,
        heartbeat_seconds=heartbeat_seconds,
    )
