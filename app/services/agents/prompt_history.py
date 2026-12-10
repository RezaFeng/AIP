# -*- coding: utf-8 -*-
"""智能体系统指令版本查看、差异比对、运行快照查询与并发双版本对比评测服务。"""

import asyncio
from difflib import unified_diff
from time import monotonic
from typing import Any
from uuid import uuid4

from langchain_core.messages import HumanMessage, SystemMessage
from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.models.agent import AgentRevision, PromptEvaluation
from app.models.auth import Admin
from app.models.provider import ProviderConnection
from app.models.run import AgentRun
from app.schemas.agent import PromptCompareIn, PromptReviewIn
from app.services.agents.revisions import read_agent_revision
from app.services.agents.service import get_owned_agent, require_available_text_model
from app.services.agents.spec import render_agent_prompt
from app.services.providers.availability import list_eligible_text_models
from app.services.providers.gateway import build_chat_model, load_model_endpoints

_MAX_CONCURRENT_EVAL_CALLS = 4


async def read_version(db: AsyncSession, agent_id: int, version: int) -> AgentRevision:
    """在已授权的 Agent 下读取指定不可变修订版本。"""
    return await read_agent_revision(db, agent_id, version)


def _report_data(row: PromptEvaluation) -> dict[str, Any]:
    return dict(id=row.id, saved_at=row.saved_at.isoformat(), revision=row.revision, **row.report)


async def get_prompt_version_detail(
    db: AsyncSession,
    agent_id: int,
    version: int,
    actor_id: int,
    *,
    base: int | None = None,
    is_admin: bool = False,
) -> dict[str, Any]:
    """从不可变修订表读取系统指令正文并可选与基准版本按行 Diff。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    record = await read_version(db, agent_id, version)
    diff = ""
    if base is not None:
        previous = await read_version(db, agent_id, base)
        diff = "\n".join(
            unified_diff(
                previous.prompt_content.split("\n"),
                record.prompt_content.split("\n"),
                fromfile=f"v{base}",
                tofile=f"v{version}",
                lineterm="",
            )
        )
    return {
        "version": version,
        "latest": agent.prompt_version,
        "published_revision": agent.published_revision,
        "editor_id": record.editor_id,
        "saved_at": record.published_at.isoformat(),
        "digest": record.prompt_digest,
        "spec_hash": record.spec_hash,
        "change_note": record.change_note,
        "content": record.prompt_content,
        "diff": diff,
    }


async def get_run_prompt_snapshot(
    db: AsyncSession,
    agent_id: int,
    run_id: str,
    actor_id: int,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """只向同时有权管理 Agent 且拥有该 Run 的用户返回历史系统指令快照。"""
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    run = await db.scalar(
        select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.agent_id == agent_id,
            AgentRun.owner_id == actor_id,
            AgentRun.is_deleted == 0,
        )
    )
    if run is None:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    return {"version": run.prompt_version, "content": run.agent_system_prompt}


async def list_prompt_evaluations(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    *,
    page: int = 1,
    is_admin: bool = False,
) -> dict[str, Any]:
    """按保存时间倒序分页读取指定 Agent 的指令对比评测报告。"""
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    rows = list(
        (
            await db.scalars(
                select(PromptEvaluation)
                .where(PromptEvaluation.agent_id == agent_id)
                .order_by(PromptEvaluation.saved_at.desc(), PromptEvaluation.id.desc())
                .offset((page - 1) * 5)
                .limit(6)
            )
        ).all()
    )
    return {"items": [_report_data(row) for row in rows[:5]], "has_more": len(rows) > 5}


async def review_prompt_evaluation(
    db: AsyncSession,
    agent_id: int,
    report_id: str,
    actor_id: int,
    body: PromptReviewIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """记录人工复核判定，使用乐观锁防止并发复核互相覆盖。"""
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    row = await db.scalar(
        select(PromptEvaluation).where(PromptEvaluation.id == report_id, PromptEvaluation.agent_id == agent_id)
    )
    if row is None:
        raise CustomException(status_code=404, custom_code=10002, detail="评测不存在")
    samples = row.report["samples"]
    if body.sample >= len(samples):
        raise CustomException(status_code=422, custom_code=10005, detail="样本不存在")
    answer = next((item for item in samples[body.sample]["answers"] if item["version"] == body.version), None)
    if answer is None or answer["error"]:
        raise CustomException(status_code=422, custom_code=10005, detail="未取得可复核的回答")
    answer["manual_pass"] = body.passed
    changed = await db.execute(
        update(PromptEvaluation)
        .where(
            PromptEvaluation.id == report_id,
            PromptEvaluation.agent_id == agent_id,
            PromptEvaluation.revision == body.expected_revision,
        )
        .values(report=row.report, revision=PromptEvaluation.revision + 1)
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="报告已更新，请刷新后复核")
    await db.commit()
    await db.refresh(row)
    return _report_data(row)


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


async def compare_samples(model: Any, versions: list[tuple[int, str]], timeout: float, samples: list[Any]) -> list[dict[str, Any]]:
    """并发在多样本上执行双版本指令对比评测，并记录首字延迟 ttft_ms 与总耗时。"""
    semaphore = asyncio.Semaphore(_MAX_CONCURRENT_EVAL_CALLS)
    tasks = []
    for sample in samples:
        question = HumanMessage(content=sample.question)
        for version, content in versions:
            tasks.append(
                _invoke_eval_once(
                    model,
                    version=version,
                    system_prompt=content,
                    question=question,
                    expected_contains=sample.expected_contains,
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
        expected = f"回答包含「{sample.expected_contains}」" if sample.expected_contains is not None else "人工判读"
        results.append(
            {
                "label": f"样本 {index + 1}",
                "question": sample.question,
                "expected_contains": sample.expected_contains,
                "expected": expected,
                "answers": answers,
            }
        )
    return results


async def run_prompt_evaluation(
    db: AsyncSession,
    agent_id: int,
    actor_id: int,
    body: PromptCompareIn,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """固定模型参数与测试样本，并发执行两版指令对比评测并持久化报告。"""
    agent = await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    if body.base == body.candidate:
        raise CustomException(status_code=422, custom_code=10005, detail="请选择两个不同的版本")
    actor = await db.get(Admin, actor_id)
    actor_name = actor.username if actor is not None else None
    versions: list[tuple[int, str]] = []
    for number in (body.base, body.candidate):
        row = await read_version(db, agent_id, number)
        rev_spec = row.spec if isinstance(row.spec, dict) else {}
        enabled_vars = (
            rev_spec.get("prompt_variables")
            if "prompt_variables" in rev_spec
            else (agent.prompt_variables or ())
        )
        rendered = render_agent_prompt(
            row.prompt_content,
            agent_name=str(rev_spec.get("name") or agent.name),
            user_name=actor_name,
            enabled_variables=enabled_vars or (),
        )
        versions.append((number, rendered))

    cap = min(agent.max_output_tokens or 512, 512)
    if agent.default_model_id is not None:
        model = await require_available_text_model(db, agent.default_model_id, cap, agent.thinking_mode)
    else:
        eligible = await list_eligible_text_models(db, default_max_output_tokens=cap)
        if not eligible:
            raise CustomException(status_code=409, custom_code=10005, detail="当前无可用的文本模型用于评测")
        model = await require_available_text_model(db, eligible[0][0].id, cap, agent.thinking_mode)
    provider = await db.get(ProviderConnection, model.provider_id)
    assert provider is not None
    endpoints = await load_model_endpoints(db, model, provider)
    if not endpoints:
        raise CustomException(status_code=409, custom_code=10005, detail="当前模型暂无可用推理节点")
    adapter = build_chat_model(
        model,
        provider,
        endpoints=endpoints,
        temperature=agent.temperature,
        max_output_tokens=cap,
        thinking_mode=agent.thinking_mode,
    )
    timeout = min(agent.model_timeout_seconds or 30, provider.first_token_timeout_seconds, 30)
    report: dict[str, Any] = {
        "base": body.base,
        "candidate": body.candidate,
        "suite": "custom-input-v2",
        "model_id": model.id,
        "model_name": model.external_id,
        "provider_id": provider.id,
        "temperature": str(agent.temperature),
        "thinking_mode": agent.thinking_mode,
        "max_output_tokens": cap,
        "timeout_seconds": timeout,
    }
    await db.commit()
    report["samples"] = await compare_samples(adapter, versions, timeout, body.samples)
    await get_owned_agent(db, agent_id, actor_id, is_admin=is_admin)
    entry = PromptEvaluation(id=str(uuid4()), agent_id=agent_id, report=report)
    db.add(entry)
    await db.commit()
    return _report_data(entry)
