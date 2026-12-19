# -*- coding: utf-8 -*-
"""协作空间记忆全链路测试：群消息提炼、审核、撤回级联失效、强类型来源解析器、归档停用与 WireRequestEnricher 动态注入。"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import ModelRequest, UserPromptPart
import pytest
from sqlalchemy import select

from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryItemState,
    MemoryJobKind,
    MemoryReviewDecision,
    MemoryScopeKind,
    MemorySourceState,
    MemorySourceType,
)
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.project import Project
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.schemas.memory import MemoryReviewIn
from app.schemas.project import ProjectUpdateIn
from app.schemas.space import SpaceMessageCreateIn
from app.services.memory.hooks import (
    get_memory_wire_request_enricher,
    load_ask_user_answer_sources,
    load_run_message_sources,
    load_run_steering_sources,
    load_space_message_sources,
    register_memory_plugins,
)
from app.services.memory.protocols import MemoryProposalDraft
from app.services.memory.service import (
    MemoryActor,
    ScopeKey,
    drain_memory_jobs,
    memory_runtime_or_none,
    recall_for_run,
    review_memory_proposal,
)
from app.services.projects.service import update_project
from app.services.runtime.contracts import (
    RunSourceRecord,
    iter_run_source_extraction_listeners,
    iter_wire_request_enrichers,
)
from app.services.spaces.timeline import (
    notify_space_lifecycle,
    post_space_message,
    withdraw_space_message,
)
from tests.memory.support import OWNER, PROJECT_1, SPACE_1, StubExtractor, memory_test_env


@pytest.mark.anyio
async def test_space_memory_end_to_end_extract_withdraw_invalidation_and_wire_enricher(tmp_path: Path) -> None:
    """验证记忆全链路合龙：群消息入库→提炼→审核→撤回失效、来源解析器、RunSourceExtractionListener、归档停用及 WireRequestEnricher 动态注入。"""
    extractor = StubExtractor(
        drafts=[
            MemoryProposalDraft(
                kind="decision",
                subject="华东验收口径",
                claim="华东区月度对账统一按含税金额口径结算",
                source_refs=("S1",),
                long_term=True,
            )
        ]
    )
    prev_runtime = memory_runtime_or_none()
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        register_memory_plugins(m.deps)
        try:
            # 1) 验证 WireRequestEnricher 与 RunSourceExtractionListener 已正式挂载
            assert get_memory_wire_request_enricher() in iter_wire_request_enrichers()
            assert len(iter_run_source_extraction_listeners()) >= 1

            # 2) 群消息入库 -> 自动同事务入队 space(S) 无感提炼任务
            with tenant_scope(1):
                async with m.sessions() as db:
                    owner_user = await db.get(Admin, OWNER)
                    assert owner_user is not None
                    created = await post_space_message(
                        db,
                        SPACE_1,
                        owner_user,
                        SpaceMessageCreateIn(content="以后华东区月度对账统一按含税金额口径结算"),
                        idempotency_key=f"idem-{uuid4().hex}",
                    )
            space_msg_id = created.message.id

            with tenant_scope(1):
                async with m.sessions() as db:
                    jobs = list((await db.scalars(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.EXTRACT.value))).all())
                    assert any(
                        any(src.get("source_id") == space_msg_id for src in (job.payload or {}).get("sources", []))
                        for job in jobs
                    )
                    # 验证 space_message 解析器通过 load_space_messages_by_ids 返回有效人类消息
                    resolved_space_snips = await load_space_message_sources(db, [{"source_type": "space_message", "source_id": space_msg_id}])
                    assert len(resolved_space_snips) == 1
                    assert "含税金额口径结算" in resolved_space_snips[0].text

            # 3) 后台排空提炼任务 -> space(S) 产生 pending_review 建议
            await drain_memory_jobs(m.deps)
            with tenant_scope(1):
                async with m.sessions() as db:
                    proposal = await db.scalar(select(MemoryItem).where(MemoryItem.subject == "华东验收口径"))
                    assert proposal is not None
                    assert proposal.state == MemoryItemState.PENDING_REVIEW.value
                    proposal_id = int(proposal.id)
                    proposal_rev = int(proposal.revision)

                # 群管理员审核通过 -> ACTIVE 并排空索引任务
                async with m.sessions() as db:
                    reviewed = await review_memory_proposal(
                        db,
                        MemoryActor(tenant_id=1, user_id=OWNER),
                        proposal_id,
                        proposal_rev,
                        MemoryReviewIn(decision=MemoryReviewDecision.APPROVE),
                    )
                    assert reviewed.state == MemoryItemState.ACTIVE
            await drain_memory_jobs(m.deps)

            # 4) 验证 WireRequestEnricher 对空间运行与只读子代理出站副本注入，且绝不污染原始 messages
            space_run_id = await m.make_run(space_id=SPACE_1, agent_id=None)
            child_run_id = await m.make_run(parent_run_id=space_run_id, space_id=SPACE_1, agent_id=101)
            with tenant_scope(1):
                async with m.sessions() as db:
                    space_run = await db.get(AgentRun, space_run_id)
                    child_run = await db.get(AgentRun, child_run_id)
                    assert space_run is not None and child_run is not None

            from app.services.harness.context import assemble_model_request_context

            original_msgs = [ModelRequest(parts=[UserPromptPart(content="华东区月度对账口径是什么")])]
            enricher = get_memory_wire_request_enricher()
            space_frags = await enricher.provide_fragments(space_run, original_msgs, context_window=32_768)
            child_frags = await enricher.provide_fragments(child_run, original_msgs, context_window=32_768)
            enriched_space = assemble_model_request_context(
                base_messages=original_msgs,
                extra_fragments=space_frags,
                context_window=32_768,
            ).messages
            enriched_child = assemble_model_request_context(
                base_messages=original_msgs,
                extra_fragments=child_frags,
                context_window=32_768,
            ).messages

            assert len(original_msgs) == 1  # 原消息列表绝不被污染
            assert len(enriched_space) == 2 and enriched_space[-1] is original_msgs[-1]
            assert len(enriched_child) == 2 and enriched_child[-1] is original_msgs[-1]
            injected_part = enriched_space[0].parts[0]
            assert isinstance(injected_part, UserPromptPart) and isinstance(injected_part.content, str)
            assert "含税金额口径结算" in injected_part.content

            # 5) 撤回群消息 -> 级联失效证据、触发索引清理，且召回与出站增强器立刻不再返回该记忆
            with tenant_scope(1):
                async with m.sessions() as db:
                    await withdraw_space_message(db, SPACE_1, space_msg_id, OWNER)

            with tenant_scope(1):
                async with m.sessions() as db:
                    ev_states = list((await db.scalars(select(MemoryEvidence.source_state).where(MemoryEvidence.source_id == space_msg_id))).all())
                    assert ev_states and all(st == MemorySourceState.WITHDRAWN.value for st in ev_states)
                    # 已撤回消息不再被 space_message 解析器返回
                    assert await load_space_message_sources(db, [{"source_type": "space_message", "source_id": space_msg_id}]) == []

            recalled_after = await recall_for_run(m.deps, space_run_id, tenant_id=1, query="华东区月度对账口径", context_window=32_768)
            assert recalled_after.items == ()
            frags_after = await enricher.provide_fragments(space_run, original_msgs, context_window=32_768)
            assert frags_after == []
            reused_after = assemble_model_request_context(
                base_messages=original_msgs,
                extra_fragments=frags_after,
                context_window=32_768,
            ).messages
            assert list(reused_after) == original_msgs

            # 6) 验证 RunSourceExtractionListener 与强类型分流来源解析器覆盖用户输入、/steer 与 AskUser
            personal_run_id = await m.make_run(agent_id=None, session_id=str(uuid4()))
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    p_run = await db.get(AgentRun, personal_run_id)
                    assert p_run is not None
                    u_msg = AgentRunMessage(run_id=personal_run_id, owner_id=OWNER, role=MessageRole.USER.value, content="以后周报先列风险项")
                    steer_uuid = str(uuid4())
                    steer_ev = AgentRunEvent(
                        run_id=personal_run_id,
                        sequence=1,
                        event_type=RunEventType.USER_STEERING.value,
                        state=RunState.RUNNING,
                        content="补充要求：金额保留两位小数",
                        details={"version": 1, "steering_id": steer_uuid},
                    )
                    ask_intr = RunInterrupt(
                        id=str(uuid4()),
                        run_id=personal_run_id,
                        owner_id=OWNER,
                        checkpoint_id="cp-ask-1",
                        kind=InterruptKind.USER_QUESTION.value,
                        payload={"question": "输出语言？"},
                        resolution={"text": "全部使用简体中文输出"},
                        state=InterruptState.RESOLVED.value,
                    )
                    db.add_all([u_msg, steer_ev, ask_intr])
                    await db.flush()

                    # 以 harness/engine.py & harness/loop.py 强类型 RunSourceRecord 真实发射形态入队（含兼容映射形态）
                    for listener in iter_run_source_extraction_listeners():
                        await listener(
                            db,
                            p_run,
                            [
                                RunSourceRecord(source_type="user_prompt", source_id=str(u_msg.id), run_id=personal_run_id),
                                RunSourceRecord(source_type="user_steering", source_id=steer_uuid, run_id=personal_run_id),
                                RunSourceRecord(source_type="ask_user_answer", source_id=ask_intr.id, run_id=personal_run_id),
                            ],
                        )
                    await db.flush()
                    extract_job = await db.scalar(
                        select(MemoryJob)
                        .where(MemoryJob.kind == MemoryJobKind.EXTRACT.value, MemoryJob.tenant_id == 1)
                        .order_by(MemoryJob.id.desc())
                        .limit(1)
                    )
                    assert extract_job is not None
                    queued_sources = list((extract_job.payload or {}).get("sources") or ())
                    queued_pairs = {(str(s.get("source_type")), str(s.get("source_id"))) for s in queued_sources}
                    assert (MemorySourceType.RUN_MESSAGE.value, str(u_msg.id)) in queued_pairs
                    assert (MemorySourceType.RUN_STEERING.value, str(steer_ev.id)) in queued_pairs
                    assert (MemorySourceType.ASK_USER_ANSWER.value, str(ask_intr.id)) in queued_pairs
                    assert all(not str(s.get("source_id")).startswith(("event:", "interrupt:")) for s in queued_sources)

                    snips = [
                        *(
                            await load_run_message_sources(
                                db,
                                [s for s in queued_sources if s.get("source_type") == MemorySourceType.RUN_MESSAGE.value],
                            )
                        ),
                        *(
                            await load_run_steering_sources(
                                db,
                                [s for s in queued_sources if s.get("source_type") == MemorySourceType.RUN_STEERING.value],
                            )
                        ),
                        *(
                            await load_ask_user_answer_sources(
                                db,
                                [s for s in queued_sources if s.get("source_type") == MemorySourceType.ASK_USER_ANSWER.value],
                            )
                        ),
                    ]
                    joined_snips = "\n".join(s.text for s in snips)
                    assert "以后周报先列风险项" in joined_snips
                    assert "金额保留两位小数" in joined_snips
                    assert "全部使用简体中文输出" in joined_snips

            # 7) 验证空间归档与项目归档监听器立即停用对应 MemoryScope 可见性
            await m.seed_item(ScopeKey.project(PROJECT_1), "项目一规范：必须附带单测")
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    await notify_space_lifecycle(db, tenant_id=1, space_id=SPACE_1, event="archived")
                async with m.sessions() as db:
                    proj = await db.get(Project, PROJECT_1)
                    assert proj is not None
                    await update_project(db, PROJECT_1, ProjectUpdateIn(archived=True), OWNER, expected_version=proj.version)
                async with m.sessions() as db:
                    space_scope = await db.scalar(
                        select(MemoryScope).where(MemoryScope.kind == MemoryScopeKind.SPACE.value, MemoryScope.subject_key == SPACE_1)
                    )
                    proj_scope = await db.scalar(
                        select(MemoryScope).where(MemoryScope.kind == MemoryScopeKind.PROJECT.value, MemoryScope.subject_key == PROJECT_1)
                    )
                    assert space_scope is not None and space_scope.archived is True
                    assert proj_scope is not None and proj_scope.archived is True

            # 8) 验证 disabled 关闭时对称注销出站增强器与监听器
            disabled_deps = replace(m.deps, settings=replace(m.deps.settings, enabled=False))
            register_memory_plugins(disabled_deps)
            assert get_memory_wire_request_enricher() not in iter_wire_request_enrichers()
            assert len(iter_run_source_extraction_listeners()) == 0
        finally:
            if prev_runtime is not None:
                register_memory_plugins(prev_runtime)
            else:
                register_memory_plugins(m.deps)
