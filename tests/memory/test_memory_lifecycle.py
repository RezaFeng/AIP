# -*- coding: utf-8 -*-
"""写入策略门禁、幂等与乐观锁 412、遗忘与驳回抑制墓碑、来源失效、后台提炼与任务租约测试。"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums.memory import (
    MemoryItemState,
    MemoryJobKind,
    MemoryJobState,
    MemoryKind,
    MemoryReviewDecision,
    MemoryScopeKind,
    MemorySourceType,
)
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.schemas.memory import MemoryCreateIn, MemoryForgetIn, MemoryReviewIn, MemoryReviseIn, MemoryScopeTargetIn
from app.services.memory.hooks import (
    load_ask_user_answer_sources,
    load_run_message_sources,
    load_run_steering_sources,
    register_memory_plugins,
)
from app.services.memory.jobs import (
    claim_memory_extract_job,
    claim_memory_index_job,
    drain_memory_jobs,
    execute_memory_extract_job,
    register_run_sources_for_extraction,
)
from app.services.memory.policy import decide_write_state
from app.services.memory.protocols import MemoryProposalDraft
from app.services.memory.recall import recall_for_run
from app.services.memory.service import (
    MemoryActor,
    create_memory_item,
    forget_memory_item,
    review_memory_proposal,
    revise_memory_item,
    save_memory_from_run,
)
from app.services.memory.store_pg import MemoryWriteCommand, ScopeKey, invalidate_memory_sources, load_scopes
from app.services.runtime.contracts import RunSourceRecord, iter_run_completion_hooks, iter_run_source_extraction_listeners
from tests.memory.support import OWNER, PROJECT_1, SPACE_1, StubEmbedder, StubExtractor, item_of, memory_test_env

ACTOR = MemoryActor(tenant_id=1, user_id=OWNER)
PERSONAL = MemoryScopeTargetIn(kind=MemoryScopeKind.PERSONAL)


def test_policy_gate_matrix() -> None:
    gate = decide_write_state
    assert gate("personal", "semi_auto", kind="preference", origin="tool", long_term=True, pref_key=None, has_conflict=False) == MemoryItemState.ACTIVE
    assert gate("personal", "semi_auto", kind="preference", origin="tool", long_term=False, pref_key=None, has_conflict=False) is None
    assert gate("personal", "semi_auto", kind="fact", origin="tool", long_term=True, pref_key=None, has_conflict=False) == MemoryItemState.PENDING_REVIEW
    assert gate("project", "semi_auto", kind="preference", origin="tool", long_term=True, pref_key=None, has_conflict=True) == MemoryItemState.PENDING_REVIEW
    assert gate("space", "auto", kind="preference", origin="tool", long_term=True, pref_key="x", has_conflict=False) == MemoryItemState.PENDING_REVIEW
    assert gate("personal", "off", kind="preference", origin="tool", long_term=True, pref_key=None, has_conflict=False) is None
    assert gate("personal", "review", kind="preference", origin="tool", long_term=True, pref_key="x", has_conflict=False) == MemoryItemState.PENDING_REVIEW
    assert (
        gate("agent", "semi_auto", kind="preference", origin="extractor", long_term=True, pref_key=None, has_conflict=False) == MemoryItemState.PENDING_REVIEW
    )
    assert (
        gate("agent", "semi_auto", kind="preference", origin="extractor", long_term=True, pref_key="report.order", has_conflict=False) == MemoryItemState.ACTIVE
    )


async def _create(m, content: str, *, operation_key: str | None = None, pref_key: str | None = None) -> int:
    with tenant_scope(1):
        async with m.sessions() as db:
            out = await create_memory_item(
                db,
                ACTOR,
                MemoryCreateIn(scope=PERSONAL, kind=MemoryKind.PREFERENCE, subject="周报", content=content, operation_key=operation_key, pref_key=pref_key),
            )
    return out.id


@pytest.mark.anyio
async def test_idempotent_create_and_optimistic_revise_412(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        first = await _create(m, "周报先列风险", operation_key="op-1")
        assert await _create(m, "周报先列风险", operation_key="op-1") == first
        with pytest.raises(CustomException) as reused:
            await _create(m, "周报先列进展", operation_key="op-1")
        assert reused.value.status_code == 409

        with tenant_scope(1):
            async with m.sessions() as db:
                revised = await revise_memory_item(db, ACTOR, first, 1, MemoryReviseIn(content="周报先列风险与阻塞"))
            assert revised.revision == 2 and revised.content == "周报先列风险与阻塞"
            async with m.sessions() as db:
                with pytest.raises(CustomException) as stale:
                    await revise_memory_item(db, ACTOR, first, 1, MemoryReviseIn(content="旧版本覆盖"))
            assert stale.value.status_code == 412

        await drain_memory_jobs(m.deps)
        run = await m.make_run(agent_id=None)
        result = await recall_for_run(m.deps, run, tenant_id=1, query="周报阻塞", context_window=32_768)
        assert [(i.item_id, i.revision, i.content) for i in result.items] == [(first, 2, "周报先列风险与阻塞")]


@pytest.mark.anyio
async def test_forget_clears_content_tombstones_and_blocks_reextraction(tmp_path: Path) -> None:
    extractor = StubExtractor()
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        run = await m.make_run(agent_id=None, user_text="以后周报都先列风险")
        extractor.drafts = [
            MemoryProposalDraft(kind="preference", subject="周报", claim="周报先列风险", source_refs=("S1",), long_term=True, pref_key="report.order")
        ]
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                assert await register_run_sources_for_extraction(db, await db.get(AgentRun, run), settings=m.deps.settings)
        await drain_memory_jobs(m.deps)
        with tenant_scope(1):
            async with m.sessions() as db:
                item = await db.scalar(select(MemoryItem).where(MemoryItem.state == MemoryItemState.ACTIVE.value))
                assert item is not None and item.origin == "extractor" and item.content == "周报先列风险"
                assert item.search_text and "周报先列风险" in item.search_text
            async with m.sessions() as db:
                forgotten = await forget_memory_item(db, ACTOR, item.id, item.revision, MemoryForgetIn(note="不再需要"))
        assert forgotten.state == MemoryItemState.FORGOTTEN and forgotten.content == "" and not forgotten.recallable
        with tenant_scope(1):
            async with m.sessions() as db:
                refreshed = await db.get(MemoryItem, item.id)
                assert refreshed is not None and refreshed.search_text == "" and refreshed.embedding is None and refreshed.embedding_key is None
                tombstones = (await db.scalars(select(MemoryEvidence).where(MemoryEvidence.item_id == item.id))).all()
                assert tombstones and all(t.suppressed and t.suppression_reason == "forgotten" for t in tombstones)

        rerun = await m.make_run(agent_id=None, user_text="以后周报都先列风险")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                rerun_row = await db.get(AgentRun, rerun)
                assert await register_run_sources_for_extraction(db, rerun_row, settings=m.deps.settings)
        calls_before = len(extractor.calls)
        await drain_memory_jobs(m.deps)
        assert len(extractor.calls) == calls_before + 1
        with tenant_scope(1):
            async with m.sessions() as db:
                assert await db.scalar(select(MemoryItem.id).where(MemoryItem.state == MemoryItemState.ACTIVE.value)) is None
        recall = await recall_for_run(m.deps, rerun, tenant_id=1, query="周报风险", context_window=None)
        assert recall.items == ()


@pytest.mark.anyio
async def test_rejected_proposal_suppresses_identical_reproposal(tmp_path: Path) -> None:
    extractor = StubExtractor(drafts=[MemoryProposalDraft(kind="fact", subject="经营收入", claim="经营收入按实际到账计", source_refs=("S1",), long_term=True)])
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        for text in ("经营收入按实际到账算", "再说一次：经营收入按实际到账算"):
            run = await m.make_run(agent_id=None, user_text=text)
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    await register_run_sources_for_extraction(db, await db.get(AgentRun, run), settings=m.deps.settings)
            await drain_memory_jobs(m.deps)
            with tenant_scope(1):
                async with m.sessions() as db:
                    pending = (await db.scalars(select(MemoryItem).where(MemoryItem.state == MemoryItemState.PENDING_REVIEW.value))).all()
                    if text.startswith("经营"):
                        assert len(pending) == 1 and pending[0].origin == "extractor"
                        async with m.sessions() as review_db:
                            rejected = await review_memory_proposal(
                                review_db, ACTOR, pending[0].id, pending[0].revision, MemoryReviewIn(decision=MemoryReviewDecision.REJECT)
                            )
                        assert rejected.state == MemoryItemState.REJECTED
                    else:
                        assert pending == []


@pytest.mark.anyio
async def test_save_memory_tool_policy_and_subagent_forbidden(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        run = await m.make_run(agent_id=1, project_id=PROJECT_1, user_text="以后周报都先列风险")
        child = await m.make_run(agent_id=12, parent_run_id=run, session_id=None)
        space_run = await m.make_run(agent_id=None, space_id=SPACE_1, session_id="t", triggered_by_user_id=OWNER)
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                row = await db.get(AgentRun, run)
                pref = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="preference", subject="周报", content="先列风险"),
                    agent_specific=False,
                    long_term=True,
                    settings=m.deps.settings,
                )
                fact = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="fact", subject="口径", content="按含税金额"),
                    agent_specific=False,
                    long_term=True,
                    settings=m.deps.settings,
                )
                temp = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="preference", subject="语言", content="英文"),
                    agent_specific=False,
                    long_term=False,
                    settings=m.deps.settings,
                )
                exp = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="preference", subject="报表", content="先列差额"),
                    agent_specific=True,
                    long_term=True,
                    settings=m.deps.settings,
                )
                assert pref.outcome == "active" and fact.outcome == "pending_review" and temp.outcome == "skipped" and temp.item is None
                scopes = await load_scopes(db, 1, [ScopeKey.project(PROJECT_1), ScopeKey.project_agent(PROJECT_1, 1)])
                assert item_of(pref).scope_id == scopes[ScopeKey.project(PROJECT_1)].id
                assert item_of(exp).scope_id == scopes[ScopeKey.project_agent(PROJECT_1, 1)].id
                evidence = await db.scalar(select(MemoryEvidence).where(MemoryEvidence.item_id == item_of(pref).id))
                assert evidence.source_type == MemorySourceType.RUN_MESSAGE.value

                with pytest.raises(CustomException) as forbidden:
                    await save_memory_from_run(
                        db,
                        await db.get(AgentRun, child),
                        MemoryWriteCommand(kind="preference", subject="x", content="y"),
                        agent_specific=False,
                        long_term=True,
                        settings=m.deps.settings,
                    )
                assert forbidden.value.status_code == 403

                group = await save_memory_from_run(
                    db,
                    await db.get(AgentRun, space_run),
                    MemoryWriteCommand(kind="preference", subject="验收", content="周五验收"),
                    agent_specific=False,
                    long_term=True,
                    settings=m.deps.settings,
                )
                assert group.outcome == "pending_review"
            personal = await m.scope_of(ScopeKey.personal(OWNER))
            async with m.sessions() as db:
                leaked = await db.scalar(select(MemoryItem.id).where(MemoryItem.scope_id == personal.id))
                assert leaked is None


@pytest.mark.anyio
async def test_source_withdrawal_stops_recall_and_invalidates_pending(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        run = await m.make_run(agent_id=None, user_text="以后周报都先列风险")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                row = await db.get(AgentRun, run)
                active = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="preference", subject="周报", content="先列风险"),
                    agent_specific=False,
                    long_term=True,
                    settings=m.deps.settings,
                )
                pending = await save_memory_from_run(
                    db,
                    row,
                    MemoryWriteCommand(kind="fact", subject="客户", content="华东客户按含税"),
                    agent_specific=False,
                    long_term=True,
                    settings=m.deps.settings,
                )
                message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run))
        await drain_memory_jobs(m.deps)
        assert [i.item_id for i in (await recall_for_run(m.deps, run, tenant_id=1, query="周报", context_window=None)).items] == [item_of(active).id]
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                affected = await invalidate_memory_sources(db, tenant_id=1, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=[str(message_id)])
                assert affected == [item_of(active).id]
            async with m.sessions() as db:
                assert (await db.get(MemoryItem, item_of(pending).id)).state == MemoryItemState.INVALIDATED.value
        assert (await recall_for_run(m.deps, run, tenant_id=1, query="周报", context_window=None)).items == ()


@pytest.mark.anyio
async def test_job_lease_single_winner_expiry_reclaim_and_stale_token_rejected(tmp_path: Path) -> None:
    extractor = StubExtractor(
        drafts=[MemoryProposalDraft(kind="preference", subject="语言", claim="回答用中文", source_refs=("S1",), long_term=True, pref_key="answer.language")]
    )
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        run = await m.make_run(agent_id=None, user_text="以后都用中文回答")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                await register_run_sources_for_extraction(db, await db.get(AgentRun, run), settings=m.deps.settings)
                assert not await register_run_sources_for_extraction(db, await db.get(AgentRun, run), settings=m.deps.settings)
        first = await claim_memory_extract_job(m.deps, "w1")
        assert first is not None and first.attempts == 1
        assert await claim_memory_extract_job(m.deps, "w2") is None
        assert await claim_memory_index_job(m.deps, "w2") is None
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                job = await db.get(MemoryJob, first.job_id)
                job.lease_expires_at = shanghai_now(naive=True)
        second = await claim_memory_extract_job(m.deps, "w2")
        assert second is not None and second.lease_token != first.lease_token and second.attempts == 2
        await execute_memory_extract_job(m.deps, first, "w1")
        with tenant_scope(1):
            async with m.sessions() as db:
                assert await db.scalar(select(MemoryItem.id)) is None
                assert (await db.get(MemoryJob, first.job_id)).state == MemoryJobState.CLAIMED.value
        await execute_memory_extract_job(m.deps, second, "w2")
        with tenant_scope(1):
            async with m.sessions() as db:
                items = (await db.scalars(select(MemoryItem))).all()
                assert len(items) == 1 and items[0].state == MemoryItemState.ACTIVE.value
                assert (await db.get(MemoryJob, second.job_id)).state == MemoryJobState.DONE.value
                index_jobs = (await db.scalars(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.INDEX.value))).all()
                assert len(index_jobs) == 1
        assert m.resolver.background_calls and all(m.resolver.background_calls)


@pytest.mark.anyio
async def test_extraction_failure_retries_with_backoff_then_fails(tmp_path: Path) -> None:
    class Boom:
        name = "boom"
        version = "v1"

        async def extract(self, batch):
            raise RuntimeError("upstream down")

    async with memory_test_env(tmp_path, extractor=Boom()) as m:
        run = await m.make_run(agent_id=None, user_text="以后都用中文回答")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                await register_run_sources_for_extraction(db, await db.get(AgentRun, run), settings=m.deps.settings)
        claim = await claim_memory_extract_job(m.deps, "w1")
        assert claim is not None
        await execute_memory_extract_job(m.deps, claim, "w1")
        with tenant_scope(1):
            async with m.sessions() as db:
                job = await db.get(MemoryJob, claim.job_id)
                assert job.state == MemoryJobState.PENDING.value and job.last_error == "RuntimeError" and job.due_at > shanghai_now(naive=True)


@pytest.mark.anyio
async def test_learning_off_and_subagent_runs_register_no_extraction(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path, extractor=StubExtractor()) as m:
        parent = await m.make_run(agent_id=1, user_text="以后都用中文")
        child = await m.make_run(agent_id=12, parent_run_id=parent, session_id=None, user_text="子任务")
        space_run = await m.make_run(agent_id=None, space_id=SPACE_1, session_id="t", user_text="群发言", triggered_by_user_id=OWNER)
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                assert not await register_run_sources_for_extraction(db, await db.get(AgentRun, child), settings=m.deps.settings)
                assert not await register_run_sources_for_extraction(db, await db.get(AgentRun, space_run), settings=m.deps.settings)
                scope = await db.merge(await m.scope_of(ScopeKey.personal(OWNER)))
                scope.settings = {"learning_mode": "off"}
            async with m.sessions.begin() as db:
                assert not await register_run_sources_for_extraction(db, await db.get(AgentRun, parent), settings=m.deps.settings)


@pytest.mark.anyio
async def test_enabled_since_at_watermark_filters_stale_sources(tmp_path: Path) -> None:
    extractor = StubExtractor(
        drafts=[MemoryProposalDraft(kind="preference", subject="语言", claim="以后用中文", source_refs=("S1",), long_term=True, pref_key="lang")]
    )
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        old_run = await m.make_run(agent_id=None, user_text="旧消息：以后用中文")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope = await m.scope_of(ScopeKey.personal(OWNER))
                scope_row = await db.get(MemoryScope, scope.id)
                assert scope_row is not None
                # 将启用水位设置在旧消息之后 10 分钟
                scope_row.enabled_since_at = shanghai_now(naive=True) + timedelta(minutes=10)
            async with m.sessions.begin() as db:
                assert await register_run_sources_for_extraction(db, await db.get(AgentRun, old_run), settings=m.deps.settings)
        await drain_memory_jobs(m.deps)
        assert extractor.calls == []
        with tenant_scope(1):
            async with m.sessions() as db:
                job = await db.scalar(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.EXTRACT.value))
                assert job is not None and job.state == MemoryJobState.SKIPPED.value

        # 水位早于消息发生时间时正常放行提炼
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope_row = await db.get(MemoryScope, scope.id)
                assert scope_row is not None
                scope_row.enabled_since_at = shanghai_now(naive=True) - timedelta(minutes=10)
                scope_row.policy_version = int(scope_row.policy_version) + 1
            async with m.sessions.begin() as db:
                assert await register_run_sources_for_extraction(db, await db.get(AgentRun, old_run), settings=m.deps.settings)
        await drain_memory_jobs(m.deps)
        assert len(extractor.calls) == 1


@pytest.mark.anyio
async def test_single_enqueue_dedupe_and_strongly_typed_source_loaders(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        register_memory_plugins(m.deps)
        # 确认运行完成钩子已彻底移除，避免与来源监听器双重入队
        assert not any(getattr(h, "__name__", "") == "_memory_run_completion_hook" for h in iter_run_completion_hooks())

        run_id = await m.make_run(agent_id=None, user_text="以后周报先列风险")
        steer_uuid = str(uuid4())
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                run = await db.get(AgentRun, run_id)
                assert run is not None
                msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_id))
                steer_ev = AgentRunEvent(
                    run_id=run_id,
                    sequence=1,
                    event_type=RunEventType.USER_STEERING.value,
                    state=RunState.RUNNING,
                    content="补充：保留两位小数",
                    details={"version": 1, "steering_id": steer_uuid},
                )
                ask_intr = RunInterrupt(
                    id=str(uuid4()),
                    run_id=run_id,
                    owner_id=OWNER,
                    checkpoint_id="cp-ask",
                    kind=InterruptKind.USER_QUESTION.value,
                    payload={"question": "语言？"},
                    resolution={"text": "简体中文"},
                    state=InterruptState.RESOLVED.value,
                )
                db.add_all([steer_ev, ask_intr])
                await db.flush()

                # 1) 同一运行用户提问通过 listener 与 register_run_sources_for_extraction 只会产生 1 条 EXTRACT 任务
                for listener in iter_run_source_extraction_listeners():
                    await listener(db, run, [RunSourceRecord(source_type="user_prompt", source_id=str(msg_id), run_id=run_id)])
                assert not await register_run_sources_for_extraction(db, run, settings=m.deps.settings)
                extract_jobs = (await db.scalars(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.EXTRACT.value))).all()
                assert len(extract_jobs) == 1
                assert extract_jobs[0].payload["sources"] == [
                    {"source_type": MemorySourceType.RUN_MESSAGE.value, "source_id": str(msg_id), "source_version": run_id}
                ]

                # 2) steer 与 ask_user 入队携带强类型 source_type + 规范 ID（无 event:/interrupt: 前缀）
                for listener in iter_run_source_extraction_listeners():
                    await listener(
                        db,
                        run,
                        [
                            RunSourceRecord(source_type="user_steering", source_id=steer_uuid, run_id=run_id),
                            RunSourceRecord(source_type="ask_user_answer", source_id=ask_intr.id, run_id=run_id),
                        ],
                    )
                all_jobs = (await db.scalars(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.EXTRACT.value).order_by(MemoryJob.id.asc()))).all()
                assert len(all_jobs) == 2
                typed_sources = {(s["source_type"], s["source_id"]) for s in all_jobs[1].payload["sources"]}
                assert typed_sources == {
                    (MemorySourceType.RUN_STEERING.value, str(steer_ev.id)),
                    (MemorySourceType.ASK_USER_ANSWER.value, str(ask_intr.id)),
                }

                # 3) 强类型加载器按规范 ID 精确加载
                m_snips = await load_run_message_sources(db, [{"source_id": str(msg_id)}])
                s_snips = await load_run_steering_sources(db, [{"source_id": str(steer_ev.id)}])
                a_snips = await load_ask_user_answer_sources(db, [{"source_id": str(ask_intr.id)}])
                assert len(m_snips) == 1 and m_snips[0].source_type == MemorySourceType.RUN_MESSAGE.value
                assert len(s_snips) == 1 and s_snips[0].source_type == MemorySourceType.RUN_STEERING.value
                assert len(a_snips) == 1 and a_snips[0].source_type == MemorySourceType.ASK_USER_ANSWER.value
                # 严禁再兼容旧前缀猜测
                assert await load_run_steering_sources(db, [{"source_id": f"event:{steer_ev.id}"}]) == []


@pytest.mark.anyio
async def test_micro_batch_indexing_and_embedding_key_drift_self_healing(tmp_path: Path) -> None:
    embedder = StubEmbedder()
    async with memory_test_env(tmp_path, embedder=embedder) as m:
        for idx in range(5):
            await m.seed_item(ScopeKey.personal(OWNER), f"华东一期规则 {idx}：周报先列风险", subject=f"规则{idx}")
        processed = await drain_memory_jobs(m.deps)
        assert processed == 5
        # 同租户 5 条 INDEX 任务在单次微批内合并完成，仅调用 1 次 embedder.embed
        assert embedder.calls == 1

        # 模拟租户切换向量模型导致 embedding_key 漂移
        embedder.vocabulary = ("验收", "周报", "风险", "含税", "华东", "华南", "新维")
        run_id = await m.make_run(agent_id=None)
        await recall_for_run(m.deps, run_id, tenant_id=1, query="华东周报", context_window=32_768)
        with tenant_scope(1):
            async with m.sessions() as db:
                pending_rebuilds = (
                    await db.scalars(
                        select(MemoryJob).where(
                            MemoryJob.kind == MemoryJobKind.INDEX.value,
                            MemoryJob.state == MemoryJobState.PENDING.value,
                        )
                    )
                ).all()
                assert len(pending_rebuilds) == 5
        await drain_memory_jobs(m.deps)
        with tenant_scope(1):
            async with m.sessions() as db:
                keys = set((await db.scalars(select(MemoryItem.embedding_key).where(MemoryItem.state == MemoryItemState.ACTIVE.value))).all())
                assert keys == {"stub:d8"}
