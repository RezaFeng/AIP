# -*- coding: utf-8 -*-
"""群记忆管理员审批：成员行锁、降权拦截、普通成员不可见待审、修订目标版本冲突与跨话题生效。"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums.memory import MemoryItemState, MemoryKind, MemoryReviewDecision, MemoryScopeKind
from app.core.enums.space import SpaceMemberRole
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem
from app.models.run import AgentRun
from app.models.space import CollabSpaceMember
from app.schemas.memory import MemoryCreateIn, MemoryReviewIn, MemoryReviseIn, MemoryScopeTargetIn
import app.services.memory.policy as memory_policy
from app.services.memory.jobs import drain_memory_jobs
from app.services.memory.recall import recall_for_run
from app.services.memory.service import (
    MemoryActor,
    create_memory_item,
    get_memory_item,
    list_memory_items,
    review_memory_proposal,
    revise_memory_item,
    save_memory_from_run,
)
from app.services.memory.store_pg import MemoryWriteCommand
from tests.memory.support import MEMBER, OWNER, PEER, SPACE_1, memory_test_env, item_of

SPACE = MemoryScopeTargetIn(kind=MemoryScopeKind.SPACE, space_id=SPACE_1)


async def _propose(m, content: str, *, subject: str = "华东一期验收") -> int:
    run = await m.make_run(agent_id=None, space_id=SPACE_1, session_id="topic-a", triggered_by_user_id=MEMBER, owner_id=MEMBER)
    with tenant_scope(1):
        async with m.sessions.begin() as db:
            result = await save_memory_from_run(
                db,
                await db.get(AgentRun, run),
                MemoryWriteCommand(kind="decision", subject=subject, content=content),
                agent_specific=False,
                long_term=True,
                settings=m.deps.settings,
            )
            assert result.outcome == "pending_review"
            return int(item_of(result).id)


@pytest.mark.anyio
async def test_admin_review_locks_member_row_and_publishes_across_topics(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict] = []
    original = memory_policy.get_active_space_and_member

    async def spy(db, space_id, user_id, **kwargs):
        calls.append({"user_id": user_id, **kwargs})
        return await original(db, space_id, user_id, **kwargs)

    monkeypatch.setattr(memory_policy, "get_active_space_and_member", spy)
    async with memory_test_env(tmp_path) as m:
        proposal_id = await _propose(m, "华东一期 12 月 18 日验收")
        topic_b = await m.make_run(agent_id=7, space_id=SPACE_1, session_id="topic-b", triggered_by_user_id=MEMBER, owner_id=MEMBER)
        assert (await recall_for_run(m.deps, topic_b, tenant_id=1, query="验收", context_window=None)).items == ()

        with tenant_scope(1):
            async with m.sessions() as db:
                visible = await list_memory_items(db, MemoryActor(1, MEMBER), SPACE, state=MemoryItemState.ACTIVE, page=1, page_size=20)
                assert visible.items == []
                with pytest.raises(CustomException) as hidden:
                    await list_memory_items(db, MemoryActor(1, MEMBER), SPACE, state=None, page=1, page_size=20)
                assert hidden.value.status_code == 403
                with pytest.raises(CustomException) as member_forbidden:
                    await review_memory_proposal(db, MemoryActor(1, MEMBER), proposal_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
                assert member_forbidden.value.status_code == 403

            calls.clear()
            async with m.sessions() as db:
                approved = await review_memory_proposal(
                    db,
                    MemoryActor(1, PEER),
                    proposal_id,
                    1,
                    MemoryReviewIn(decision=MemoryReviewDecision.APPROVE, content="华东一期 12 月 18 日验收（已与客户确认）"),
                )
            assert approved.state == MemoryItemState.ACTIVE and approved.confirmed_by_user_id == PEER
            assert calls and calls[0]["user_id"] == PEER and calls[0].get("for_update") is True

        await drain_memory_jobs(m.deps)
        recalled = await recall_for_run(m.deps, topic_b, tenant_id=1, query="华东一期验收", context_window=None)
        assert [i.item_id for i in recalled.items] == [proposal_id]
        with tenant_scope(1):
            async with m.sessions() as db:
                member_view = await get_memory_item(db, MemoryActor(1, MEMBER), proposal_id)
                assert member_view.state == MemoryItemState.ACTIVE


@pytest.mark.anyio
async def test_demoted_admin_cannot_approve_and_stale_proposal_rejected(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        proposal_id = await _propose(m, "周五验收")
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                await db.execute(
                    update(CollabSpaceMember)
                    .where(CollabSpaceMember.space_id == SPACE_1, CollabSpaceMember.user_id == PEER)
                    .values(role=SpaceMemberRole.MEMBER.value)
                )
            async with m.sessions() as db:
                with pytest.raises(CustomException) as demoted:
                    await review_memory_proposal(db, MemoryActor(1, PEER), proposal_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
                assert demoted.value.status_code == 403
            async with m.sessions() as db:
                with pytest.raises(CustomException) as stale:
                    await review_memory_proposal(db, MemoryActor(1, OWNER), proposal_id, 9, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
                assert stale.value.status_code == 412
            async with m.sessions() as db:
                rejected = await review_memory_proposal(db, MemoryActor(1, OWNER), proposal_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.REJECT))
                assert rejected.state == MemoryItemState.REJECTED and rejected.content == ""


@pytest.mark.anyio
async def test_revision_proposal_conflicts_when_target_changed(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        with tenant_scope(1):
            async with m.sessions() as db:
                base = await create_memory_item(
                    db, MemoryActor(1, OWNER), MemoryCreateIn(scope=SPACE, kind=MemoryKind.DECISION, subject="华东一期验收", content="12 月 18 日验收")
                )
        proposal_id = await _propose(m, "12 月 21 日验收")
        with tenant_scope(1):
            async with m.sessions() as db:
                proposal = await get_memory_item(db, MemoryActor(1, OWNER), proposal_id)
                assert proposal.target_item_id == base.id and proposal.expected_revision == 1
            async with m.sessions() as db:
                await revise_memory_item(db, MemoryActor(1, OWNER), base.id, 1, MemoryReviseIn(content="12 月 19 日验收"))
            async with m.sessions() as db:
                with pytest.raises(CustomException) as conflict:
                    await review_memory_proposal(db, MemoryActor(1, PEER), proposal_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
                assert conflict.value.status_code == 409

        second = await _propose(m, "12 月 22 日验收")
        with tenant_scope(1):
            async with m.sessions() as db:
                applied = await review_memory_proposal(db, MemoryActor(1, PEER), second, 1, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
            assert applied.id == base.id and applied.revision == 3 and applied.content == "12 月 22 日验收"
            async with m.sessions() as db:
                assert (await db.get(MemoryItem, second)).state == MemoryItemState.APPLIED.value
                assert (await db.scalars(select(MemoryItem.id).where(MemoryItem.state == MemoryItemState.ACTIVE.value))).all() == [base.id]
