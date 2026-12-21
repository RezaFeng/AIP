# -*- coding: utf-8 -*-
"""五维权限矩阵、子代理专职继承（A=1 -> A=12）、群与项目隔离、跨租户与运行级召回测试。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from app.core.enums.memory import MemoryItemState, MemoryScopeKind, ProjectMemoryMode
from app.core.tenant import tenant_scope
from app.schemas.memory import MemoryScopeTargetIn, MemorySettingsUpdateIn
from app.services.memory.jobs import drain_memory_jobs
from app.services.memory.policy import MemoryRunContext, derive_delegated_access, plan_root_access
from app.services.memory.protocols import MemoryRuntimeSettings
from app.services.memory.recall import recall_budget_tokens, recall_for_run
from app.services.memory.service import MemoryActor, update_memory_settings
from app.services.memory.store_pg import ScopeKey
from tests.memory.support import OWNER, PEER, PROJECT_1, PROJECT_2, SPACE_1, memory_test_env

U = OWNER


def _ctx(**kw: Any) -> MemoryRunContext:
    base: dict[str, Any] = dict(tenant_id=1, user_id=U, agent_id=1, project_id=None, space_id=None, session_id="s1")
    base.update(kw)
    return MemoryRunContext(**base)


def test_root_matrix_personal_project_isolated_space_and_conflicts() -> None:
    personal = plan_root_access(_ctx())
    assert personal.readable == (ScopeKey.personal(U), ScopeKey.agent(U, 1))
    assert personal.general_target == ScopeKey.personal(U) and personal.agent_target == ScopeKey.agent(U, 1)

    project = plan_root_access(_ctx(project_id="P"))
    assert set(project.readable) == {ScopeKey.project("P"), ScopeKey.project_agent("P", 1), ScopeKey.personal(U), ScopeKey.agent(U, 1)}
    assert project.general_target == ScopeKey.project("P") and project.agent_target == ScopeKey.project_agent("P", 1)

    isolated = plan_root_access(_ctx(project_id="P"), project_mode=ProjectMemoryMode.PROJECT_ISOLATED)
    assert set(isolated.readable) == {ScopeKey.project("P"), ScopeKey.project_agent("P", 1)}

    space = plan_root_access(_ctx(space_id="S", agent_id=None))
    assert space.readable == (ScopeKey.space("S"),) and space.review_required and not space.can_extract

    assert not plan_root_access(_ctx(space_id="S", project_id="P")).enabled
    assert not plan_root_access(_ctx(session_id=None)).enabled
    no_agent = plan_root_access(_ctx(agent_id=None))
    assert no_agent.readable == (ScopeKey.personal(U),) and no_agent.agent_target is None


def test_delegated_child_uses_own_specialist_agent_not_parent_scope_keys() -> None:
    parent = plan_root_access(_ctx(project_id="P", agent_id=1))
    child = derive_delegated_access(parent, child_agent_id=12)
    assert set(child.readable) == {
        ScopeKey.project("P"),
        ScopeKey.project_agent("P", 12),
        ScopeKey.personal(U),
        ScopeKey.agent(U, 12),
    }
    assert ScopeKey.agent(U, 1) not in child.readable and ScopeKey.project_agent("P", 1) not in child.readable
    assert not child.can_write and not child.can_extract

    isolated_parent = plan_root_access(_ctx(project_id="P", agent_id=1), project_mode=ProjectMemoryMode.PROJECT_ISOLATED)
    isolated_child = derive_delegated_access(isolated_parent, child_agent_id=12)
    assert set(isolated_child.readable) == {ScopeKey.project("P"), ScopeKey.project_agent("P", 12)}

    space_child = derive_delegated_access(plan_root_access(_ctx(space_id="S", agent_id=None)), child_agent_id=12)
    assert space_child.readable == (ScopeKey.space("S"),)

    generic_child = derive_delegated_access(parent, child_agent_id=None)
    assert set(generic_child.readable) == {ScopeKey.project("P"), ScopeKey.personal(U)}


def test_recall_budget_is_dynamic_ratio_without_fixed_token_cap() -> None:
    settings = MemoryRuntimeSettings(recall_budget_ratio=0.05, default_context_window=8192)
    assert recall_budget_tokens(200_000, settings) == 10_000
    assert recall_budget_tokens(32_768, settings) == 1638
    assert recall_budget_tokens(None, settings) == int(8192 * 0.05)
    with pytest.raises(ValueError):
        MemoryRuntimeSettings(recall_budget_ratio=0)


async def _seed_matrix(m) -> dict[str, int]:
    return {
        "personal": await m.seed_item(ScopeKey.personal(U), "个人：周报先看结论"),
        "agent1": await m.seed_item(ScopeKey.agent(U, 1), "主控专属：周报列差额"),
        "agent12": await m.seed_item(ScopeKey.agent(U, 12), "专职12：周报按科目"),
        "project": await m.seed_item(ScopeKey.project(PROJECT_1), "项目甲：周报按含税金额"),
        "pa1": await m.seed_item(ScopeKey.project_agent(PROJECT_1, 1), "项目甲主控：周报格式"),
        "pa12": await m.seed_item(ScopeKey.project_agent(PROJECT_1, 12), "项目甲专职12：周报口径"),
        "project2": await m.seed_item(ScopeKey.project(PROJECT_2), "项目乙：周报不含税"),
        "space": await m.seed_item(ScopeKey.space(SPACE_1), "群：周报周五提交", owner_user_id=None),
        "space_pending": await m.seed_item(ScopeKey.space(SPACE_1), "群待审：周报周四", owner_user_id=None, state=MemoryItemState.PENDING_REVIEW),
        "peer": await m.seed_item(ScopeKey.personal(PEER), "他人：周报英文", owner_user_id=PEER),
    }


async def _recall_ids(m, run_id: str, query: str = "周报") -> set[int]:
    result = await recall_for_run(m.deps, run_id, tenant_id=1, query=query, context_window=200_000)
    return {item.item_id for item in result.items}


@pytest.mark.anyio
async def test_subagent_recalls_own_specialist_scopes_and_isolated_mode_blocks_personal(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        ids = await _seed_matrix(m)
        await drain_memory_jobs(m.deps)
        parent = await m.make_run(agent_id=1, project_id=PROJECT_1)
        child = await m.make_run(agent_id=12, project_id=PROJECT_1, parent_run_id=parent, session_id=None)

        parent_ids = await _recall_ids(m, parent)
        assert parent_ids == {ids["personal"], ids["agent1"], ids["project"], ids["pa1"]}

        child_ids = await _recall_ids(m, child)
        assert child_ids == {ids["personal"], ids["agent12"], ids["project"], ids["pa12"]}
        assert ids["agent1"] not in child_ids and ids["pa1"] not in child_ids

        grandchild = await m.make_run(agent_id=12, parent_run_id=child, session_id=None)
        assert await _recall_ids(m, grandchild) == child_ids

        with tenant_scope(1):
            async with m.sessions() as db:
                await update_memory_settings(
                    db,
                    MemoryActor(tenant_id=1, user_id=OWNER),
                    MemorySettingsUpdateIn(
                        scope=MemoryScopeTargetIn(kind=MemoryScopeKind.PROJECT, project_id=PROJECT_1),
                        project_mode=ProjectMemoryMode.PROJECT_ISOLATED,
                    ),
                )
        isolated_child = await _recall_ids(m, child)
        assert isolated_child == {ids["project"], ids["pa12"]}
        assert ids["personal"] not in isolated_child and ids["agent12"] not in isolated_child
        assert await _recall_ids(m, parent) == {ids["project"], ids["pa1"]}


@pytest.mark.anyio
async def test_personal_space_conflict_ephemeral_and_automation_runs(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        ids = await _seed_matrix(m)
        await drain_memory_jobs(m.deps)
        personal_run = await m.make_run(agent_id=1)
        assert await _recall_ids(m, personal_run) == {ids["personal"], ids["agent1"]}

        space_run = await m.make_run(agent_id=None, space_id=SPACE_1, session_id="topic-1", triggered_by_user_id=OWNER)
        assert await _recall_ids(m, space_run) == {ids["space"]}

        space_child = await m.make_run(agent_id=12, space_id=SPACE_1, parent_run_id=space_run, session_id=None)
        assert await _recall_ids(m, space_child) == {ids["space"]}

        conflict_run = await m.make_run(project_id=PROJECT_1, space_id=SPACE_1)
        assert await _recall_ids(m, conflict_run) == set()

        ephemeral = await m.make_run(session_id=None)
        assert await _recall_ids(m, ephemeral) == set()

        automation = await m.make_run(agent_id=1, automation_id="auto-1")
        assert await _recall_ids(m, automation) == set()

        peer_run = await m.make_run(owner_id=PEER, agent_id=1)
        assert await _recall_ids(m, peer_run) == {ids["peer"]}


@pytest.mark.anyio
async def test_automation_recall_inherits_rule_containers_read_only_when_enabled(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path, settings=MemoryRuntimeSettings(automation_recall_enabled=True, query_timeout_seconds=5.0)) as m:
        ids = await _seed_matrix(m)
        await drain_memory_jobs(m.deps)
        automation = await m.make_run(agent_id=12, project_id=PROJECT_1, automation_id="auto-1")
        assert await _recall_ids(m, automation) == {ids["personal"], ids["agent12"], ids["project"], ids["pa12"]}


@pytest.mark.anyio
async def test_revoked_space_membership_and_archived_project_disable_recall(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        ids = await _seed_matrix(m)
        await drain_memory_jobs(m.deps)
        outsider_space_run = await m.make_run(owner_id=5, agent_id=None, space_id=SPACE_1, session_id="t", triggered_by_user_id=5)
        assert await _recall_ids(m, outsider_space_run) == set()

        project_run = await m.make_run(agent_id=1, project_id=PROJECT_1)
        assert ids["project"] in await _recall_ids(m, project_run)
        from_project = await m.make_run(owner_id=PEER, agent_id=1, project_id=PROJECT_1)
        assert await _recall_ids(m, from_project) == set()


@pytest.mark.anyio
async def test_cross_tenant_rows_with_same_scope_keys_are_never_recalled(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        own = await m.seed_item(ScopeKey.personal(U), "租户一：周报先列风险")
        foreign = await m.seed_item(ScopeKey.personal(U), "租户二：周报先列风险", tenant_id=2)
        await drain_memory_jobs(m.deps)
        run = await m.make_run(agent_id=None)
        assert await _recall_ids(m, run, "周报先列风险") == {own}
        assert foreign != own
