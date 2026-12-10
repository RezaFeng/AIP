# -*- coding: utf-8 -*-
"""统一对话（通用对话 + 专职 Agent）、双模子代理委派、唤醒、中断与并发沙箱测试。"""

import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Any

from langchain_core.messages import AIMessage
import pytest
from sqlalchemy import select

pytestmark = pytest.mark.slow

from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.tool import BuiltinCapability
from app.models.agent import AgentConfig
from app.models.run import AgentRun, RunInterrupt
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, create_run, request_cancel
from app.services.sandbox.sessions import resolve_sandbox_scope
from app.services.sessions.delegation import DelegationToolSource, DeliveryReaderToolSource, load_delegatable_roster
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.models import ScriptedChatModel


def _delegation_lead_model(*, specialist_id: int) -> ScriptedChatModel:
    """首轮发起双模委派（专职 Agent + 临时子代理），恢复后汇总交付。"""
    return ScriptedChatModel(
        responses=[
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "id": "call-delegate-1",
                        "name": "delegate_to_agent",
                        "args": {
                            "tasks": [
                                {
                                    "agent_id": specialist_id,
                                    "task": "核对财务报表",
                                    "instruction": "请核对本季度营收汇总",
                                },
                                {
                                    "role": "文案校对员",
                                    "task": "润色摘要",
                                    "instruction": "请输出精炼摘要",
                                },
                            ]
                        },
                    }
                ],
            ),
            AIMessage(content="已汇总专职 Agent 与临时子代理的交付结论。"),
        ]
    )



def test_advisory_locks_slot_guard_and_reconcile_pending_delegations(tmp_path: Path) -> None:
    """验证 PG 咨询锁调用、无 skip_locked、并发槽位护栏与周期委派补偿唤醒。"""
    import inspect
    from types import SimpleNamespace
    import pytest
    from app.services.runs.lifecycle import RunConflictError, drain_run_notifications
    from app.services.sessions import delegation as delegation_mod
    from app.services.sessions.delegation import (
        get_max_parallel_subagents,
        guard_subagent_claim_slot,
        reconcile_pending_delegations,
        set_max_parallel_subagents,
    )

    src = inspect.getsource(delegation_mod._resolve_ready_delegation)
    body_src = src.split('"""', 2)[-1]
    assert "skip_locked" not in body_src
    assert "with_for_update()" in body_src

    async def exercise() -> None:
        # 1. PG 咨询锁分支验证
        executed_locks: list[tuple[str, dict]] = []

        class PgFakeDb:
            bind = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

            async def execute(self, stmt, params=None):
                executed_locks.append((str(stmt), dict(params or {})))
                return SimpleNamespace()

            async def scalar(self, *_args, **_kwargs):
                return RunState.COMPLETED

        await delegation_mod._resolve_ready_delegation(PgFakeDb(), "parent-x", delegation_mod.shanghai_now(naive=True))  # type: ignore[arg-type]
        assert len(executed_locks) == 1
        assert "pg_advisory_xact_lock" in executed_locks[0][0]
        assert executed_locks[0][1] == {"lock_key": "delegation:parent-x"}

        executed_locks.clear()

        class PgSlotFakeDb(PgFakeDb):
            async def scalar(self, *_args, **_kwargs):
                return 0

        await guard_subagent_claim_slot(PgSlotFakeDb(), AgentRun(id="child-1", owner_id=1, parent_run_id="parent-x", thread_id="t1"))  # type: ignore[arg-type]
        assert executed_locks[0][1] == {"lock_key": "subagent_slot:parent-x"}

        # 2. guard_subagent_claim_slot 严格拦截超额并发
        prev_limit = get_max_parallel_subagents()
        set_max_parallel_subagents(1)
        try:
            async with environment(tmp_path) as (sessions, _client, _headers):
                async with sessions.begin() as db:
                    parent = await create_run(
                        db,
                        1,
                        agent_id=1,
                        session_id="session",
                        thread_id="checkpoint-thread",
                        agent_config_version=1,
                        agent_temperature=Decimal("0.70"),
                        agent_system_prompt="",
                        agent_max_output_tokens=1024,
                        model_id=1,
                        input_text="slot-parent",
                        request_key="slot-parent-1",
                    )
                    parent = await claim_run(db, parent.id)
                    c1 = await create_run(db, 1, session_id="session", parent_run_id=parent.id, model_id=1, input_text="c1", request_key="slot-c1")
                    c2 = await create_run(db, 1, session_id="session", parent_run_id=parent.id, model_id=1, input_text="c2", request_key="slot-c2")
                    c1 = await claim_run(db, c1.id)
                    with pytest.raises(RunConflictError):
                        await guard_subagent_claim_slot(db, c2)

                # 3. reconcile_pending_delegations 补偿唤醒孤立卡住的 INTERRUPTED 父运行
                async with sessions.begin() as db:
                    await complete_run(db, c1.id, c1.lease_token, final_text="c1 done", checkpoint_id="cp-c1")
                    c2 = await claim_run(db, c2.id)
                    await complete_run(db, c2.id, c2.lease_token, final_text="c2 done", checkpoint_id="cp-c2")
                    parent_row = await db.get(AgentRun, parent.id)
                    assert parent_row is not None
                    parent_row.state = RunState.INTERRUPTED
                    parent_row.checkpoint_id = "cp-parent-stuck"
                    db.add(
                        RunInterrupt(
                            id="int-stuck-1",
                            run_id=parent.id,
                            owner_id=1,
                            checkpoint_id="cp-parent-stuck",
                            kind=InterruptKind.DELEGATION,
                            payload={"child_run_ids": [c1.id, c2.id], "wait_mode": "all"},
                            state=InterruptState.PENDING,
                        )
                    )

                async with sessions.begin() as db:
                    resolved = await reconcile_pending_delegations(db)
                    assert resolved == 1
                    notifications = dict(db.info.pop("_pending_run_notifications", {}))
                assert parent.id in notifications
                async with sessions() as db:
                    db.info["_pending_run_notifications"] = notifications
                    await drain_run_notifications(db, redis_enabled=False)
                    fixed_int = await db.get(RunInterrupt, "int-stuck-1")
                    assert fixed_int is not None
                    assert fixed_int.state == InterruptState.RESOLVED
                    assert len((fixed_int.resolution or {}).get("results", [])) == 2
        finally:
            set_max_parallel_subagents(prev_limit)

    asyncio.run(exercise())


def test_readonly_enforcement_parallel_isolated_scope_and_session_cleanup(tmp_path: Path) -> None:
    """验证 READONLY 工具硬裁剪、禁止提权、并行写自动升级 ISOLATED、/skills 隔离与删除会话清理。"""
    from sqlalchemy import select as sa_select
    from app.core.enums.agent import AgentWorkspaceMode
    from app.core.enums.tool import SandboxLeaseState
    from app.models.skill import Skill, SkillVersion, RunSkill
    from app.models.tool import SandboxLease
    from app.services.sandbox.sessions import SandboxSessionManager, destroy_scope_sandbox
    from app.services.skills.package import pack_package_zip
    from app.services.skills.registry import import_skill_zip
    from app.services.skills.tool_source import register_skill_tool_sources
    from app.services.tools.builtin.session_files import SessionFileToolSource, is_readonly_workspace_run
    from app.services.tools.builtin.workspace import WorkspaceToolSource
    from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings

    register_skill_tool_sources()

    async def exercise() -> None:
        checkpoint = tmp_path / "iso-cp.db"
        sandbox_root = tmp_path / "bwrap-root"
        art_root = tmp_path / "art-root"
        art_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        settings = AppSettings(
            artifact=ArtifactStorageSettings(storage_dir=str(art_root)),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        async with environment(tmp_path) as (sessions, client, headers):
            # 创建两个 shared 专职与一个 readonly 专职 Agent
            sp1_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "并发写专职一",
                        "default_model_id": 1,
                        "system_prompt": "w1",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "shared"},
                    },
                )
            ).json()["id"]
            sp2_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "并发写专职二",
                        "default_model_id": 1,
                        "system_prompt": "w2",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "shared"},
                    },
                )
            ).json()["id"]
            ro_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "只读专职",
                        "default_model_id": 1,
                        "system_prompt": "ro",
                        "builtin_capabilities": ["code_execution"],
                        "delegation_card": {"delegation_mode": "auto_routable", "workspace_mode": "readonly"},
                    },
                )
            ).json()["id"]

            sess = (await client.post("/api/v2/sessions", json={"title": "沙箱隔离测试"}, headers=headers)).json()
            session_id = sess["id"]

            # 1. 验证 READONLY 禁止提权，且 adhoc 默认 enable_code_execution=False -> readonly
            run1_id = (
                await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "test1"}, headers=headers)
            ).json()["id"]
            resolver = make_worker_tool_resolver(sessions)
            m1 = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-esc",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"agent_id": ro_id, "task": "t", "instruction": "i", "workspace_mode": "shared"}
                                    ]
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-adhoc-ro",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"role": "调研员", "task": "r", "instruction": "只读分析"},
                                        {"role": "程序员", "task": "c", "instruction": "写代码", "enable_code_execution": True},
                                    ]
                                },
                            }
                        ],
                    ),
                ]
            )
            paused1 = await execute_text_run(sessions, run1_id, m1, checkpoint, resolve_tools=resolver)
            assert paused1.state == RunState.INTERRUPTED
            children1 = (await client.get(f"/api/v2/runs/{run1_id}/children", headers=headers)).json()
            assert len(children1) == 2
            ro_adhoc = next(c for c in children1 if c["display_name"] == "调研员")
            iso_adhoc = next(c for c in children1 if c["display_name"] == "程序员")
            assert ro_adhoc["workspace_mode"] == AgentWorkspaceMode.READONLY.value
            assert iso_adhoc["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 验证 READONLY 子运行工具装配硬裁剪（Write/Edit/Delete/Move/Publish 全被剔除）
            async with sessions() as db:
                ro_orm = await db.get(AgentRun, ro_adhoc["id"])
                assert ro_orm is not None
                assert is_readonly_workspace_run(ro_orm) is True
                mgr = SandboxSessionManager(settings=settings)
                from app.models.provider import ModelCatalog

                model_row = await db.get(ModelCatalog, 1)
                ctx = ToolSourceContext(sessions=sessions, model=model_row, sandbox_manager=mgr, settings=settings)
                ws_names = {s.name for s in await WorkspaceToolSource().specs(db, ro_orm, context=ctx)}
                sf_names = {s.name for s in await SessionFileToolSource().specs(db, ro_orm, context=ctx)}
                assert ws_names == {"read_workspace_file", "glob_workspace_files", "grep_workspace_files"}
                assert sf_names == {"list_session_files", "read_session_file"}

            await client.post(f"/api/v2/runs/{run1_id}/cancel", headers=headers)

            # 2. 验证并发波次多个 unpinned shared 专职自动升级为 ISOLATED，且真实 bwrap 沙箱 /workspace 与 /skills 隔离
            run2_id = (
                await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "test2"}, headers=headers)
            ).json()["id"]
            m2 = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-par-iso",
                                "name": "delegate_to_agent",
                                "args": {
                                    "tasks": [
                                        {"agent_id": sp1_id, "task": "w1", "instruction": "write 1"},
                                        {"agent_id": sp2_id, "task": "w2", "instruction": "write 2"},
                                    ]
                                },
                            }
                        ],
                    )
                ]
            )
            paused2 = await execute_text_run(sessions, run2_id, m2, checkpoint, resolve_tools=resolver)
            assert paused2.state == RunState.INTERRUPTED
            children2 = (await client.get(f"/api/v2/runs/{run2_id}/children", headers=headers)).json()
            assert len(children2) == 2
            assert all(c["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value for c in children2)

            async with sessions() as db:
                skill_zip = pack_package_zip({"SKILL.md": "---\nname: iso-skill\ndescription: iso\n---\n# body".encode("utf-8")})
                skill_row, _, _ = await import_skill_zip(db, 1, skill_zip, artifact_settings=settings.artifact)
            async with sessions.begin() as db:
                db.add(RunSkill(run_id=children2[0]["id"], skill_id=skill_row.id, skill_version=1, activated=True))

            async with sessions() as db:
                main_run = await db.get(AgentRun, run2_id)
                c_a = await db.get(AgentRun, children2[0]["id"])
                c_b = await db.get(AgentRun, children2[1]["id"])
                assert main_run is not None and c_a is not None and c_b is not None
                scope_main = resolve_sandbox_scope(main_run)
                scope_a = resolve_sandbox_scope(c_a)
                scope_b = resolve_sandbox_scope(c_b)
                assert scope_main.scope_key == f"u1:session:{session_id}"
                assert scope_a.scope_key == f"u1:session:{session_id}:sub:{c_a.thread_id}"
                assert scope_b.scope_key == f"u1:session:{session_id}:sub:{c_b.thread_id}"
                assert len({scope_main.scope_key, scope_a.scope_key, scope_b.scope_key}) == 3

            mgr = SandboxSessionManager(settings=settings)
            try:
                mgr.notify_run_skill_activated(c_a.id)
                h_main = await mgr.acquire_for_run(sessions, main_run, settings=settings)
                h_a = await mgr.acquire_for_run(sessions, c_a, settings=settings)
                h_b = await mgr.acquire_for_run(sessions, c_b, settings=settings)
                await h_a.instance.write_file("only_a.txt", b"secret-a")
                assert (await h_a.instance.read_file("only_a.txt")) == b"secret-a"
                assert "only_a.txt" not in {e.path for e in await h_b.instance.list_files()}
                assert "only_a.txt" not in {e.path for e in await h_main.instance.list_files()}
                assert (h_a.instance.skills_dir / "iso-skill" / "SKILL.md").is_file() is True
                assert (h_b.instance.skills_dir / "iso-skill" / "SKILL.md").is_file() is False

                # 3. destroy_scope_sandbox 对 session_id 进行全量级联清理（包含主租约和所有 :sub:* 租约）
                async with sessions() as db:
                    before_leases = list((await db.scalars(sa_select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                    assert len(before_leases) == 3
                await destroy_scope_sandbox(sessions, owner_id=1, session_id=session_id, backend=mgr._backend, settings=settings)
                async with sessions() as db:
                    after_leases = list((await db.scalars(sa_select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                    assert len(after_leases) == 3
                    assert all(item.state == SandboxLeaseState.DESTROYED and item.sandbox_id is None for item in after_leases)
            finally:
                await mgr.aclose()

    asyncio.run(exercise())


@pytest.mark.e2e
def test_long_horizon_reactive_wait_any_none_await_send_message_cancel_and_limits(tmp_path: Path) -> None:
    """验证无默认低步数上限、wait=any/none、await_subagents、send_message_to_subagent 线程复用与记忆、cancel_subagent 及父终态级联清理。"""
    import json
    from app.core.enums.agent import AgentWorkspaceMode
    from app.core.enums.tool import SandboxLeaseState

    async def exercise() -> None:
        checkpoint = tmp_path / "long-horizon-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            from app.services.agents.service import ensure_system_default_agent

            async with sessions() as db:
                await ensure_system_default_agent(db, fallback_owner_id=1)
            # 1. 验证默认主控 max_model_calls=None / max_tool_calls=None 且 adhoc 继承上限不截断到 24/32
            default_id = (await client.get("/api/v2/platform/default-agent", headers=headers)).json()["id"]
            async with sessions() as db:
                default_row = await db.get(AgentConfig, default_id)
                assert default_row is not None
                assert default_row.max_model_calls is None
                assert default_row.max_tool_calls is None

            sess = (await client.post("/api/v2/sessions", json={"title": "长程异步编排"}, headers=headers)).json()
            session_id = sess["id"]

            # 2. 创建高预算 run（>32 且可选无上限），执行 wait='none' -> await_subagents(wait='any') -> cancel_subagent -> send_message_to_subagent(wait=True)
            run_resp = await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "长程编排测试"}, headers=headers)
            parent_run_id = run_resp.json()["id"]
            async with sessions.begin() as db:
                p_row = await db.get(AgentRun, parent_run_id)
                assert p_row is not None
                p_row.max_model_calls = 150
                p_row.max_tool_calls = 200

            resolver = make_worker_tool_resolver(sessions)

            # 第一阶段：父 run 调用 delegate_to_agent(wait='none')，立即收到 dispatched 后进入 await_subagents(wait='any') 并挂起
            parent_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-bg-wave",
                                "name": "delegate_to_agent",
                                "args": {
                                    "wait": "none",
                                    "tasks": [
                                        {"role": "极速探索者", "task": "探索路径 A", "instruction": "执行探索 A", "enable_code_execution": True},
                                        {"role": "深度分析者", "task": "分析路径 B", "instruction": "执行分析 B"},
                                    ],
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-await-any",
                                "name": "await_subagents",
                                "args": {"wait": "any"},
                            }
                        ],
                    ),
                ]
            )
            paused = await execute_text_run(sessions, parent_run_id, parent_model, checkpoint, resolve_tools=resolver)
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            assert len(children) == 2
            child_a = next(c for c in children if c["display_name"] == "极速探索者")
            child_b = next(c for c in children if c["display_name"] == "深度分析者")
            assert child_a["max_model_calls"] == 150 and child_a["max_tool_calls"] == 200
            assert child_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 执行完 child_a -> wait='any' 立即唤醒父运行（保留 child_b 在 pending_run_ids）
            done_a = await execute_text_run(
                sessions,
                child_a["id"],
                ScriptedChatModel(responses=[AIMessage(content="路径 A 发现关键线索 X-99")]),
                checkpoint,
                resolve_tools=resolver,
            )
            assert done_a.state == RunState.COMPLETED

            async with sessions() as db:
                int_any = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == parent_run_id, RunInterrupt.checkpoint_id == paused.checkpoint_id))
                assert int_any is not None
                assert int_any.state == InterruptState.RESOLVED
                assert (int_any.resolution or {}).get("wait_mode") == "any"
                assert [r["run_id"] for r in (int_any.resolution or {}).get("results", [])] == [child_a["id"]]
                assert (int_any.resolution or {}).get("pending_run_ids") == [child_b["id"]]

            # 父运行恢复：先 cancel_subagent(child_b)，再单独 send_message_to_subagent(child_a, wait=False)，然后尝试提前结束触发 completion guard，随后 await_subagents(wait='all')
            resumed_model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "call-cancel-b", "name": "cancel_subagent", "args": {"run_id": child_b["id"]}},
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-followup-a",
                                "name": "send_message_to_subagent",
                                "args": {"run_id": child_a["id"], "message": "请基于 X-99 继续核验明细", "wait": False},
                            },
                        ],
                    ),
                    # 模型试图直接结束，completion guard 发现还有未完成的 followup_a，触发一次纠偏！
                    AIMessage(content="过早结束"),
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "call-await-leftover", "name": "await_subagents", "args": {"wait": "all"}}],
                    ),
                ]
            )
            paused2 = await execute_text_run(sessions, parent_run_id, resumed_model, checkpoint, resolve_tools=resolver, resume=True)
            assert paused2.state == RunState.INTERRUPTED

            all_children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            b_now = next(c for c in all_children if c["id"] == child_b["id"])
            assert b_now["state"] == RunState.CANCELLED
            followup_a = next(c for c in all_children if c["id"] not in {child_a["id"], child_b["id"]})
            assert followup_a["display_name"] == "极速探索者"
            assert followup_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

            # 执行 followup_a 并检验其复用同一 thread_id，模型 seen_messages 中能看到上一轮答复 "路径 A 发现关键线索 X-99"！
            async with sessions() as db:
                a_orm = await db.get(AgentRun, child_a["id"])
                f_orm = await db.get(AgentRun, followup_a["id"])
                assert a_orm is not None and f_orm is not None
                assert a_orm.thread_id == f_orm.thread_id

            from tests.support.models import ResilientScriptedChatModel

            followup_model = ResilientScriptedChatModel(
                seen_messages=[],
                responses=[AIMessage(content="已基于 X-99 核验明细并确认。")],
            )
            done_f = await execute_text_run(sessions, followup_a["id"], followup_model, checkpoint, resolve_tools=resolver)
            assert done_f.state == RunState.COMPLETED
            assert any("路径 A 发现关键线索 X-99" in str(m.content) for m in followup_model.seen_messages[0])

            # 恢复父运行：先验证 await_subagents 对已终态子代理直接返回结果（不触发中断），再发起一个 wait='none' 后直接完成 -> 验证 parent COMPLETED 时自动级联取消遗留子代理
            final_model = ResilientScriptedChatModel(
                seen_messages=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "call-await-already-done", "name": "await_subagents", "args": {"run_ids": [followup_a["id"]]}}
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-orphan-bg",
                                "name": "delegate_to_agent",
                                "args": {"wait": "none", "tasks": [{"role": "遗留背景任务", "task": "bg", "instruction": "stay queued"}]},
                            }
                        ],
                    ),
                    AIMessage(content="全部核心探索已完成，允许退出。"),
                ],
            )
            completed_parent = await execute_text_run(sessions, parent_run_id, final_model, checkpoint, resolve_tools=resolver, resume=True)
            assert completed_parent.state == RunState.COMPLETED
            assert any(
                followup_a["id"] in str(m.content) and "已基于 X-99 核验明细并确认。" in str(m.content)
                for m in final_model.seen_messages[1]
            )
            final_children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
            orphan = next(c for c in final_children if c["display_name"] == "遗留背景任务")
            assert orphan["state"] == RunState.CANCELLED

    asyncio.run(exercise())


def test_discover_agents_weighted_and_explicit_only_delegation(tmp_path: Path) -> None:
    """验证 discover_agents 多词加权匹配及发现 explicit_only 后可直接调用 delegate_to_agent，不泄露到默认提示词。"""
    import json
    from app.models.provider import ModelCatalog
    from app.services.tools.registry import ToolContext

    async def exercise() -> None:
        checkpoint = tmp_path / "discover-explicit-cp.db"
        async with environment(tmp_path) as (sessions, client, headers):
            explicit_id = (
                await client.post(
                    "/api/v2/agents",
                    headers=headers,
                    json={
                        "name": "跨境隐私审计师",
                        "description": "评估数据出境合规性",
                        "category": "安全合规",
                        "tags": ["GDPR", "隐私保护"],
                        "default_model_id": 1,
                        "system_prompt": "仅显式触发",
                        "delegation_card": {
                            "delegation_mode": "explicit_only",
                            "when_to_use": "涉及跨境数据传输合规审计时调用",
                            "non_goals": "绝不处理前端样式调试",
                        },
                    },
                )
            ).json()["id"]

            sess = (await client.post("/api/v2/sessions", json={"title": "发现与显式委派"}, headers=headers)).json()
            run_id = (await submit_agent_run(client, f"/api/v2/sessions/{sess['id']}/runs", json={"input_text": "隐私合规评估"}, headers=headers)).json()["id"]

            async with sessions() as db:
                run_row = await db.get(AgentRun, run_id)
                model_row = await db.get(ModelCatalog, 1)
                assert run_row is not None and model_row is not None
                specs = await DelegationToolSource().specs(
                    db,
                    run_row,
                    context=ToolSourceContext(sessions=sessions, model=model_row),
                )
            by_name = {s.name: s for s in specs}
            assert "discover_agents" in by_name
            fragment = by_name["delegate_to_agent"].prompt_fragment or ""
            assert f"agent_id={explicit_id}" not in fragment

            discover_tool = by_name["discover_agents"].factory(ToolContext(sessions=sessions, run_id=run_id, owner_id=1, lease_token="t-1"))
            # 多词非连续查询
            matched = json.loads(await discover_tool.ainvoke({"query": "GDPR 传输"}))
            assert any(m["agent_id"] == explicit_id for m in matched["matches"])
            # 确认 non_goals 不产生正面命中
            non_goal = json.loads(await discover_tool.ainvoke({"query": "前端样式调试"}))
            assert all(m["agent_id"] != explicit_id for m in non_goal["matches"])

            # 使用 delegate_to_agent 真实调用被发现的 explicit_only 智能体 -> allowed_ids 允许，挂起于 DELEGATION
            model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-exp-del",
                                "name": "delegate_to_agent",
                                "args": {"tasks": [{"agent_id": explicit_id, "task": "GDPR 评估", "instruction": "核验欧盟传输条款"}]},
                            }
                        ],
                    )
                ]
            )
            paused = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=make_worker_tool_resolver(sessions))
            assert paused.state == RunState.INTERRUPTED
            children = (await client.get(f"/api/v2/runs/{run_id}/children", headers=headers)).json()
            assert [c["agent_id"] for c in children] == [explicit_id]

    asyncio.run(exercise())



@pytest.mark.anyio
async def test_reconcile_pending_delegations_sql_is_postgresql_compatible(tmp_path: Path) -> None:
    """回归：reconcile_pending_delegations 必须使用 GROUP BY 而非 SELECT DISTINCT + 未选列 ORDER BY（PostgreSQL 严格拒绝）。"""
    from sqlalchemy import event
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.services.sessions.delegation import reconcile_pending_delegations
    from tests.support.v2 import create_test_sqlite_engine

    engine = create_test_sqlite_engine(tmp_path / "delegation-reconcile-pg.db")
    captured_sql: list[str] = []

    def _capture(_conn, _cursor, statement, _params, _context, _executemany):
        captured_sql.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", _capture)
    try:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with sessions() as db:
            resolved = await reconcile_pending_delegations(db, limit=10)
            assert resolved == 0
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _capture)
        await engine.dispose()

    interrupt_queries = [sql for sql in captured_sql if "yp_run_interrupt" in sql]
    assert interrupt_queries, "未捕获到 yp_run_interrupt 扫描语句"
    stmt_upper = interrupt_queries[0].upper()
    assert "GROUP BY" in stmt_upper
    assert "SELECT DISTINCT" not in stmt_upper
