# -*- coding: utf-8 -*-
"""统一对话（通用对话 + 专职 Agent）、一等公民子代理委派、只读保留代码执行、await/cancel/续接与并发沙箱测试。"""

from decimal import Decimal
import inspect
import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
from app.models.sandbox import SandboxLease
from app.models.skill import RunSkill
from app.services.agents.service import ensure_system_default_agent
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
    flush_post_commit_signals,
    pop_post_commit_signals,
)
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    destroy_scope_sandbox,
    resolve_sandbox_scope,
)
from app.services.sessions import delegation as delegation_mod
from app.services.sessions.delegation import (
    DelegationToolSource,
    get_max_parallel_subagents,
    guard_subagent_claim_slot,
    reconcile_pending_delegations,
    set_max_parallel_subagents,
)
from app.services.skills.package import pack_package_zip
from app.services.skills.registry import import_skill_zip
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.tools.bindings import make_worker_tool_resolver
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource, is_readonly_workspace_run
from app.services.tools.bindings import ToolSourceContext
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_all_text
from tests.support.v2 import create_test_sqlite_engine, v2_test_env

pytestmark = [pytest.mark.slow, pytest.mark.anyio]


async def test_advisory_locks_slot_guard_and_reconcile_pending_delegations(tmp_path: Path) -> None:
    """验证 PG 咨询锁调用、无 skip_locked、并发槽位护栏与周期委派补偿唤醒。"""
    src = inspect.getsource(delegation_mod._resolve_ready_delegation)
    body_src = src.split('"""', 2)[-1]
    assert "skip_locked" not in body_src
    assert "with_for_update()" in body_src

    # 1. PG 咨询锁分支验证
    pg = Mock(spec=AsyncSession)
    pg.bind.dialect.name = "postgresql"
    pg.get.return_value = None
    await delegation_mod._resolve_ready_delegation(pg, "parent-x", delegation_mod.shanghai_now(naive=True))
    pg.execute.assert_awaited_once()
    stmt, params = pg.execute.await_args.args
    assert "pg_advisory_xact_lock" in str(stmt)
    assert params == {"lock_key": "delegation:parent-x"}

    pg.execute.reset_mock()
    pg.scalar.return_value = 0
    child = AgentRun(id="child-1", owner_id=1, parent_run_id="parent-x", thread_id="t1")
    prev_limit = get_max_parallel_subagents()
    try:
        set_max_parallel_subagents(None)
        await guard_subagent_claim_slot(pg, child)
        pg.execute.assert_not_awaited()
        set_max_parallel_subagents(1)
        await guard_subagent_claim_slot(pg, child)
        assert pg.execute.await_args.args[1] == {"lock_key": "subagent_slot:parent:parent-x"}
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
                    agent_max_output_tokens=None,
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
                await complete_run(db, c1.id, attempt_from_run(c1), final_text="c1 done")
                c2 = await claim_run(db, c2.id)
                await complete_run(db, c2.id, attempt_from_run(c2), final_text="c2 done")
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
                signals = pop_post_commit_signals(db)
            assert parent.id in signals.notifications
            await flush_post_commit_signals(sessions, signals)
            async with sessions() as db:
                fixed_int = await db.get(RunInterrupt, "int-stuck-1")
                assert fixed_int is not None
                assert fixed_int.state == InterruptState.RESOLVED
                assert len((fixed_int.resolution or {}).get("results", [])) == 2
    finally:
        set_max_parallel_subagents(prev_limit)


async def test_first_class_subagent_parity_readonly_code_exec_isolated_scope_and_cleanup(tmp_path: Path) -> None:
    """验证一等公民子代理能力继承（默认 code_execution+skills+无 4096 截断）、readonly 保留 CODE_EXECUTION、禁止提权、并发隔离与会话清理。"""
    register_skill_tool_sources()

    sandbox_root = tmp_path / "bwrap-root"
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
    )
    async with v2_test_env(tmp_path, db_name="deleg-parity.db", seed_default_model=True, seed_default_agent=True) as env:
        sessions, client, headers = env.sessions, env.client, env.auth("admin")
        # 准备一个技能，用于验证临时子代理自动继承父运行技能绑定
        async with sessions() as db:
            parent_skill_zip = pack_package_zip({"SKILL.md": "---\nname: parent-skill\ndescription: inherited\n---\n# body".encode("utf-8")})
            parent_skill, _, _ = await import_skill_zip(db, 1, parent_skill_zip, artifact_settings=settings.artifact)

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

        sess = (await client.post("/api/v2/sessions", json={"title": "一等公民与沙箱隔离测试"}, headers=headers)).json()
        session_id = sess["id"]

        # 1. 验证：
        #   - READONLY 专职禁止提权为 shared；
        #   - 临时子代理默认 enable_code_execution=True -> isolated + 继承 CODE_EXECUTION 与父技能 + 无 4096 截断；
        #   - workspace_mode="readonly" 临时子代理与只读专职均保留 CODE_EXECUTION（execute_python 可用，写工具与 run_command 裁剪）；
        #   - 显式 enable_code_execution=False -> readonly 且剥离 CODE_EXECUTION。
        run1_id = (
            await submit_agent_run(
                client,
                f"/api/v2/sessions/{session_id}/runs",
                json={"input_text": "test1", "skill_ids": [parent_skill.id]},
                headers=headers,
            )
        ).json()["id"]
        resolver = make_worker_tool_resolver(sessions, settings=settings)
        m1 = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-esc",
                            "name": "delegate_to_agent",
                            "args": {"tasks": [{"agent_id": ro_id, "task": "t", "instruction": "i", "workspace_mode": "shared"}]},
                        }
                    ]
                ),
                ai_tool_calls(
                    [
                        {
                            "id": "call-adhoc-parity",
                            "name": "delegate_to_agent",
                            "args": {
                                "tasks": [
                                    {"role": "默认全能力工程师", "task": "c", "instruction": "默认继承代码沙箱与技能"},
                                    {"role": "只读脚本分析师", "task": "ro-code", "instruction": "只读运行分析脚本", "workspace_mode": "readonly"},
                                    {"role": "纯文本调研员", "task": "r", "instruction": "纯文本检索", "enable_code_execution": False},
                                    {"agent_id": ro_id, "task": "sp-ro", "instruction": "只读专职脚本分析"},
                                ]
                            },
                        }
                    ]
                ),
            ]
        )
        paused1 = await execute_text_run(sessions, run1_id, m1, resolve_tools=resolver)
        assert paused1.state == RunState.INTERRUPTED
        children1 = (await client.get(f"/api/v2/runs/{run1_id}/children", headers=headers)).json()
        assert len(children1) == 4
        by_name = {c["display_name"]: c for c in children1}

        full_adhoc = by_name["默认全能力工程师"]
        ro_code_adhoc = by_name["只读脚本分析师"]
        text_only_adhoc = by_name["纯文本调研员"]
        ro_specialist = by_name["sp-ro"]

        assert full_adhoc["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
        assert BuiltinCapability.CODE_EXECUTION.value in full_adhoc["agent_builtin_capabilities"]
        assert BuiltinCapability.SUBAGENT_DELEGATION.value not in full_adhoc["agent_builtin_capabilities"]

        assert ro_code_adhoc["workspace_mode"] == AgentWorkspaceMode.READONLY.value
        assert BuiltinCapability.CODE_EXECUTION.value in ro_code_adhoc["agent_builtin_capabilities"]

        assert text_only_adhoc["workspace_mode"] == AgentWorkspaceMode.READONLY.value
        assert BuiltinCapability.CODE_EXECUTION.value not in text_only_adhoc["agent_builtin_capabilities"]

        assert ro_specialist["workspace_mode"] == AgentWorkspaceMode.READONLY.value
        assert BuiltinCapability.CODE_EXECUTION.value in ro_specialist["agent_builtin_capabilities"]

        # 验证无 4096 静默截断 + 技能继承 + READONLY 工具装配（仅暴露只读文件工具与 execute_python）
        async with sessions() as db:
            full_orm = await db.get(AgentRun, full_adhoc["id"])
            ro_orm = await db.get(AgentRun, ro_code_adhoc["id"])
            assert full_orm is not None and ro_orm is not None
            assert full_orm.agent_max_output_tokens is None
            inherited_skills = list((await db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == full_orm.id))).all())
            assert parent_skill.id in inherited_skills

            assert is_readonly_workspace_run(ro_orm) is True
            mgr = SandboxSessionManager(settings=settings)
            model_row = await db.get(ModelCatalog, 1)
            ctx = ToolSourceContext(sessions=sessions, model=model_row, sandbox_manager=mgr, settings=settings)
            ws_names = {s.name for s in await WorkspaceToolSource().specs(db, ro_orm, context=ctx)}
            code_names = {s.name for s in await CodeExecutionToolSource().specs(db, ro_orm, context=ctx)}
            assert ws_names == {"read_file", "list_directory", "grep", "list_files", "file_info"}
            assert code_names == {"execute_python"}

        await client.post(f"/api/v2/runs/{run1_id}/cancel", headers=headers)

        # 2. 验证并发波次多个 unpinned shared 专职自动升级为 ISOLATED，且真实 bwrap 沙箱 /workspace 与 /skills 隔离
        run2_id = (await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "test2"}, headers=headers)).json()["id"]
        m2 = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-par-iso",
                            "name": "delegate_to_agent",
                            "args": {
                                "tasks": [
                                    {"agent_id": sp1_id, "task": "w1", "instruction": "write 1", "workspace_mode": "isolated"},
                                    {"agent_id": sp2_id, "task": "w2", "instruction": "write 2", "workspace_mode": "isolated"},
                                ]
                            },
                        }
                    ]
                )
            ]
        )
        paused2 = await execute_text_run(sessions, run2_id, m2, resolve_tools=resolver)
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
            assert scope_main.scope_key == f"t1:u1:session:{session_id}"
            assert scope_a.scope_key == f"t1:u1:session:{session_id}:sub:{c_a.thread_id}"
            assert scope_b.scope_key == f"t1:u1:session:{session_id}:sub:{c_b.thread_id}"
            assert len({scope_main.scope_key, scope_a.scope_key, scope_b.scope_key}) == 3

        mgr = SandboxSessionManager(settings=settings)
        try:
            mgr.notify_run_skill_activated(c_a.id)
            h_main = await mgr.acquire_for_run(sessions, main_run, settings=settings)
            h_a = await mgr.acquire_for_run(sessions, c_a, settings=settings)
            h_b = await mgr.acquire_for_run(sessions, c_b, settings=settings)
            await h_a.storage.write_bytes("only_a.txt", b"secret-a")
            assert (await h_a.storage.read_bytes("only_a.txt")) == b"secret-a"
            assert "only_a.txt" not in {e.path for e in await h_b.storage.list_entries("workspace")}
            assert "only_a.txt" not in {e.path for e in await h_main.storage.list_entries("workspace")}
            assert "iso-skill/SKILL.md" in {e.path for e in await h_a.storage.list_entries("skills")}
            assert "iso-skill/SKILL.md" not in {e.path for e in await h_b.storage.list_entries("skills")}

            # 3. destroy_scope_sandbox 对 session_id 进行全量级联清理（包含主租约和所有 :sub:* 租约）
            async with sessions() as db:
                before_leases = list((await db.scalars(select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                assert len(before_leases) == 3
            await destroy_scope_sandbox(sessions, owner_id=1, session_id=session_id, backend=mgr.backend, settings=settings)
            async with sessions() as db:
                after_leases = list((await db.scalars(select(SandboxLease).where(SandboxLease.session_id == session_id))).all())
                assert len(after_leases) == 3
                assert all(item.state == SandboxLeaseState.DESTROYED and item.sandbox_id is None for item in after_leases)
        finally:
            await mgr.aclose()


@pytest.mark.e2e
async def test_long_horizon_await_any_cancel_send_message_and_already_done_await(tmp_path: Path) -> None:
    """验证默认主控无 4096 静默截断、await_subagents(wait='any') 提前唤醒、cancel_subagent、send_message_to_subagent 同步续接与已终态直返。"""
    async with environment(tmp_path) as (sessions, client, headers):
        async with sessions() as db:
            await ensure_system_default_agent(db, fallback_owner_id=1)

        # 1. 验证默认主控无 4096 静默输出上限
        default_id = (await client.get("/api/v2/platform/default-agent", headers=headers)).json()["id"]
        async with sessions() as db:
            default_row = await db.get(AgentConfig, default_id)
            assert default_row is not None
            assert default_row.max_output_tokens is None

        sess = (await client.post("/api/v2/sessions", json={"title": "长程异步编排与续接"}, headers=headers)).json()
        session_id = sess["id"]

        run_resp = await submit_agent_run(client, f"/api/v2/sessions/{session_id}/runs", json={"input_text": "长程编排测试"}, headers=headers)
        parent_run_id = run_resp.json()["id"]

        resolver = make_worker_tool_resolver(sessions, settings=AppSettings())

        # 第一阶段：父 run 调用 delegate_to_agent(background=True)，立即收到句柄后进入 await_subagents(wait='any') 并挂起
        parent_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-bg-wave",
                            "name": "delegate_to_agent",
                            "args": {
                                "background": True,
                                "tasks": [
                                    {"role": "极速探索者", "task": "探索路径 A", "instruction": "执行探索 A"},
                                    {"role": "深度分析者", "task": "分析路径 B", "instruction": "执行分析 B"},
                                ],
                            },
                        }
                    ]
                ),
                ai_tool_calls(
                    [
                        {
                            "id": "call-await-any",
                            "name": "await_subagents",
                            "args": {"wait": "any"},
                        }
                    ]
                ),
            ]
        )
        paused = await execute_text_run(sessions, parent_run_id, parent_model, resolve_tools=resolver)
        assert paused.state == RunState.INTERRUPTED
        children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
        assert len(children) == 2
        child_a = next(c for c in children if c["display_name"] == "极速探索者")
        child_b = next(c for c in children if c["display_name"] == "深度分析者")
        assert child_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
        assert child_a["execution_mode"] == RunExecutionMode.BACKGROUND.value

        # 执行完 child_a -> wait='any' 立即唤醒父运行，并带回 pending_run_ids=[child_b]
        done_a = await execute_text_run(
            sessions,
            child_a["id"],
            ScriptedChatModel(responses=[ai_text("开头关键线索 X-99，已完成路径 A 探索。")]),
            resolve_tools=resolver,
        )
        assert done_a.state == RunState.COMPLETED

        async with sessions() as db:
            int_any = await db.scalar(
                select(RunInterrupt).where(
                    RunInterrupt.run_id == parent_run_id,
                    RunInterrupt.checkpoint_id == paused.checkpoint_id,
                )
            )
            assert int_any is not None
            assert int_any.state == InterruptState.RESOLVED
            assert (int_any.resolution or {}).get("wait_mode") == "any"
            results = (int_any.resolution or {}).get("results", [])
            assert [r["run_id"] for r in results] == [child_a["id"]]
            assert "开头关键线索 X-99" in results[0]["answer"]
            assert (int_any.resolution or {}).get("pending_run_ids") == [child_b["id"]]

        # 父运行恢复：cancel_subagent(child_b) + send_message_to_subagent(child_a, background=False 同步等待)
        resumed_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-followup-a",
                            "name": "send_message_to_subagent",
                            "args": {"run_id": child_a["id"], "message": "请基于 X-99 继续核验明细", "background": False},
                        },
                        {"id": "call-cancel-b", "name": "cancel_subagent", "args": {"run_id": child_b["id"]}},
                    ]
                ),
            ]
        )
        paused2 = await execute_text_run(sessions, parent_run_id, resumed_model, resolve_tools=resolver, resume=True)
        assert paused2.state == RunState.INTERRUPTED

        all_children = (await client.get(f"/api/v2/runs/{parent_run_id}/children", headers=headers)).json()
        b_now = next(c for c in all_children if c["id"] == child_b["id"])
        assert b_now["state"] == RunState.CANCELLED
        followup_a = next(c for c in all_children if c["id"] not in {child_a["id"], child_b["id"]})
        assert followup_a["display_name"] == "极速探索者"
        assert followup_a["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value

        # 执行 followup_a 并检验其复用同一 thread_id 与上一轮完整记忆
        async with sessions() as db:
            a_orm = await db.get(AgentRun, child_a["id"])
            f_orm = await db.get(AgentRun, followup_a["id"])
            assert a_orm is not None and f_orm is not None
            assert a_orm.thread_id == f_orm.thread_id

        followup_model = ScriptedChatModel(responses=[ai_text("已基于 X-99 核验明细并确认。")])
        done_f = await execute_text_run(sessions, followup_a["id"], followup_model, resolve_tools=resolver)
        assert done_f.state == RunState.COMPLETED
        assert "开头关键线索 X-99" in extract_all_text(followup_model.seen_messages[0])

        # 恢复父运行：验证 await_subagents 对已终态子代理直接返回结果并完成
        final_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "call-await-already-done", "name": "await_subagents", "args": {"run_ids": [followup_a["id"]]}}]),
                ai_text("全部核心探索已完成。"),
            ],
        )
        completed_parent = await execute_text_run(sessions, parent_run_id, final_model, resolve_tools=resolver, resume=True)
        assert completed_parent.state == RunState.COMPLETED
        history = str(final_model.seen_messages[0])
        assert history.index("call-cancel-b") < history.index("call-followup-a")
        assert history.count("call-cancel-b") >= 2
        beat2_text = extract_all_text(final_model.seen_messages[1])
        assert followup_a["id"] in beat2_text and "已基于 X-99 核验明细并确认。" in beat2_text


async def test_multiple_delegation_calls_restore_each_result(tmp_path: Path) -> None:
    async with environment(tmp_path) as (sessions, client, headers):
        session = (await client.post("/api/v2/sessions", json={"title": "并行委派"}, headers=headers)).json()
        run = await submit_agent_run(client, f"/api/v2/sessions/{session['id']}/runs", json={"input_text": "核对两份资料"}, headers=headers)
        parent = run.json()["id"]
        resolver = make_worker_tool_resolver(sessions, settings=AppSettings())
        calls = [
            {"id": tag, "name": "delegate_to_agent", "args": {"tasks": [{"role": tag, "task": tag, "instruction": "核对资料"}]}} for tag in ("east", "west")
        ]
        paused = await execute_text_run(sessions, parent, ScriptedChatModel([ai_tool_calls(calls)]), resolve_tools=resolver)
        assert paused.state == RunState.INTERRUPTED
        children = (await client.get(f"/api/v2/runs/{parent}/children", headers=headers)).json()
        assert len(children) == 2
        for child in children:
            result = ScriptedChatModel([ai_text(f"checked-{child['display_name']}")])
            await execute_text_run(sessions, child["id"], result, resolve_tools=resolver)
        model = ScriptedChatModel([ai_text("核对完成")])
        done = await execute_text_run(sessions, parent, model, resolve_tools=resolver, resume=True)
        assert done.state == RunState.COMPLETED
        returns = {p.tool_call_id: str(p.content) for m in model.seen_messages[0] for p in m.parts if p.part_kind == "tool-return"}
        assert "checked-east" in returns["east"] and "checked-west" not in returns["east"]
        assert "checked-west" in returns["west"] and "checked-east" not in returns["west"]


async def test_delegation_tool_source_exposes_four_tools_and_explicit_only_filtering(tmp_path: Path) -> None:
    """验证 DelegationToolSource 仅暴露 4 个核心委派工具（已移除 discover_agents/read_delivery）且 explicit_only 仅在 @提及时进入提示词。"""
    async with v2_test_env(tmp_path, db_name="deleg-tools.db", seed_default_model=True, seed_default_agent=True) as env:
        sessions, client, headers = env.sessions, env.client, env.auth("admin")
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

        orchestrator_id = (
            await client.post(
                "/api/v2/agents",
                headers=headers,
                json={
                    "name": "主控协调员",
                    "default_model_id": 1,
                    "system_prompt": "负责委派协调",
                    "builtin_capabilities": ["subagent_delegation"],
                },
            )
        ).json()["id"]
        sess = (await client.post("/api/v2/sessions", json={"title": "显式委派过滤", "agent_id": orchestrator_id}, headers=headers)).json()

        # 1. 未 @ 提及时，explicit_only 不出现在默认提示词中，且工具集合精确为 4 个
        run1_id = (await submit_agent_run(client, f"/api/v2/sessions/{sess['id']}/runs", json={"input_text": "隐私合规评估"}, headers=headers)).json()["id"]

        async with sessions() as db:
            run1_row = await db.get(AgentRun, run1_id)
            model_row = await db.get(ModelCatalog, 1)
            assert run1_row is not None and model_row is not None
            specs1 = await DelegationToolSource().specs(
                db,
                run1_row,
                context=ToolSourceContext(sessions=sessions, model=model_row),
            )
        by_name1 = {s.name for s in specs1}
        assert by_name1 == {
            "delegate_to_agent",
            "await_subagents",
            "send_message_to_subagent",
            "cancel_subagent",
        }
        fragment1 = next(s.prompt_fragment or "" for s in specs1 if s.name == "delegate_to_agent")
        assert f"agent_id={explicit_id}" not in fragment1

        # 2. 通过 delegate_to_agent 直接委派该 explicit_only 专职 Agent（allowed_ids 包含已授权的 explicit_only）
        model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-exp-del",
                            "name": "delegate_to_agent",
                            "args": {"tasks": [{"agent_id": explicit_id, "task": "GDPR 评估", "instruction": "核验欧盟传输条款"}]},
                        }
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run1_id, model, resolve_tools=make_worker_tool_resolver(sessions))
        assert paused.state == RunState.INTERRUPTED
        children = (await client.get(f"/api/v2/runs/{run1_id}/children", headers=headers)).json()
        assert [c["agent_id"] for c in children] == [explicit_id]

        # 取消 run1 后以 mentioned_agent_ids=[explicit_id] 发起 run2 -> 提示词强制注入 <user_mentioned_agents>
        await client.post(f"/api/v2/runs/{run1_id}/cancel", headers=headers)
        run2_id = (
            await submit_agent_run(
                client,
                f"/api/v2/sessions/{sess['id']}/runs",
                json={"input_text": "@跨境隐私审计师 请审核", "mentioned_agent_ids": [explicit_id]},
                headers=headers,
            )
        ).json()["id"]
        async with sessions() as db:
            run2_row = await db.get(AgentRun, run2_id)
            model_row = await db.get(ModelCatalog, 1)
            assert run2_row is not None and model_row is not None
            specs2 = await DelegationToolSource().specs(
                db,
                run2_row,
                context=ToolSourceContext(sessions=sessions, model=model_row),
            )
        fragment2 = next(s.prompt_fragment or "" for s in specs2 if s.name == "delegate_to_agent")
        assert "<user_mentioned_agents>" in fragment2
        assert f"agent_id={explicit_id}" in fragment2
        assert json.dumps({"agent_id": explicit_id})  # sanity


async def test_reconcile_pending_delegations_sql_is_postgresql_compatible(tmp_path: Path) -> None:
    """回归：reconcile_pending_delegations 必须使用 GROUP BY 而非 SELECT DISTINCT + 未选列 ORDER BY（PostgreSQL 严格拒绝）。"""
    from sqlalchemy.ext.asyncio import async_sessionmaker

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

    interrupt_queries = [sql for sql in captured_sql if "loom_run_interrupt" in sql]
    assert interrupt_queries, "未捕获到 loom_run_interrupt 扫描语句"
    stmt_upper = interrupt_queries[0].upper()
    assert "GROUP BY" in stmt_upper
    assert "SELECT DISTINCT" not in stmt_upper


async def test_delegate_to_specialist_without_default_model_inherits_parent_model_while_broken_pinned_fails_closed(
    tmp_path: Path,
) -> None:
    """回归：
    1) 个人会话中委派 default_model_id=None（跟随会话模型）的专职 AI 员工时，子运行应自动继承父运行模型成功派生；
    2) 显式绑定了已失效 default_model_id 的专职 AI 员工在个人会话委派时仍必须明确报错，绝不静默偷换模型。
    """
    from app.models.agent import AgentConfig

    async with v2_test_env(tmp_path, db_name="deleg-inherit-model.db", seed_default_model=True, seed_default_agent=True) as env:
        sessions, client, headers = env.sessions, env.client, env.auth("admin")
        # 1) 创建不绑定固定默认模型（default_model_id=None）的专职 AI 员工
        spec_inherit = (
            await client.post(
                "/api/v2/agents",
                headers=headers,
                json={
                    "name": "输配电生产助手",
                    "description": "覆冰日报与线路融冰分析",
                    "system_prompt": "你是输配电生产助手",
                    "default_model_id": None,
                    "delegation_card": {"delegation_mode": "auto_routable", "when_to_use": "覆冰分析与日报生成"},
                },
            )
        ).json()
        inherit_id = spec_inherit["id"]
        assert spec_inherit["default_model_id"] is None

        # 2) 创建显式绑定了模型 1、随后模型失效（通过改为不存在/停用模型模拟）的专职 AI 员工
        spec_broken = (
            await client.post(
                "/api/v2/agents",
                headers=headers,
                json={
                    "name": "绑定失效模型专职",
                    "description": "测试失效绑定不静默偷换",
                    "system_prompt": "你是测试专职",
                    "default_model_id": 1,
                    "delegation_card": {"delegation_mode": "auto_routable", "when_to_use": "失效模型校验"},
                },
            )
        ).json()
        broken_id = spec_broken["id"]
        async with sessions.begin() as db:
            row = await db.get(AgentConfig, broken_id)
            assert row is not None
            row.default_model_id = 999999

        sess = (await client.post("/api/v2/sessions", headers=headers, json={"title": "生成覆冰日报", "model_id": 1})).json()

        # 场景 A：委派 default_model_id=None 的专职 -> 成功派生并继承父运行模型 model_id=1
        run1_id = (
            await submit_agent_run(
                client,
                f"/api/v2/sessions/{sess['id']}/runs",
                json={"input_text": "生成覆冰日报并委派输配电生产助手"},
                headers=headers,
            )
        ).json()["id"]
        model_ok = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-inherit-model",
                            "name": "delegate_to_agent",
                            "args": {"tasks": [{"agent_id": inherit_id, "task": "生成覆冰日报", "instruction": "核对可融冰线路"}]},
                        }
                    ]
                )
            ]
        )
        paused = await execute_text_run(sessions, run1_id, model_ok, resolve_tools=make_worker_tool_resolver(sessions))
        assert paused.state == RunState.INTERRUPTED
        children = (await client.get(f"/api/v2/runs/{run1_id}/children", headers=headers)).json()
        assert len(children) == 1
        assert children[0]["agent_id"] == inherit_id
        assert children[0]["model_id"] == 1

        # 取消 run1 后测试场景 B：显式绑定了失效模型的专职仍报错拒绝，不静默回退到父运行模型
        await client.post(f"/api/v2/runs/{run1_id}/cancel", headers=headers)
        run2_id = (
            await submit_agent_run(
                client,
                f"/api/v2/sessions/{sess['id']}/runs",
                json={"input_text": "委派绑定失效模型的专职"},
                headers=headers,
            )
        ).json()["id"]
        model_fail = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-broken-pinned",
                            "name": "delegate_to_agent",
                            "args": {"tasks": [{"agent_id": broken_id, "task": "测试失效模型", "instruction": "应报错"}]},
                        }
                    ]
                ),
                ai_text("已收到专职模型不可用提示"),
            ]
        )
        done = await execute_text_run(sessions, run2_id, model_fail, resolve_tools=make_worker_tool_resolver(sessions))
        assert done.state == RunState.COMPLETED
        children2 = (await client.get(f"/api/v2/runs/{run2_id}/children", headers=headers)).json()
        assert children2 == []


@pytest.mark.anyio
async def test_child_deliveries_mark_already_published_and_prompt_contract(tmp_path: Path) -> None:
    """子代理已发布 deliverable 在回传时标记 already_published_to_user 与 workspace_path，且委派提示明确免复查。"""
    from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
    from app.models.artifact import Artifact
    from app.services.sessions.delegation import _build_child_deliveries, build_delegation_prompt_fragment

    prompt_frag = build_delegation_prompt_fragment([{"id": 1, "name": "研判专员", "description": "分析", "delegation_card": {}}])
    assert "already_published_to_user=true" in prompt_frag
    assert "list_files" in prompt_frag
    assert "present_files" in prompt_frag

    async with v2_test_env(tmp_path, db_name="delegation-art-contract.db", seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions.begin() as db:
            child = AgentRun(id="child-art-1", owner_id=1, thread_id="t-child-1", state=RunState.COMPLETED, workspace_mode="shared")
            db.add(child)
            db.add(
                Artifact(
                    id="art-child-1",
                    owner_id=1,
                    run_id=child.id,
                    source=ArtifactOrigin.GENERATED.value,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    state=ArtifactState.READY.value,
                    filename="report.xlsx",
                    media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    byte_size=2048,
                    sha256="b" * 64,
                    storage_key="generated/report.xlsx",
                    source_path="output/report.xlsx",
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            deliveries = await _build_child_deliveries(db, [child.id], {child.id: child})
        assert len(deliveries) == 1
        arts = deliveries[0]["artifacts"]
        assert len(arts) == 1
        assert arts[0]["already_published_to_user"] is True
        assert arts[0]["workspace_path"] == "/workspace/output/report.xlsx"
        assert "source_path" not in arts[0]
