# -*- coding: utf-8 -*-
"""P1-05（跨根转交归属切换）与 P1-06（原子 DB RootBudgetSnapshot + 原生 UsageLimits 预算约束、create_run 自动初始化根预算）回归测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic_ai.messages import ModelResponse, TextPart
from pydantic_ai.usage import RequestUsage
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.concurrency import RootBudgetSnapshot
from app.core.config import BaseConfig, get_config
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.runtime.attempts import (
    load_root_budget_tracker,
    release_root_budget_action,
    reserve_root_budget_action,
    settle_root_budget_action,
    settle_root_step_budget,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
from app.services.sessions.delegation import register_delegation_plugins, transfer_pending_delivery_targets
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns, make_test_tool, resolved_toolset
from tests.support.postgres import isolated_postgres_db
from tests.support.v2 import create_test_sqlite_engine, initialize_root_budget


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    return (
        parsed.set(database="postgres").render_as_string(hide_password=False),
        parsed.set(database=db_name).render_as_string(hide_password=False),
    )


def test_p1_06_root_budget_snapshot_in_flight_token_accounting() -> None:
    """P1-06 纯单测：RootBudgetSnapshot 精确核算在途预留与剩余 Token。"""
    snap = RootBudgetSnapshot(
        max_total_actions=10,
        max_model_calls=5,
        max_total_tokens=100,
        reserved_model_calls=1,
        reserved_tokens=80,
    )
    assert snap.in_flight_reserved_tokens == 80
    assert snap.remaining_tokens == 20
    snap.reserved_tokens = 100
    assert snap.remaining_tokens == 0
    snap.reserved_tokens = 20
    snap.settled_total_tokens = 75
    assert snap.remaining_tokens == 5


@pytest.mark.anyio
async def test_p1_06_create_run_auto_initializes_root_budget_from_settings(tmp_path: Path) -> None:
    """P1-06：生产 create_run 按 RunRuntimeSettings / BaseConfig 自动初始化根任务预算，原子 DB 账本按根聚合。"""
    cfg = BaseConfig(
        RUN_ROOT_MAX_TOTAL_ACTIONS=2,
        RUN_ROOT_MAX_MODEL_CALLS=4,
        RUN_ROOT_MAX_TOTAL_TOKENS=100,
    )
    run_settings = cfg.to_run_runtime_settings()
    assert run_settings.root_max_total_actions == 2
    assert run_settings.root_max_model_calls == 4
    assert run_settings.root_max_total_tokens == 100

    engine = create_test_sqlite_engine(tmp_path / "p1-06-auto-init.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="p106-u", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="自动初始化根预算",
                run_settings=run_settings,
            )
            child = await create_run(
                db,
                1,
                parent_run_id=root.id,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="子任务共享根预算",
                run_settings=run_settings,
            )
            assert root.root_max_total_actions == 2
            assert root.root_max_model_calls == 4
            assert root.root_max_total_tokens == 100
            assert child.root_max_total_actions is None
            assert child.root_max_model_calls is None
            assert child.root_max_total_tokens is None
            root_id, child_id = root.id, child.id

        async with sessions.begin() as db:
            tracker = await load_root_budget_tracker(db, run_id=child_id)
            assert tracker is not None
            assert tracker.max_total_actions == 2
            assert tracker.max_model_calls == 4
            assert tracker.max_total_tokens == 100

            # 原子步骤结算从子运行聚合至根运行
            await settle_root_step_budget(db, run_id=child_id, model_calls=1, total_tokens=60)
            after_step = await load_root_budget_tracker(db, run_id=root_id)
            assert after_step is not None
            assert after_step.settled_model_calls == 1
            assert after_step.settled_total_tokens == 60
            assert after_step.remaining_tokens == 40
            assert after_step.settled_steps == 1

            # 原子动作配额：预留 2 个后第 3 个拒绝；释放 1 个后可继续预留，结算后准确计入 settled_actions
            ok1, snap1 = await reserve_root_budget_action(db, run_id=root_id, action_id="act:1", units=1)
            ok2, snap2 = await reserve_root_budget_action(db, run_id=child_id, action_id="act:2", units=1)
            ok3, snap3 = await reserve_root_budget_action(db, run_id=child_id, action_id="act:3", units=1)
            assert ok1 is True and snap1.reserved_actions == 1
            assert ok2 is True and snap2.reserved_actions == 2
            assert ok3 is False and snap3.reserved_actions == 2

            rel = await release_root_budget_action(db, run_id=child_id, action_id="act:2")
            assert rel is not None and rel.reserved_actions == 1
            settled = await settle_root_budget_action(db, run_id=root_id, action_id="subagent:child-1", actual_units=1)
            assert settled is not None
            assert settled.reserved_actions == 0
            assert settled.settled_actions == 1
            assert settled.settled_subagent_spawns == 1
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_05_handoff_reparents_child_settlement_to_target_root(tmp_path: Path) -> None:
    """P1-05：transfer_pending_delivery_targets 将在途子任务重挂至新根 T 后，后续 settle_root_step_budget 准确计入 T 而旧根 S 归零。"""
    register_delegation_plugins()
    engine = create_test_sqlite_engine(tmp_path / "p1-05-handoff.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="p105-u", password="x", role=UserRole.ADMIN))
            sess_s = AgentSession(id="sess-s-budget", owner_id=1, thread_id="th-s", title="旧会话S", cancel_epoch=0)
            sess_t = AgentSession(id="sess-t-budget", owner_id=1, thread_id="th-t", title="新会话T", cancel_epoch=0)
            db.add_all([sess_s, sess_t])
            await db.flush()

            run_s = await create_run(
                db,
                1,
                session_id=sess_s.id,
                thread_id=sess_s.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="旧根S",
                run_settings=RunRuntimeSettings(root_max_total_actions=5, root_max_model_calls=4, root_max_total_tokens=200),
            )
            child = await create_run(
                db,
                1,
                session_id=sess_s.id,
                parent_run_id=run_s.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="在途子任务C",
            )
            run_t = await create_run(
                db,
                1,
                session_id=sess_t.id,
                thread_id=sess_t.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="新根T",
                run_settings=RunRuntimeSettings(root_max_total_actions=5, root_max_model_calls=4, root_max_total_tokens=200),
            )
            s_id, c_id, t_id = run_s.id, child.id, run_t.id

        async with sessions.begin() as db:
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=s_id,
                target_session_id="sess-t-budget",
                target_thread_id="th-t",
                target_run_id=t_id,
            )
            assert moved == 1

        async with sessions.begin() as db:
            c_row = await db.get(AgentRun, c_id)
            assert c_row is not None and c_row.parent_run_id == t_id
            await settle_root_step_budget(db, run_id=c_id, model_calls=1, total_tokens=42)

        async with sessions() as db:
            s_final = await load_root_budget_tracker(db, run_id=s_id)
            t_final = await load_root_budget_tracker(db, run_id=t_id)
            assert s_final is not None
            assert s_final.settled_model_calls == 0
            assert s_final.settled_total_tokens == 0
            assert t_final is not None
            assert t_final.settled_model_calls == 1
            assert t_final.settled_total_tokens == 42
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg_tool_turn_settles_and_releases_reserved_actions() -> None:
    async def save_note() -> str:
        return "已保存"

    async def resolve_tools(_db, _run):
        tool = make_test_tool("save_note", save_note, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)
        return resolved_toolset([tool])

    async with isolated_postgres_db("loom_tool_turn") as (_, sessions, _):
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tool-turn", password="x", role=UserRole.USER))
            run = await create_run(db, 1, input_text="保存笔记", root_max_total_actions=2)

        model = ScriptedChatModel(responses=[ai_tool_calls([{"id": "save", "name": "save_note", "args": {}}]), ai_text("笔记已保存")])
        result = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools)
        assert result.state == RunState.COMPLETED
        assert extract_tool_returns(model.seen_messages[-1])[-1].content == "已保存"
        async with sessions.begin() as db:
            budget = await load_root_budget_tracker(db, run_id=run.id)
            assert budget is not None and (budget.settled_actions, budget.reserved_actions) == (1, 0)
            reserved, _ = await reserve_root_budget_action(db, run_id=run.id, action_id="not-sent")
            assert reserved
            released = await release_root_budget_action(db, run_id=run.id, action_id="not-sent")
            assert released is not None and (released.settled_actions, released.reserved_actions) == (1, 0)


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_dual_connection_concurrent_action_cap_and_handoff() -> None:
    """PG 16 双连接实测（自动清理临时库）：
    1) max_total_actions=1 下两个 PG 连接并发 reserve_root_budget_action，严格 1 胜 1 拒；
    2) 正反根 ID 顺序转交后 settle_root_step_budget 准确计入新根且无死锁。
    """
    register_delegation_plugins()
    db_name = f"loom_p10506_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 16 双连接预算并发实验")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG 16 双连接预算并发实验: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        async with sessions.begin() as db:
            db.add(Admin(id=1, username="pg-budget", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
            root_act = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="PG16并发动作上限根",
                run_settings=RunRuntimeSettings(root_max_total_actions=1, root_max_model_calls=4, root_max_total_tokens=100),
            )
            c1 = await create_run(db, 1, parent_run_id=root_act.id, agent_system_prompt="", agent_max_output_tokens=80, input_text="c1")
            c2 = await create_run(db, 1, parent_run_id=root_act.id, agent_system_prompt="", agent_max_output_tokens=80, input_text="c2")
            root_act_id, c1_id, c2_id = root_act.id, c1.id, c2.id

        barrier = asyncio.Barrier(2)

        async def _try_reserve(run_id: str, action_id: str) -> bool:
            await barrier.wait()
            async with sessions.begin() as db:
                ok, _ = await reserve_root_budget_action(db, run_id=run_id, action_id=action_id, units=1)
                return ok

        res_a, res_b = await asyncio.gather(_try_reserve(c1_id, "act:pg:1"), _try_reserve(c2_id, "act:pg:2"))
        assert sum(1 for ok in (res_a, res_b) if ok) == 1

        async with sessions() as db:
            tr = await load_root_budget_tracker(db, run_id=root_act_id)
            assert tr is not None and tr.reserved_actions == 1

        # 正反根 ID 顺序转交后 settle_root_step_budget 准确归属新根
        for pair_idx, (src_id, dst_id) in enumerate((("11111111-root-a", "99999999-root-b"), ("99999999-root-c", "11111111-root-d"))):
            sess_src_id = f"pg-sess-src-{pair_idx}"
            sess_dst_id = f"pg-sess-dst-{pair_idx}"
            child_id = f"pg-child-{pair_idx}-{uuid4().hex[:8]}"
            async with sessions.begin() as db:
                db.add_all(
                    [
                        AgentSession(id=sess_src_id, owner_id=1, thread_id=f"th-src-{pair_idx}", title="S", cancel_epoch=0),
                        AgentSession(id=sess_dst_id, owner_id=1, thread_id=f"th-dst-{pair_idx}", title="T", cancel_epoch=0),
                    ]
                )
                db.add_all(
                    [
                        AgentRun(id=src_id, owner_id=1, session_id=sess_src_id, thread_id=f"th-src-{pair_idx}", state=RunState.RUNNING, is_deleted=0, status=1),
                        AgentRun(id=dst_id, owner_id=1, session_id=sess_dst_id, thread_id=f"th-dst-{pair_idx}", state=RunState.QUEUED, is_deleted=0, status=1),
                        AgentRun(
                            id=child_id,
                            owner_id=1,
                            parent_run_id=src_id,
                            session_id=sess_src_id,
                            thread_id=f"th-c-{pair_idx}",
                            state=RunState.RUNNING,
                            execution_mode=RunExecutionMode.BACKGROUND.value,
                            is_deleted=0,
                            status=1,
                        ),
                    ]
                )
                await db.flush()
                await initialize_root_budget(db, src_id, max_total_actions=5, max_model_calls=5, max_total_tokens=200)
                await initialize_root_budget(db, dst_id, max_total_actions=5, max_model_calls=5, max_total_tokens=200)

            async with sessions.begin() as db:
                moved = await transfer_pending_delivery_targets(
                    db,
                    source_run_id=src_id,
                    target_session_id=sess_dst_id,
                    target_thread_id=f"th-dst-{pair_idx}",
                    target_run_id=dst_id,
                )
                assert moved == 1

            async with sessions.begin() as db:
                await settle_root_step_budget(db, run_id=child_id, model_calls=1, total_tokens=42)

            async with sessions() as db:
                src_final = await load_root_budget_tracker(db, run_id=src_id)
                dst_final = await load_root_budget_tracker(db, run_id=dst_id)
                assert src_final is not None and src_final.settled_total_tokens == 0
                assert dst_final is not None and dst_final.settled_total_tokens == 42
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db_name AND pid <> pg_backend_pid()"),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.anyio
async def test_p1_06_root_budget_usage_limits_enforcement(tmp_path: Path) -> None:
    """P1-06：run_harness_loop 基于原子 DB RootBudgetSnapshot 预检并通过 Pydantic AI 原生 UsageLimits 强制封顶。"""
    engine = create_test_sqlite_engine(tmp_path / "p1-06-usage-limits.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="p106-ul", password="x", role=UserRole.ADMIN))
            run_ok = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="预算内正常执行并结算",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=2),
            )
            run_tok_exhausted = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="Token 预算已耗尽",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=10),
            )
            run_call_exhausted = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="调用次数已耗尽",
                run_settings=RunRuntimeSettings(root_max_total_tokens=1000, root_max_model_calls=1),
            )
            await settle_root_step_budget(db, run_id=run_tok_exhausted.id, model_calls=1, total_tokens=100)
            await settle_root_step_budget(db, run_id=run_call_exhausted.id, model_calls=1, total_tokens=10)
            ok_id, tok_id, call_id = run_ok.id, run_tok_exhausted.id, run_call_exhausted.id

        # 1) 预算充足时执行成功并原子结算 actual usage（40 in + 20 out = 60）
        done_ok = await execute_text_run(
            sessions,
            ok_id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="ok")], usage=RequestUsage(input_tokens=40, output_tokens=20))]),
        )
        assert done_ok.state == RunState.COMPLETED
        async with sessions() as db:
            tr_ok = await load_root_budget_tracker(db, run_id=ok_id)
            assert tr_ok is not None
            assert tr_ok.settled_model_calls == 1
            assert tr_ok.settled_total_tokens == 60
            assert tr_ok.remaining_tokens == 40
            assert tr_ok.remaining_model_calls == 1

        # 2) Token 已耗尽：预检阶段直接阻断，底层模型零调用
        tok_model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="should-not-run")])])
        done_tok = await execute_text_run(sessions, tok_id, tok_model)
        assert done_tok.state == RunState.FAILED
        assert len(tok_model.seen_messages) == 0

        # 3) 模型调用次数已耗尽：预检阶段直接阻断，底层模型零调用
        call_model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="should-not-run")])])
        done_call = await execute_text_run(sessions, call_id, call_model)
        assert done_call.state == RunState.FAILED
        assert len(call_model.seen_messages) == 0
    finally:
        await engine.dispose()
