# -*- coding: utf-8 -*-
"""P1-05（转交预算原子性）与 P1-06（在途 Token 预留防并发超发、转交在途模型预留迁移、生产 create_run 自动初始化根预算）回归测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.concurrency import RootUsageBudgetTracker
from app.core.config import BaseConfig, get_config
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode, RunState
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.runtime.attempts import (
    initialize_root_budget,
    load_root_budget_tracker,
    reserve_root_budget_action,
    reserve_root_model_call,
    settle_root_model_usage,
)
from app.services.runtime.lifecycle import RootBudgetExceededError, create_run
from app.services.sessions.delegation import register_delegation_plugins, transfer_pending_delivery_targets
from tests.support.v2 import create_test_sqlite_engine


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


def test_p1_06_root_usage_budget_tracker_in_flight_token_reservation_prevents_oversubscription() -> None:
    """P1-06 纯单测：100 Token 上限下两笔 80 Token 并发预留必须拒绝第二笔，绝不超发至 160/100。"""
    tracker = RootUsageBudgetTracker(max_total_actions=10, max_model_calls=5, max_total_tokens=100)

    ok1, reason1 = tracker.reserve_model_call("model:r1:t1:1", calls=1, reserve_tokens=80, run_id="r1")
    assert (ok1, reason1) == (True, None)
    assert tracker.in_flight_reserved_tokens == 80
    assert tracker.remaining_tokens == 20
    assert tracker.in_flight_model_ops["model:r1:t1:1"] == {
        "calls": 1,
        "reserved_tokens": 80,
        "run_id": "r1",
    }

    # 幂等重入同一 op_id 不重复占额
    assert tracker.reserve_model_call("model:r1:t1:1", calls=1, reserve_tokens=80, run_id="r1") == (True, None)
    assert tracker.in_flight_reserved_tokens == 80

    # 并发第二笔请求 80 Token：80 + 80 = 160 > 100 -> 立即拒绝
    ok2, reason2 = tracker.reserve_model_call("model:r2:t2:1", calls=1, reserve_tokens=80, run_id="r2")
    assert (ok2, reason2) == (False, "root_tokens_budget_exceeded")
    assert "model:r2:t2:1" not in tracker.in_flight_model_ops

    # 并发小请求 20 Token：80 + 20 <= 100 -> 允许
    ok3, reason3 = tracker.reserve_model_call("model:r3:t3:1", calls=1, reserve_tokens=20, run_id="r3")
    assert (ok3, reason3) == (True, None)
    assert tracker.remaining_tokens == 0

    # 持久化往返保留全部在途预留与所属 run_id
    roundtrip = RootUsageBudgetTracker.from_dict(tracker.to_dict())
    assert roundtrip.in_flight_reserved_tokens == 100
    assert roundtrip.in_flight_model_ops == tracker.in_flight_model_ops

    # 结算第一笔实际消耗 75 Token -> 释放 80 预留，累计 settled=75, in_flight=20, remaining=5
    roundtrip.settle_model_usage("model:r1:t1:1", model_calls=1, total_tokens=75)
    assert roundtrip.settled_total_tokens == 75
    assert roundtrip.in_flight_reserved_tokens == 20
    assert roundtrip.remaining_tokens == 5
    assert "model:r1:t1:1" not in roundtrip.in_flight_model_ops


@pytest.mark.anyio
async def test_p1_06_create_run_auto_initializes_root_budget_from_settings(tmp_path: Path) -> None:
    """P1-06：生产 create_run 按 RunRuntimeSettings / BaseConfig 配置自动初始化根任务预算，无需手调 initialize_root_budget。"""
    cfg = BaseConfig(
        RUN_ROOT_MAX_TOTAL_ACTIONS=12,
        RUN_ROOT_MAX_MODEL_CALLS=4,
        RUN_ROOT_MAX_TOTAL_TOKENS=100,
    )
    run_settings = cfg.to_run_runtime_settings()
    assert run_settings.root_max_total_actions == 12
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
            assert root.root_budget_state is not None
            assert child.root_budget_state is None
            root_id, child_id = root.id, child.id

        async with sessions.begin() as db:
            tracker = await load_root_budget_tracker(db, run_id=child_id)
            assert tracker is not None
            assert tracker.max_total_actions == 12
            assert tracker.max_model_calls == 4
            assert tracker.max_total_tokens == 100

            # 未显式传 reserve_tokens 时按 run.agent_max_output_tokens=80 预留，第二笔并发请求必须被拒绝
            ok1, r1, t1 = await reserve_root_model_call(db, run_id=root_id, op_id=f"model:{root_id}:tok:1", calls=1)
            assert (ok1, r1) == (True, None)
            assert t1 is not None and t1.in_flight_reserved_tokens == 80

            ok2, r2, _t2 = await reserve_root_model_call(db, run_id=child_id, op_id=f"model:{child_id}:tok:1", calls=1)
            assert (ok2, r2) == (False, "root_tokens_budget_exceeded")

            # 第一笔结算 60 Token 后释放 80 预留，子任务后续调用（按剩余 40 封顶预留）可放行
            await settle_root_model_usage(db, run_id=root_id, op_id=f"model:{root_id}:tok:1", model_calls=1, total_tokens=60)
            ok3, r3, t3 = await reserve_root_model_call(db, run_id=child_id, op_id=f"model:{child_id}:tok:2", calls=1)
            assert (ok3, r3) == (True, None)
            assert t3 is not None and t3.settled_total_tokens == 60 and t3.in_flight_reserved_tokens == 40
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_05_p1_06_handoff_migrates_in_flight_model_and_rolls_back_when_target_full(tmp_path: Path) -> None:
    """P1-05 & P1-06：
    1) 转交在途子任务时同步迁移 subagent + tool_action + model/tokens 全部在途预留至新根 T；
       随后子任务结算 42 Token 精确冲抵 T 的 in_flight，旧根 S 零残留；
    2) 目标根 T 满额（动作/模型调用/Token 任一不足）时，转交必须抛出 RootBudgetExceededError 并整体回滚，
       绝不释放旧根 S 额度或提交无预算转交（正反根 ID 顺序均覆盖）。
    """
    register_delegation_plugins()
    engine = create_test_sqlite_engine(tmp_path / "p1-05-06-handoff.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="p105-u", password="x", role=UserRole.ADMIN))
            sess_s = AgentSession(id="sess-s-budget", owner_id=1, thread_id="th-s", title="旧会话S", cancel_epoch=0)
            sess_t = AgentSession(id="sess-t-budget", owner_id=1, thread_id="th-t", title="新会话T", cancel_epoch=0)
            sess_full = AgentSession(id="sess-f-budget", owner_id=1, thread_id="th-f", title="满额会话F", cancel_epoch=0)
            db.add_all([sess_s, sess_t, sess_full])
            await db.flush()

            run_s = await create_run(
                db,
                1,
                session_id=sess_s.id,
                thread_id=sess_s.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="旧根S",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=5,
                    root_max_model_calls=4,
                    root_max_total_tokens=200,
                ),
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
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=5,
                    root_max_model_calls=4,
                    root_max_total_tokens=200,
                ),
            )
            run_full = await create_run(
                db,
                1,
                session_id=sess_full.id,
                thread_id=sess_full.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="满额根F",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=1,
                    root_max_model_calls=1,
                    root_max_total_tokens=30,
                ),
            )
            s_id, c_id, t_id, f_id = run_s.id, child.id, run_t.id, run_full.id

            # 在旧根 S 上为子任务 C 登记 subagent、tool_action 与在途 model（calls=1, reserve_tokens=50）
            ok_sub, _ = await reserve_root_budget_action(db, run_id=c_id, action_id=f"subagent:{c_id}", units=1)
            ok_act, _ = await reserve_root_budget_action(db, run_id=c_id, action_id="tool_action:act-in-flight", units=1)
            op_id = f"model:{c_id}:lease1:1"
            ok_mod, _, _ = await reserve_root_model_call(db, run_id=c_id, op_id=op_id, calls=1, reserve_tokens=50)
            assert ok_sub and ok_act and ok_mod

        # 1) 目标根 F 额度不足（动作上限 1 且 Token 上限 30 < 50）：转交必须失败回滚，旧根 S 零释放，C 仍归属 S
        with pytest.raises(RootBudgetExceededError):
            async with sessions.begin() as db:
                await transfer_pending_delivery_targets(
                    db,
                    source_run_id=s_id,
                    target_session_id="sess-f-budget",
                    target_thread_id="th-f",
                    target_run_id=f_id,
                )

        async with sessions() as db:
            c_row = await db.get(AgentRun, c_id)
            assert c_row is not None and c_row.parent_run_id == s_id
            s_tracker = await load_root_budget_tracker(db, run_id=s_id)
            f_tracker = await load_root_budget_tracker(db, run_id=f_id)
            assert s_tracker is not None
            assert f"subagent:{c_id}" in s_tracker.reserved_by_action
            assert "tool_action:act-in-flight" in s_tracker.reserved_by_action
            assert op_id in s_tracker.in_flight_model_ops
            assert f_tracker is not None and f_tracker.committed_and_reserved == 0 and f_tracker.in_flight_model_ops == {}

        # 2) 转交给额度充足的新根 T：全部在途预留原子迁至 T，旧根 S 归零；随后结算 42 Token 精准落到 T 且 S 零残留
        async with sessions.begin() as db:
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=s_id,
                target_session_id="sess-t-budget",
                target_thread_id="th-t",
                target_run_id=t_id,
            )
            assert moved == 1

        async with sessions() as db:
            s_after = await load_root_budget_tracker(db, run_id=s_id)
            t_after = await load_root_budget_tracker(db, run_id=t_id)
            assert s_after is not None
            assert s_after.committed_and_reserved == 0
            assert s_after.committed_and_reserved_model_calls == 0
            assert s_after.in_flight_reserved_tokens == 0
            assert s_after.in_flight_model_ops == {}

            assert t_after is not None
            assert f"subagent:{c_id}" in t_after.reserved_by_action
            assert "tool_action:act-in-flight" in t_after.reserved_by_action
            assert op_id in t_after.in_flight_model_ops
            assert t_after.in_flight_reserved_tokens == 50

        async with sessions.begin() as db:
            await settle_root_model_usage(db, run_id=c_id, op_id=op_id, model_calls=1, total_tokens=42)

        async with sessions() as db:
            s_final = await load_root_budget_tracker(db, run_id=s_id)
            t_final = await load_root_budget_tracker(db, run_id=t_id)
            assert s_final is not None
            assert s_final.in_flight_model_ops == {}
            assert s_final.settled_total_tokens == 0
            assert t_final is not None
            assert t_final.in_flight_model_ops == {}
            assert t_final.in_flight_reserved_tokens == 0
            assert t_final.settled_model_calls == 1
            assert t_final.settled_total_tokens == 42
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_p1_05_p1_06_dual_connection_concurrent_token_cap_and_handoff_atomicity() -> None:
    """PG 16 双连接实测（自动清理临时库）：
    1) 100 Token 上限（经生产 create_run 自动初始化）下两个 PG 连接并发申请 80 Token，严格 1 胜 1 拒，绝不超发到 160/100；
    2) 正反根 ID 顺序（old < new 与 old > new）下目标根满额转交整体原子拒绝回滚，且无死锁、无旧根残留占额。
    """
    register_delegation_plugins()
    db_name = f"yp_p10506_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 16 双连接预算并发实验")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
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
            root_tok = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="PG16并发Token上限根",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=4),
            )
            c1 = await create_run(db, 1, parent_run_id=root_tok.id, agent_system_prompt="", agent_max_output_tokens=80, input_text="c1")
            c2 = await create_run(db, 1, parent_run_id=root_tok.id, agent_system_prompt="", agent_max_output_tokens=80, input_text="c2")
            root_tok_id, c1_id, c2_id = root_tok.id, c1.id, c2.id

        # 1) 双连接同时在 100 Token 上限下争抢 80 Token 预留
        barrier = asyncio.Barrier(2)

        async def _try_reserve(run_id: str, op_id: str) -> tuple[bool, str | None]:
            await barrier.wait()
            async with sessions.begin() as db:
                ok, reason, _ = await reserve_root_model_call(
                    db,
                    run_id=run_id,
                    op_id=op_id,
                    calls=1,
                    reserve_tokens=80,
                )
                return ok, reason

        res_a, res_b = await asyncio.gather(
            _try_reserve(c1_id, f"model:{c1_id}:pg:1"),
            _try_reserve(c2_id, f"model:{c2_id}:pg:1"),
        )
        outcomes = [res_a, res_b]
        assert sum(1 for ok, _ in outcomes if ok) == 1
        assert sum(1 for ok, r in outcomes if not ok and r == "root_tokens_budget_exceeded") == 1

        winner_run, winner_op = (c1_id, f"model:{c1_id}:pg:1") if res_a[0] else (c2_id, f"model:{c2_id}:pg:1")
        async with sessions.begin() as db:
            await settle_root_model_usage(db, run_id=winner_run, op_id=winner_op, model_calls=1, total_tokens=80)
        async with sessions() as db:
            tr = await load_root_budget_tracker(db, run_id=root_tok_id)
            assert tr is not None
            assert tr.settled_total_tokens == 80
            assert tr.in_flight_reserved_tokens == 0

        # 2) 正反根 ID 顺序测试（确保 sorted((old_root_id, new_root_id)) 锁序与满额回滚无死锁）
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
                        AgentRun(
                            id=src_id,
                            owner_id=1,
                            session_id=sess_src_id,
                            thread_id=f"th-src-{pair_idx}",
                            state=RunState.RUNNING,
                            is_deleted=0,
                            status=1,
                        ),
                        AgentRun(
                            id=dst_id,
                            owner_id=1,
                            session_id=sess_dst_id,
                            thread_id=f"th-dst-{pair_idx}",
                            state=RunState.QUEUED,
                            is_deleted=0,
                            status=1,
                        ),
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
                await initialize_root_budget(db, dst_id, max_total_actions=1, max_model_calls=1, max_total_tokens=20)
                await reserve_root_budget_action(db, run_id=child_id, action_id=f"subagent:{child_id}", units=1)
                op_child = f"model:{child_id}:pg:1"
                ok_m, _, _ = await reserve_root_model_call(db, run_id=child_id, op_id=op_child, calls=1, reserve_tokens=50)
                assert ok_m is True

            # 满额转交必须拒绝并回滚，旧根占额与父关系原封不动
            with pytest.raises(RootBudgetExceededError):
                async with sessions.begin() as db:
                    await transfer_pending_delivery_targets(
                        db,
                        source_run_id=src_id,
                        target_session_id=sess_dst_id,
                        target_thread_id=f"th-dst-{pair_idx}",
                        target_run_id=dst_id,
                    )

            async with sessions() as db:
                c_check = await db.get(AgentRun, child_id)
                assert c_check is not None and c_check.parent_run_id == src_id
                src_tr = await load_root_budget_tracker(db, run_id=src_id)
                dst_tr = await load_root_budget_tracker(db, run_id=dst_id)
                assert src_tr is not None and op_child in src_tr.in_flight_model_ops
                assert dst_tr is not None and dst_tr.in_flight_model_ops == {} and dst_tr.committed_and_reserved == 0

            # 扩容目标根后转交成功，随后在途模型调用结算到新根且旧根 in_flight 归零
            async with sessions.begin() as db:
                await initialize_root_budget(db, dst_id, max_total_actions=5, max_model_calls=5, max_total_tokens=200)
                moved = await transfer_pending_delivery_targets(
                    db,
                    source_run_id=src_id,
                    target_session_id=sess_dst_id,
                    target_thread_id=f"th-dst-{pair_idx}",
                    target_run_id=dst_id,
                )
                assert moved == 1

            async with sessions.begin() as db:
                await settle_root_model_usage(db, run_id=child_id, op_id=op_child, model_calls=1, total_tokens=42)

            async with sessions() as db:
                src_final = await load_root_budget_tracker(db, run_id=src_id)
                dst_final = await load_root_budget_tracker(db, run_id=dst_id)
                assert src_final is not None and src_final.in_flight_model_ops == {} and src_final.committed_and_reserved == 0
                assert dst_final is not None and dst_final.in_flight_model_ops == {} and dst_final.settled_total_tokens == 42
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.anyio
async def test_p1_06_input_plus_output_accounting_and_outbound_max_tokens_clamping(tmp_path: Path) -> None:
    """P1-06 反例精准回归：max_total_tokens=100, max_output_tokens=80，每次调用 (40 input + 20 output)：
    1) Call 1 发包前必须计入 40 输入估算并将出站 model_settings['max_tokens'] 封顶为 100 - est_in（<=60），结算 60/100（剩余 40）；
    2) Call 2 发包前 remaining=40 <= est_in(>=40)，必须在触达底层模型前抛出 UsageLimitExceeded 阻断（底层模型 0 次收到 Call 2），总消耗绝不超过 100；
    3) 当剩余预算足以覆盖 input + 部分 output（例如剩余 55，est_in=40）时，
       出站 model_settings['max_tokens'] 必须被精确钳制到 15，且在流式/异常释放场景下账本零泄漏。
    """
    from contextlib import asynccontextmanager
    from pydantic_ai.exceptions import UsageLimitExceeded
    from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, UserPromptPart
    from pydantic_ai.models import Model, ModelRequestParameters
    from pydantic_ai.usage import RequestUsage

    from app.services.harness.context import estimate_wire_request_input_tokens
    from app.services.runtime.attempts import release_root_model_call
    from app.services.runtime.steps import _WireBudgetEnforcingModel

    engine = create_test_sqlite_engine(tmp_path / "p1-06-wire-clamp.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="p106-clamp", password="x", role=UserRole.ADMIN))
            run_reject = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="反例阻断根",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=10),
            )
            run_clamp = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="反例钳制根",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=10),
            )
            run_reject_id, run_clamp_id = run_reject.id, run_clamp.id

        # 1) 直接内核账本反例验证：(40 in + 20 out) x 2 under max_total_tokens=100, max_output_tokens=80
        async with sessions.begin() as db:
            ok1, r1, t1 = await reserve_root_model_call(
                db,
                run_id=run_reject_id,
                op_id="direct-op-1",
                calls=1,
                estimated_input_tokens=40,
                requested_max_output_tokens=80,
            )
            assert (ok1, r1) == (True, None)
            assert t1 is not None and t1.reserved_tokens_by_op["direct-op-1"] == 100  # 40 in + 60 clamped out
            await settle_root_model_usage(db, run_id=run_reject_id, op_id="direct-op-1", model_calls=1, total_tokens=60)
            # Call 2: remaining=40, estimated_input=40 -> 剩余 0 输出空间，必须拒绝！
            ok2, r2, t2 = await reserve_root_model_call(
                db,
                run_id=run_reject_id,
                op_id="direct-op-2",
                calls=1,
                estimated_input_tokens=40,
                requested_max_output_tokens=80,
            )
            assert (ok2, r2) == (False, "root_tokens_budget_exceeded")
            assert t2 is not None and t2.settled_total_tokens == 60 and t2.in_flight_reserved_tokens == 0

        # 2) 真实 _WireBudgetEnforcingModel 发包边界测试：验证实际传给底层 Model.request 的 model_settings['max_tokens'] 被钳制且 Call 2 零发包
        seen_settings: list[dict | None] = []
        call_usages = [
            RequestUsage(input_tokens=40, output_tokens=20),
            RequestUsage(input_tokens=40, output_tokens=20),
        ]

        class _RecordingModel(Model):
            @property
            def model_name(self) -> str:
                return "recording-model"

            @property
            def system(self) -> str:
                return "test"

            async def request(self, messages, model_settings, model_request_parameters):
                idx = len(seen_settings)
                seen_settings.append(dict(model_settings) if model_settings is not None else None)
                usage = call_usages[idx] if idx < len(call_usages) else RequestUsage(input_tokens=40, output_tokens=20)
                return ModelResponse(parts=[TextPart(content=f"reply-{idx}")], usage=usage)

            @asynccontextmanager
            async def request_stream(self, messages, model_settings, model_request_parameters, run_context=None):
                seen_settings.append(dict(model_settings) if model_settings is not None else None)
                raise RuntimeError("simulated_stream_abort")
                yield  # pragma: no cover

        async with sessions.begin() as db:
            run_wire = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="wire-test",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=10),
            )
            run_wire_id = run_wire.id

        seq_counter = {"n": 0}

        def _make_enforcing(target_run_id: str) -> _WireBudgetEnforcingModel:
            async def _before(est_in: int, req_out: int | None) -> tuple[str | None, int | None]:
                seq_counter["n"] += 1
                op_id = f"wire:{target_run_id}:{seq_counter['n']}"
                async with sessions.begin() as db:
                    ok, reason, tracker = await reserve_root_model_call(
                        db,
                        run_id=target_run_id,
                        op_id=op_id,
                        calls=1,
                        estimated_input_tokens=est_in,
                        requested_max_output_tokens=req_out,
                    )
                if not ok:
                    raise UsageLimitExceeded(reason or "root_tokens_budget_exceeded")
                clamped = None
                if tracker is not None and tracker.max_total_tokens is not None:
                    clamped = max(1, int(tracker.reserved_tokens_by_op.get(op_id, 0)) - est_in)
                return op_id, clamped

            async def _after(op_id: str, total_tokens: int) -> None:
                async with sessions.begin() as db:
                    await settle_root_model_usage(
                        db, run_id=target_run_id, op_id=op_id, model_calls=1, total_tokens=total_tokens
                    )

            async def _failed(op_id: str) -> None:
                async with sessions.begin() as db:
                    await release_root_model_call(db, run_id=target_run_id, op_id=op_id)

            return _WireBudgetEnforcingModel(
                _RecordingModel(),
                assemble_wire=lambda msgs: asyncio.sleep(0, result=msgs),
                estimate_input_tokens=lambda msgs, params: estimate_wire_request_input_tokens(
                    msgs, model_request_parameters=params
                ),
                on_before_request=_before,
                on_after_request=_after,
                on_request_failed=_failed,
            )

        # 构造估算约 40 Token 的真实消息（32 个汉字 + 8 framing = 40 tokens）
        prompt_40_msg = [ModelRequest(parts=[UserPromptPart(content="测" * 32)])]
        est_40 = estimate_wire_request_input_tokens(prompt_40_msg)
        assert est_40 == 40

        enforced_reject = _make_enforcing(run_wire_id)
        # Call 1：传入 max_tokens=80 -> 必须被钳制到 100 - 40 = 60，结算 60/100
        await enforced_reject.request(prompt_40_msg, {"max_tokens": 80}, ModelRequestParameters())
        assert len(seen_settings) == 1
        assert seen_settings[0] is not None and seen_settings[0]["max_tokens"] == 60

        # Call 2：remaining=40 <= est_in=40 -> 必须在发包前抛 UsageLimitExceeded，底层模型绝不收到第 2 次请求
        with pytest.raises(UsageLimitExceeded):
            await enforced_reject.request(prompt_40_msg, {"max_tokens": 80}, ModelRequestParameters())
        assert len(seen_settings) == 1

        async with sessions() as db:
            tr_wire = await load_root_budget_tracker(db, run_id=run_wire_id)
            assert tr_wire is not None
            assert tr_wire.settled_total_tokens == 60
            assert tr_wire.in_flight_reserved_tokens == 0

        # 3) 当有剩余输出空间（先结算 45/100 -> 剩余 55，再发 40 input 请求）：出站 max_tokens 必须钳制到 55 - 40 = 15
        seen_settings.clear()
        call_usages[:] = [RequestUsage(input_tokens=40, output_tokens=15)]
        async with sessions.begin() as db:
            await settle_root_model_usage(db, run_id=run_clamp_id, op_id="prior-1", model_calls=1, total_tokens=45)

        enforced_clamp = _make_enforcing(run_clamp_id)
        await enforced_clamp.request(prompt_40_msg, {"max_tokens": 80}, ModelRequestParameters())
        assert len(seen_settings) == 1
        assert seen_settings[0] is not None and seen_settings[0]["max_tokens"] == 15

        async with sessions() as db:
            tr_clamp = await load_root_budget_tracker(db, run_id=run_clamp_id)
            assert tr_clamp is not None
            assert tr_clamp.settled_total_tokens == 100
            assert tr_clamp.remaining_tokens == 0

        # 4) 验证流式调用同样钳制 max_tokens 且发生异常时立即释放预留零泄漏
        seen_settings.clear()
        async with sessions.begin() as db:
            run_stream = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=80,
                input_text="stream-clamp",
                run_settings=RunRuntimeSettings(root_max_total_tokens=100, root_max_model_calls=10),
            )
            run_stream_id = run_stream.id

        enforced_stream = _make_enforcing(run_stream_id)
        with pytest.raises(RuntimeError, match="simulated_stream_abort"):
            async with enforced_stream.request_stream(prompt_40_msg, {"max_tokens": 80}, ModelRequestParameters()):
                pass
        assert len(seen_settings) == 1
        assert seen_settings[0] is not None and seen_settings[0]["max_tokens"] == 60

        async with sessions() as db:
            tr_stream = await load_root_budget_tracker(db, run_id=run_stream_id)
            assert tr_stream is not None
            assert tr_stream.settled_total_tokens == 0
            assert tr_stream.in_flight_reserved_tokens == 0
    finally:
        await engine.dispose()
