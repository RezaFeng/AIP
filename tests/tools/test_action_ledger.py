# -*- coding: utf-8 -*-
"""Stage 2C 验收测试：有副作用工具操作台账（loom_run_tool_action）、五边界状态机、旧尝试围栏与 PG RLS 迁移。"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from pydantic_ai.exceptions import ToolFailed
from pydantic_ai.messages import ToolCallPart, ToolReturn
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.run import RunCallFailure, ToolActionState, ToolFailureDisposition
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.db import session as _db_session_hooks  # noqa: F401
from app.models.run import AgentRun, RunToolAction
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
)
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    apply_action_approval_decision,
    complete_action_dispatch,
    list_step_tool_actions,
    mark_action_waiting_approval,
    prepare_planned_tool_actions,
)
from app.services.auth.authorization import ToolDefinition
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.definitions import RemoteToolError, ToolNotSentError
from app.services.tools.bindings import active_tool_context, build_tool_spec
from tests.support.migrations import run_alembic_cmd
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_action_ledger_five_boundaries_parallel_same_args_and_stale_attempt_fencing(tmp_path: Path) -> None:
    """验证 5 边界状态机、同参并行动作按 step_seq 区分、重复准入幂等、CAS 单次派发权与迟到旧 Attempt 仅提供待核实收据。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2c-ledger.db",
        users=(TestUserSpec(id=1, username="u2c", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="2C 状态机与围栏测试")
            claimed = await claim_run(db, run.id, lease_seconds=60)
            attempt1 = attempt_from_run(claimed)

            # Boundary 1: Plan commit with two identical-arg intentional actions -> distinct stable IDs via step_seq
            planned = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id="step-cp-1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-same-0",
                        tool_name="mcp_1_charge",
                        tool_version="mcp:1:v1",
                        args_digest="a" * 64,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.IDEMPOTENT.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=1,
                        tool_call_id="tc-same-1",
                        tool_name="mcp_1_charge",
                        tool_version="mcp:1:v1",
                        args_digest="a" * 64,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.IDEMPOTENT.value,
                    ),
                ],
            )
            assert len(planned) == 2
            assert planned[0].id != planned[1].id
            assert planned[0].state == ToolActionState.PREPARED.value

            # Idempotent re-prepare reuses exact same action IDs
            replanned = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id="step-cp-1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-same-0",
                        tool_name="mcp_1_charge",
                        tool_version="mcp:1:v1",
                        args_digest="a" * 64,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.IDEMPOTENT.value,
                    ),
                ],
            )
            assert replanned[0].id == planned[0].id

            # Boundary 2: Approval transition WAITING_APPROVAL -> AUTHORIZED / REJECTED
            act0_id, act1_id = planned[0].id, planned[1].id
            await mark_action_waiting_approval(db, act0_id, tenant_id=1, interrupt_id="intr-1")
            await mark_action_waiting_approval(db, act1_id, tenant_id=1, interrupt_id="intr-1")
            await apply_action_approval_decision(db, act0_id, tenant_id=1, approved=True, auth_ref="intr:intr-1")
            await apply_action_approval_decision(db, act1_id, tenant_id=1, approved=False, auth_ref="intr:intr-1")

            rows = await list_step_tool_actions(db, tenant_id=1, run_id=claimed.id, committed_step_id="step-cp-1")
            assert [r.state for r in rows] == [ToolActionState.AUTHORIZED.value, ToolActionState.REJECTED.value]

            # Boundary 3: Pre-dispatch CAS -> DISPATCHING (second acquire fails)
            dispatched = await acquire_action_dispatch(db, act0_id, attempt=attempt1, auth_ref="intr:intr-1")
            assert dispatched.state == ToolActionState.DISPATCHING.value
            assert dispatched.dispatch_epoch == attempt1.epoch
            assert dispatched.dispatched_at is not None

            with pytest.raises(RunConflictError):
                await acquire_action_dispatch(db, act0_id, attempt=attempt1)

            # Simulate takeover: bump run lease_epoch (attempt1 is now stale!)
            run_row = await db.get(AgentRun, claimed.id)
            assert run_row is not None
            run_row.lease_epoch = attempt1.epoch + 1
            run_row.lease_token = "new-lease-token"

            # Stale attempt1 late completion MUST NOT overwrite state; records late_receipts only
            stale_row, committed = await complete_action_dispatch(
                db,
                act0_id,
                attempt=attempt1,
                outcome=ToolActionState.SUCCEEDED,
                external_receipt={"remote_tx_id": "tx-999"},
                result_ref={"content": "OK"},
            )
            assert committed is False
            assert stale_row.state == ToolActionState.DISPATCHING.value
            assert stale_row.external_receipt is not None
            assert stale_row.external_receipt["late_receipts"][0]["receipt"]["remote_tx_id"] == "tx-999"


@pytest.mark.anyio
@pytest.mark.parametrize("success", ["CHARGE_OK", ToolReturn(return_value="CHARGE_OK", metadata={"exit_code": 0})])
async def test_call_runner_distinguishes_not_sent_remote_failure_and_uncertain_unknown(tmp_path: Path, success: str | ToolReturn[str]) -> None:
    """验证 call_runner 在受控替身下精准区分 not_sent / remote_persistent_failure / UNKNOWN(uncertain) 且携带稳定 action.id。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2c-call-runner.db",
        users=(TestUserSpec(id=1, username="u2c_cr", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="2C call_runner 测试", tool_timeout_seconds=1)
            claimed = await claim_run(db, run.id, lease_seconds=60)
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=1,
                run_id=claimed.id,
                committed_step_id="step-cr",
                items=[
                    PlannedToolActionInput(0, "c-ok", "side_fx", "v1", "1" * 64, ToolEffect.WRITE.value, RecoveryPolicy.IDEMPOTENT.value),
                    PlannedToolActionInput(1, "c-notsent", "side_fx", "v1", "2" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                    PlannedToolActionInput(2, "c-remote", "side_fx", "v1", "3" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                    PlannedToolActionInput(3, "c-timeout", "side_fx", "v1", "4" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                ],
            )
            action_ids = [a.id for a in actions]

        spec = build_tool_spec(
            ToolDefinition(
                name="side_fx",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.IDEMPOTENT,
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=False,
            ),
            factory=None,
            enabled=lambda _r: True,
        )

        # 1) SUCCEEDED + carries stable action.id into ToolContext.runtime.action_id; duplicate dispatch blocked
        exec_count = 0
        seen_action_ids: list[str | None] = []

        async def _ok_handler(_args: dict[str, Any]) -> str | ToolReturn[str]:
            nonlocal exec_count
            exec_count += 1
            ctx = active_tool_context()
            seen_action_ids.append(ctx.runtime.action_id if ctx is not None else None)
            return success

        res_ok = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed.id,
            owner_id=1,
            lease_token=claimed.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name="side_fx", args={"n": 1}, tool_call_id="c-ok"),
            args={"n": 1},
            handler=_ok_handler,
            spec=spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=10,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
            action_id=action_ids[0],
        )
        assert res_ok == success
        assert exec_count == 1
        assert seen_action_ids == [action_ids[0]]

        # Duplicate invocation of already SUCCEEDED action MUST NOT re-execute handler; returns cached result!
        res_dup = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed.id,
            owner_id=1,
            lease_token=claimed.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name="side_fx", args={"n": 1}, tool_call_id="c-ok"),
            args={"n": 1},
            handler=_ok_handler,
            spec=spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=10,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
            action_id=action_ids[0],
        )
        assert res_dup == success
        assert exec_count == 1

        # 2) Confirmed NOT_SENT -> FAILED + failure_disposition=not_sent
        async def _not_sent_handler(_args: dict[str, Any]) -> str:
            raise ToolNotSentError("连接前被拦截", failure_code=RunCallFailure.PERMISSION_DENIED)

        with pytest.raises(ToolFailed):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="side_fx", args={"n": 2}, tool_call_id="c-notsent"),
                args={"n": 2},
                handler=_not_sent_handler,
                spec=spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=10,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=action_ids[1],
            )

        # 3) Confirmed remote persistent failure -> FAILED + failure_disposition=remote_persistent_failure
        async def _remote_fail_handler(_args: dict[str, Any]) -> str:
            raise RemoteToolError('{"error":"remote_error","confirmed_failure":true}', failure_code=RunCallFailure.REMOTE_ERROR)

        with pytest.raises(ToolFailed):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="side_fx", args={"n": 3}, tool_call_id="c-remote"),
                args={"n": 3},
                handler=_remote_fail_handler,
                spec=spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=10,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=action_ids[2],
            )

        # 4) In-flight timeout -> UNKNOWN + failure_disposition=uncertain (NEVER not_sent!)
        async def _timeout_handler(_args: dict[str, Any]) -> str:
            raise TimeoutError("upstream hung")

        with pytest.raises(ToolFailed):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="side_fx", args={"n": 4}, tool_call_id="c-timeout"),
                args={"n": 4},
                handler=_timeout_handler,
                spec=spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=10,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=action_ids[3],
            )

        async with env.sessions() as db:
            a0 = await db.get(RunToolAction, action_ids[0])
            a1 = await db.get(RunToolAction, action_ids[1])
            a2 = await db.get(RunToolAction, action_ids[2])
            a3 = await db.get(RunToolAction, action_ids[3])
            assert a0 is not None and a0.state == ToolActionState.SUCCEEDED.value
            assert a1 is not None and a1.state == ToolActionState.FAILED.value and a1.failure_disposition == ToolFailureDisposition.NOT_SENT.value
            assert (
                a2 is not None and a2.state == ToolActionState.FAILED.value and a2.failure_disposition == ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE.value
            )
            assert a3 is not None and a3.state == ToolActionState.UNKNOWN.value and a3.failure_disposition == ToolFailureDisposition.UNCERTAIN.value


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg_migration_015_roundtrip_check_and_rls_isolation() -> None:
    """在隔离 PG 16 临时库验证 015 升级、alembic check、降级/再升级往返及 loom_run_tool_action 双租户 RLS 强隔离。"""
    url = make_url(get_config().database_url)
    if not url.drivername.startswith("postgresql"):
        pytest.skip("当前环境未配置 PostgreSQL")

    pg_host = url.host or "127.0.0.1"
    pg_port = int(url.port or 5432)
    pg_admin_user = url.username or "postgres"
    pg_admin_pwd = url.password or ""

    try:
        admin_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_admin_user, password=pg_admin_pwd, database="postgres", timeout=3.0)
    except Exception as exc:
        pytest.skip(f"PostgreSQL 不可达 ({pg_host}:{pg_port}): {exc}")

    suffix = uuid4().hex[:10]
    temp_db = f"loom_stage2c_{suffix}"
    runtime_role = f"loom_stage2c_rt_{suffix}"
    runtime_pwd = f"Rt_{suffix}_Pass!"
    try:
        await admin_conn.execute(f"CREATE DATABASE {temp_db} TEMPLATE template0 ENCODING 'UTF8'")
        ext_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_admin_user, password=pg_admin_pwd, database=temp_db)
        try:
            await ext_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            await ext_conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        finally:
            await ext_conn.close()

        alembic_env = {
            **os.environ,
            "POSTGRESQL_HOSTNAME": pg_host,
            "POSTGRESQL_PORT": str(pg_port),
            "POSTGRESQL_USERNAME": pg_admin_user,
            "POSTGRES_USER": pg_admin_user,
            "POSTGRESQL_PASSWORD": pg_admin_pwd,
            "POSTGRES_PASSWORD": pg_admin_pwd,
            "POSTGRESQL_DATABASE": temp_db,
            "POSTGRES_DB": temp_db,
        }

        await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "downgrade", "base")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")

        # Create non-superuser runtime role & verify FORCE RLS isolation on loom_run_tool_action
        await admin_conn.execute(f"CREATE ROLE {runtime_role} LOGIN PASSWORD '{runtime_pwd}' NOSUPERUSER NOBYPASSRLS")
        grant_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_admin_user, password=pg_admin_pwd, database=temp_db)
        try:
            await grant_conn.execute(f"GRANT USAGE ON SCHEMA public TO {runtime_role}")
            await grant_conn.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON loom_run_tool_action TO {runtime_role}")
            rls_row = await grant_conn.fetchrow(
                "SELECT c.relrowsecurity, c.relforcerowsecurity "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'public' AND c.relname = 'loom_run_tool_action'"
            )
            assert rls_row is not None and rls_row["relrowsecurity"] is True and rls_row["relforcerowsecurity"] is True
        finally:
            await grant_conn.close()

        rt_url = url.set(username=runtime_role, password=runtime_pwd, database=temp_db).render_as_string(hide_password=False)
        rt_engine = create_async_engine(rt_url)
        rt_sessions = async_sessionmaker(rt_engine, expire_on_commit=False)
        try:
            with tenant_scope(1):
                async with rt_sessions.begin() as db:
                    await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id="r-t1",
                        committed_step_id="cp-1",
                        items=[PlannedToolActionInput(0, "c-1", "t1_op", "v1", "a" * 64, "write", "manual")],
                    )
            with tenant_scope(2):
                async with rt_sessions.begin() as db:
                    await prepare_planned_tool_actions(
                        db,
                        tenant_id=2,
                        run_id="r-t2",
                        committed_step_id="cp-1",
                        items=[PlannedToolActionInput(0, "c-2", "t2_op", "v1", "b" * 64, "write", "manual")],
                    )
                    # Tenant 2 MUST see ONLY tenant 2 rows
                    rows_t2 = list((await db.scalars(select(RunToolAction))).all())
                    assert len(rows_t2) == 1 and rows_t2[0].tenant_id == 2 and rows_t2[0].run_id == "r-t2"
                    raw_t1_count = (await db.execute(text("SELECT COUNT(*) FROM loom_run_tool_action WHERE tenant_id = 1"))).scalar_one()
                    assert raw_t1_count == 0
        finally:
            await rt_engine.dispose()
    finally:
        await admin_conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            temp_db,
        )
        await admin_conn.execute(f"DROP DATABASE IF EXISTS {temp_db}")
        await admin_conn.execute(f"DROP ROLE IF EXISTS {runtime_role}")
        await admin_conn.close()
