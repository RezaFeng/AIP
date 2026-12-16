# -*- coding: utf-8 -*-
"""验证 Worker 队列优先级分层、多租户层次公平轮转（含 RUNNING 在途负载防跨批饥饿）、索引计划与 Executor QoS 注入。"""

from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.concurrency import QoSLane
from app.core.enums.common import UserRole
from app.core.enums.model import ProviderKind
from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.base import CustomBaseModel, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant
from app.services.providers.gateway import GatewayModel
from app.services.runs.lifecycle import claim_run, create_run
from app.services.worker.executor import resolve_stored_model
from app.services.worker.queue import DatabaseRunQueue


@pytest.mark.anyio
async def test_priority_layers_handoff_gt_p0_gt_p1_gt_p2(tmp_path: Path) -> None:
    """验证调度优先级严格遵循 handoff > P0 > P1 > P2，即使低优先级任务排队时间更早。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'prio-layers.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        base = shanghai_now(naive=True)
        async with sessions.begin() as db:
            parent = await create_run(db, 1, input_text="parent")
            parent.state = RunState.INTERRUPTED
            src = await create_run(db, 1, input_text="handoff-src")
            src.state = RunState.COMPLETED

            r_p2_auto = await create_run(db, 1, input_text="auto", automation_id="auto-1")
            r_p2_ambient = await create_run(db, 2, input_text="ambient", trigger_source=RunTriggerSource.AMBIENT.value)
            r_p2_bg = await create_run(
                db,
                3,
                parent_run_id=parent.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                trigger_source=RunTriggerSource.DELEGATION.value,
                input_text="bg-sub",
            )
            r_p1_sync = await create_run(
                db,
                4,
                parent_run_id=parent.id,
                execution_mode=RunExecutionMode.SYNC.value,
                trigger_source=RunTriggerSource.DELEGATION.value,
                input_text="sync-sub",
            )
            r_p1_wakeup = await create_run(
                db,
                7,
                trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                input_text="reactive-wakeup",
            )
            r_p0_user = await create_run(db, 5, input_text="interactive")
            r_handoff = await create_run(
                db,
                6,
                input_text="handoff",
                handoff_from_run_id=src.id,
                trigger_source=RunTriggerSource.HANDOFF.value,
            )

            # 刻意让 P2 最早、handoff 最晚，验证优先级层压倒单纯 FIFO（且 REACTIVE_WAKEUP 归入 P1 不抢占 P0）
            for offset, run in enumerate((r_p2_auto, r_p2_ambient, r_p2_bg, r_p1_sync, r_p1_wakeup, r_p0_user, r_handoff), start=1):
                run.create_time = base + timedelta(seconds=offset)

        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4)
        claimed = await queue.claim_batch(7, include_approved=False)
        claimed_ids = [item.run.id for item in claimed]
        assert claimed_ids[0] == r_handoff.id
        assert claimed_ids[1] == r_p0_user.id
        assert set(claimed_ids[2:4]) == {r_p1_sync.id, r_p1_wakeup.id}
        assert set(claimed_ids[4:]) == {r_p2_auto.id, r_p2_ambient.id, r_p2_bg.id}
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_hierarchical_round_robin_tenant_owner_parent_and_cap(tmp_path: Path) -> None:
    """验证同层内 tenant_id -> owner_id -> parent_run_id 层次公平轮转及 cap_per_parent 约束。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'hierarchy-rr.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        base = shanghai_now(naive=True)
        # 租户 1 有 4 个不同用户各 1 条较早 P0；租户 2 仅有 1 个用户 2 条较晚 P0
        t1_runs = []
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(4):
                    r = await create_run(db, owner_id=100 + idx, input_text=f"t1-u{idx}")
                    r.create_time = base + timedelta(seconds=idx + 1)
                    t1_runs.append(r)

        t2_runs = []
        with tenant_scope(2):
            async with sessions.begin() as db:
                for idx in range(2):
                    r = await create_run(db, owner_id=200, input_text=f"t2-u0-{idx}")
                    r.create_time = base + timedelta(seconds=10 + idx)
                    t2_runs.append(r)

        queue = DatabaseRunQueue(sessions, max_parallel_subagents=2)
        # 租户 1 不得因用户数多而碾压租户 2：前 4 条应为 T1, T2, T1, T2 交替公平
        batch = await queue.claim_batch(4, include_approved=False)
        assert [(item.run.tenant_id, item.run.id) for item in batch] == [
            (1, t1_runs[0].id),
            (2, t2_runs[0].id),
            (1, t1_runs[1].id),
            (2, t2_runs[1].id),
        ]

        # 验证 P1 子代理在同租户同用户下按 parent_run_id 轮转，且严格遵守 cap_per_parent=2
        with tenant_scope(3):
            async with sessions.begin() as db:
                p_a = await create_run(db, owner_id=300, input_text="pa")
                p_a.state = RunState.INTERRUPTED
                p_b = await create_run(db, owner_id=300, input_text="pb")
                p_b.state = RunState.INTERRUPTED

                pa_children = []
                for idx in range(3):
                    c = await create_run(
                        db,
                        owner_id=300,
                        parent_run_id=p_a.id,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"pa-c{idx}",
                    )
                    c.create_time = base + timedelta(seconds=20 + idx)
                    pa_children.append(c)

                pb_children = []
                for idx in range(2):
                    c = await create_run(
                        db,
                        owner_id=300,
                        parent_run_id=p_b.id,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"pb-c{idx}",
                    )
                    c.create_time = base + timedelta(seconds=30 + idx)
                    pb_children.append(c)

        # 先清空租户 1 剩余两条 P0
        await queue.claim_batch(2, include_approved=False)
        # 认领最多 5 条子代理：p_a 上限 2 条、p_b 上限 2 条，总共仅认领 4 条且按 p_a/p_b 交替
        sub_batch = await queue.claim_batch(5, include_approved=False)
        assert [item.run.id for item in sub_batch] == [
            pa_children[0].id,
            pb_children[0].id,
            pa_children[1].id,
            pb_children[1].id,
        ]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_running_inflight_load_prevents_cross_batch_starvation(tmp_path: Path) -> None:
    """验证结合当前 RUNNING 在途负载防跨批饥饿：单次认领 1 条时优先给在途负载更低的租户与用户。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'inflight-fair.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        base = shanghai_now(naive=True)
        # 租户 1 已有 2 条 RUNNING 在途运行，租户 2 有 0 条 RUNNING
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(2):
                    active = await create_run(db, owner_id=10, input_text=f"t1-running-{idx}")
                    await claim_run(db, active.id, lease_seconds=60)

                t1_q = await create_run(db, owner_id=11, input_text="t1-queued-older")
                t1_q.create_time = base + timedelta(seconds=1)

        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_q = await create_run(db, owner_id=20, input_text="t2-queued-newer")
                t2_q.create_time = base + timedelta(seconds=10)

                # 同租户 2 下再放一个较晚但已有 0 在途的用户，验证跨批逐条认领顺序
                t2_q2 = await create_run(db, owner_id=21, input_text="t2-u21-newer")
                t2_q2.create_time = base + timedelta(seconds=11)

        queue = DatabaseRunQueue(sessions)
        b1 = await queue.claim_batch(1, include_approved=False)
        assert [item.run.id for item in b1] == [t2_q.id]

        # 现在租户 1 有 2 条 RUNNING，租户 2 有 1 条 RUNNING -> 仍优先服务负载更低的租户 2
        b2 = await queue.claim_batch(1, include_approved=False)
        assert [item.run.id for item in b2] == [t2_q2.id]

        # 现在租户 1 和租户 2 均为 2 条 RUNNING -> 轮到租户 1
        b3 = await queue.claim_batch(1, include_approved=False)
        assert [item.run.id for item in b3] == [t1_q.id]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_backlog_flood_surfaces_other_tenant_and_p0_without_index_regression(tmp_path: Path) -> None:
    """验证单租户后台洪峰超过 scan_limit 时仍能公平调度其他租户/P0 交互任务，且每条 SQL 走 state_created_id 索引。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'flood-index.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        base = shanghai_now(naive=True)
        # 租户 1 灌入 25 条 P2 自动化洪峰（超过 limit=2 对应的 scan_limit=10）
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(25):
                    r = await create_run(db, owner_id=1, input_text=f"flood-{idx}", automation_id="auto-flood")
                    r.create_time = base + timedelta(seconds=idx + 1)
        # 租户 2 在队尾提交 1 条 P0 交互任务
        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_p0 = await create_run(db, owner_id=2, input_text="t2-interactive")
                t2_p0.create_time = base + timedelta(seconds=100)

        captured: list[tuple[str, dict]] = []

        def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
            upper = statement.lstrip().upper()
            if (
                upper.startswith("SELECT")
                and "FROM yp_agent_run" in statement
                and "ORDER BY" in upper
                and "EXPLAIN" not in upper
            ):
                captured.append((statement, parameters))

        event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
        try:
            queue = DatabaseRunQueue(sessions)
            claimed = await queue.claim_batch(2, include_approved=False)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)

        # 租户 2 的 P0 交互任务必须首条被认领
        assert claimed[0].run.id == t2_p0.id
        assert len(captured) >= 2
        async with engine.connect() as connection:
            for sql, params in captured:
                plan_rows = (await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                details = " | ".join(str(row[-1]) for row in plan_rows)
                assert "ix_yp_agent_run_state_created_id" in details, details
                assert "USE TEMP B-TREE FOR ORDER BY" not in details, details
    finally:
        await engine.dispose()


def test_pg_state_query_compiles_with_skip_locked_and_required_columns() -> None:
    """验证 PostgreSQL 方言下 _build_state_query 选出新调度列、按 (create_time, id) 排序并带 FOR UPDATE SKIP LOCKED。"""
    queue = DatabaseRunQueue(MagicMock())
    fake_pg_db = MagicMock()
    fake_pg_db.get_bind.return_value = MagicMock(dialect=postgresql.dialect())

    stmt = queue._build_state_query(
        fake_pg_db,
        AgentRun.state == RunState.QUEUED,
        limit=20,
        exclude_ids=(),
        blocked_predicates=(),
        for_update=True,
    )
    compiled = str(stmt.compile(dialect=postgresql.dialect()))
    for required_col in ("tenant_id", "execution_mode", "trigger_source", "automation_id"):
        assert required_col in compiled, compiled
    assert "ORDER BY yp_agent_run.create_time, yp_agent_run.id" in compiled, compiled
    assert "FOR UPDATE SKIP LOCKED" in compiled, compiled
    assert "OVER (" not in compiled.upper(), compiled


@pytest.mark.anyio
async def test_executor_resolve_stored_model_injects_qos_lane_and_tenant_id(tmp_path: Path) -> None:
    """验证 worker/executor.py 构造 RequestContext 时准确注入 qos_lane=qos_lane_for_run(run) 与 tenant_id。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'exec-qos.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        async with sessions.begin() as db:
            tenant, root_org = await ensure_default_tenant(db)
            db.add(Admin(id=1, username="alice", password="x", role=UserRole.USER, status=1, is_deleted=0))
            await db.flush()
            await enroll_tenant_member(db, tenant_id=tenant.id, user_id=1, primary_org_unit_id=root_org.id)
            provider = ProviderConnection(
                id=11,
                tenant_id=tenant.id,
                name="prov-1",
                name_key="prov-1",
                kind=ProviderKind.OPENAI_CHAT,
                base_url="http://127.0.0.1:9999/v1",
                auth_type="none",
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            model = ModelCatalog(
                id=21,
                tenant_id=tenant.id,
                provider_id=11,
                external_id="gpt-test",
                display_name="GPT Test",
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            db.add_all([provider, model])
            await db.flush()

            p0_run = await create_run(db, 1, model_id=21, input_text="hi")
            p1_run = await create_run(
                db,
                1,
                model_id=21,
                parent_run_id=p0_run.id,
                trigger_source=RunTriggerSource.DELEGATION.value,
                execution_mode=RunExecutionMode.SYNC.value,
                input_text="sync child",
            )
            p2_run = await create_run(
                db,
                1,
                model_id=21,
                trigger_source=RunTriggerSource.AMBIENT.value,
                input_text="ambient watch",
            )

        async with sessions() as db:
            for run_row, expected_lane in (
                (p0_run, QoSLane.P0_INTERACTIVE),
                (p1_run, QoSLane.P1_SYNC_SUBAGENT),
                (p2_run, QoSLane.P2_BACKGROUND),
            ):
                resolved = await resolve_stored_model(db, run_row)
                assert isinstance(resolved, GatewayModel)
                assert resolved.qos_lane == expected_lane
                assert resolved.tenant_id == tenant.id
                assert resolved._request_context is not None
                assert resolved._request_context.qos_lane == expected_lane
                assert resolved._request_context.tenant_id == tenant.id
    finally:
        await engine.dispose()


def test_maintenance_archive_s3_client_reused_by_endpoint_region_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 worker/maintenance.py 按 (endpoint, region, key) 缓存复用 boto3 S3 客户端，避免每次归档重建连接池。"""
    from app.core.settings import ArtifactStorageSettings
    from app.services.worker import maintenance as worker_maintenance

    created: list[dict] = []

    def _fake_boto3_client(service: str, **kwargs):
        assert service == "s3"
        token = {"seq": len(created) + 1, "kwargs": kwargs}
        created.append(token)
        return token

    worker_maintenance._S3_ARCHIVE_CLIENTS.clear()
    monkeypatch.setattr(worker_maintenance.boto3, "client", _fake_boto3_client)
    try:
        s1 = ArtifactStorageSettings(
            s3_endpoint_url="http://127.0.0.1:9000",
            s3_region="us-east-1",
            s3_access_key_id="ak-1",
            s3_secret_access_key="sk-1",
        )
        s2 = ArtifactStorageSettings(
            s3_endpoint_url="http://127.0.0.1:9000",
            s3_region="us-east-1",
            s3_access_key_id="ak-2",
            s3_secret_access_key="sk-2",
        )
        c1_a = worker_maintenance._get_archive_s3_client(s1)
        c1_b = worker_maintenance._get_archive_s3_client(s1)
        c2 = worker_maintenance._get_archive_s3_client(s2)
        assert c1_a is c1_b
        assert c1_a is not c2
        assert len(created) == 2
    finally:
        worker_maintenance._S3_ARCHIVE_CLIENTS.clear()
