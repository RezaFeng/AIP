# -*- coding: utf-8 -*-

"""Run 队列复合索引、EXPLAIN 计划、批量领取与 SchedulingPolicy 回归测试。"""

import asyncio
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from sqlalchemy import event, inspect
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import ApprovalState, RunState
from app.db.session import check_mapped_schema
from app.models.admin import Admin
from app.models.agent_run import AgentRun
from app.models.base import Base, shanghai_now
from app.models.run_approval import RunApproval
from app.services.run_dispatcher import DatabaseRunQueue


class _OwnerBlockPolicy:
    """屏蔽指定用户的测试调度策略。"""

    def __init__(self, blocked_owner_id: int) -> None:
        self._owner_id = blocked_owner_id

    def blocked_predicate(self):
        return AgentRun.owner_id == self._owner_id


def test_run_queue_queries_use_state_created_id_index(tmp_path: Path) -> None:
    """QUEUED 与 WAITING_FOR_APPROVAL 查询计划均应直接走 (state, create_time, id) 复合索引。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'plan.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        captured: list[tuple[str, dict]] = []

        def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
            if "FROM yp_agent_run" in statement and "EXPLAIN" not in statement:
                captured.append((statement, parameters))

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
            try:
                queue = DatabaseRunQueue(sessions)
                await queue.claim_batch(5, include_approved=True)
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)

            assert len(captured) == 2
            async with engine.connect() as connection:
                for sql, params in captured:
                    plan_rows = (await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                    details = " | ".join(str(row[-1]) for row in plan_rows)
                    assert "ix_yp_agent_run_state_created_id" in details, details
                    assert "USE TEMP B-TREE FOR ORDER BY" not in details, details
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_database_run_queue_batch_order_affinity_and_policy(tmp_path: Path) -> None:
    """DatabaseRunQueue 批量按 (create_time, id) 领取并遵守排重、租期、前置、Worker 亲和与调度策略。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'queue.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            base_time = shanghai_now(naive=True)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="u1", password="x"),
                        Admin(id=2, username="u2", password="x"),
                    ],
                )
                db.add_all(
                    [
                        AgentRun(
                            id="run-1-approved",
                            owner_id=1,
                            thread_id="t1",
                            state=RunState.WAITING_FOR_APPROVAL,
                            checkpoint_id="cp-1",
                            create_time=base_time + timedelta(seconds=1),
                        ),
                        RunApproval(
                            id=str(uuid4()),
                            run_id="run-1-approved",
                            owner_id=1,
                            actions=[],
                            checkpoint_id="cp-1",
                            state=ApprovalState.APPROVED,
                        ),
                        AgentRun(
                            id="run-2-queued",
                            owner_id=1,
                            thread_id="t2",
                            state=RunState.QUEUED,
                            create_time=base_time + timedelta(seconds=2),
                        ),
                        AgentRun(
                            id="run-3-blocked-owner",
                            owner_id=2,
                            thread_id="t3",
                            state=RunState.QUEUED,
                            create_time=base_time + timedelta(seconds=3),
                        ),
                        AgentRun(
                            id="run-4-other-worker",
                            owner_id=1,
                            thread_id="t4",
                            state=RunState.QUEUED,
                            mcp_worker_id="worker-b",
                            create_time=base_time + timedelta(seconds=4),
                        ),
                        AgentRun(
                            id="run-5-expired",
                            owner_id=1,
                            thread_id="t5",
                            state=RunState.QUEUED,
                            queue_expires_at=base_time - timedelta(seconds=10),
                            create_time=base_time + timedelta(seconds=5),
                        ),
                        AgentRun(
                            id="run-6-same-worker",
                            owner_id=1,
                            thread_id="t6",
                            state=RunState.QUEUED,
                            mcp_worker_id="worker-a",
                            create_time=base_time + timedelta(seconds=6),
                        ),
                        AgentRun(
                            id="run-7-waiting-pred",
                            owner_id=1,
                            thread_id="t7",
                            state=RunState.QUEUED,
                            workspace_predecessor_id="run-2-queued",
                            create_time=base_time + timedelta(seconds=7),
                        ),
                    ],
                )

            queue = DatabaseRunQueue(sessions, policies=[_OwnerBlockPolicy(2)])
            batch = await queue.claim_batch(10, include_approved=True, mcp_worker_id="worker-a")
            assert batch == [
                ("run-1-approved", RunState.WAITING_FOR_APPROVAL),
                ("run-2-queued", RunState.QUEUED),
                ("run-6-same-worker", RunState.QUEUED),
            ]
            limited = await queue.claim_batch(
                2,
                include_approved=False,
                mcp_worker_id="worker-a",
                exclude_ids={"run-2-queued"},
            )
            assert limited == [("run-6-same-worker", RunState.QUEUED)]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_alembic_migration_086_adds_and_drops_queue_index(tmp_path: Path) -> None:
    """迁移 086 能干净往返创建与删除 ix_yp_agent_run_state_created_id 并通过模型一致性检查。"""
    database = tmp_path / "migration-086.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)})
    root = Path(__file__).resolve().parents[1]

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def index_names() -> set[str]:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                return await connection.run_sync(
                    lambda sync_conn: {item["name"] for item in inspect(sync_conn).get_indexes("yp_agent_run")},
                )
        finally:
            await engine.dispose()

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    migrate("upgrade", "head")
    assert "ix_yp_agent_run_state_created_id" in asyncio.run(index_names())
    migrate("check")
    asyncio.run(verify_schema())
    migrate("downgrade", "-1")
    assert "ix_yp_agent_run_state_created_id" not in asyncio.run(index_names())
    migrate("upgrade", "head")
    assert "ix_yp_agent_run_state_created_id" in asyncio.run(index_names())
