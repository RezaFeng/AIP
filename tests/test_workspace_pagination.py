# -*- coding: utf-8 -*-

"""工作区复合索引与基于键集的游标分页回归测试。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import check_mapped_schema
from app.models.agent_session import AgentSession
from app.models.base import shanghai_now
from app.models.workspace_thread import WorkspaceThread
from tests.test_ag_ui import environment


def test_workspace_composite_indexes_declared_on_models() -> None:
    """AgentSession 与 WorkspaceThread 元数据包含工作区列表和轮次关联复合索引。"""
    session_indexes = {idx.name: [col.name for col in idx.columns] for idx in AgentSession.__table__.indexes}
    thread_indexes = {idx.name: [col.name for col in idx.columns] for idx in WorkspaceThread.__table__.indexes}
    assert session_indexes.get("ix_yp_agent_session_workspace_thread_turn") == ["workspace_thread_id", "workspace_turn"]
    assert thread_indexes.get("ix_yp_workspace_thread_owner_list") == [
        "owner_id",
        "is_deleted",
        "archived",
        "updated_at",
        "id",
    ]


def test_migration_088_creates_and_drops_composite_indexes(tmp_path: Path) -> None:
    """Alembic 088 迁移能正确建立并回滚工作区复合索引并通过模型一致性检查。"""
    db_path = tmp_path / "alembic_088.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)})
    root = Path(__file__).resolve().parents[1]

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "088")
    with sqlite3.connect(db_path) as conn:
        session_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_agent_session')")}
        thread_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_workspace_thread')")}
    assert "ix_yp_agent_session_workspace_thread_turn" in session_idx
    assert "ix_yp_workspace_thread_owner_list" in thread_idx

    migrate("downgrade", "087")
    with sqlite3.connect(db_path) as conn:
        session_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_agent_session')")}
        thread_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_workspace_thread')")}
    assert "ix_yp_agent_session_workspace_thread_turn" not in session_idx
    assert "ix_yp_workspace_thread_owner_list" not in thread_idx

    migrate("upgrade", "head")
    migrate("check")

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_schema())


def test_list_threads_keyset_pagination_stability_and_validation(tmp_path: Path) -> None:
    """游标分页在翻页期间更新顶部会话时不丢行、不重复，并正确按 id 破平。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            base = shanghai_now(naive=True) - timedelta(hours=2)
            created_ids: list[str] = []
            async with sessions.begin() as db:
                for idx in range(35):
                    tid = f"00000000-0000-0000-0000-{idx:012d}"
                    created_ids.append(tid)
                    ts = base if idx < 5 else base + timedelta(minutes=idx)
                    db.add(
                        WorkspaceThread(
                            id=tid,
                            owner_id=1,
                            title=f"对话 {idx}",
                            title_pending=False,
                            archived=False,
                            is_deleted=0,
                            updated_at=ts,
                        ),
                    )
            first_page = (await client.get("/api/v1/workspace/threads", headers=headers)).json()["data"]
            assert len(first_page["items"]) == 30
            assert first_page["next_cursor"] is not None
            first_ids = [item["id"] for item in first_page["items"]]

            top_id = first_ids[0]
            async with sessions.begin() as db:
                top_thread = await db.get(WorkspaceThread, top_id)
                top_thread.updated_at = shanghai_now(naive=True) + timedelta(minutes=10)

            second_page = (
                await client.get(
                    "/api/v1/workspace/threads",
                    headers=headers,
                    params={"cursor": first_page["next_cursor"]},
                )
            ).json()["data"]
            assert second_page["next_cursor"] is None
            second_ids = [item["id"] for item in second_page["items"]]
            expected_tie_order = [f"00000000-0000-0000-0000-{idx:012d}" for idx in range(4, -1, -1)]
            assert second_ids == expected_tie_order
            assert len(set(first_ids) & set(second_ids)) == 0
            assert set(first_ids) | set(second_ids) == set(created_ids)

            bad = await client.get(
                "/api/v1/workspace/threads",
                headers=headers,
                params={"cursor": "not-a-valid-cursor"},
            )
            assert bad.status_code == 400

            async with sessions() as db:
                def _check_idx(sync_conn):
                    insp = inspect(sync_conn)
                    return {idx["name"] for idx in insp.get_indexes("yp_workspace_thread")}

                conn = await db.connection()
                db_indexes = await conn.run_sync(_check_idx)
                assert "ix_yp_workspace_thread_owner_list" in db_indexes

            small = (
                await client.get(
                    "/api/v1/workspace/threads",
                    headers=headers,
                    params={"limit": 5},
                )
            ).json()["data"]
            assert len(small["items"]) == 5
            assert small["items"][0]["id"] == top_id

    asyncio.run(exercise())
