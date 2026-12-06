# -*- coding: utf-8 -*-

"""验证工作区整轮预算表移除迁移及无预算表下的多成员协作汇总链路。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.enums.run import RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.db.session import check_mapped_schema
from app.models.agent import AgentConfig
from app.models.workspace import WorkspaceDispatch
import app.services.workspace.coordination as workspace_coordination
from app.services.runtime.executor import execute_text_run
from tests.test_ag_ui import environment
from tests.test_knowledge import KnowledgeModel


def test_migration_095_drops_workspace_budget_tables_and_roundtrips(tmp_path: Path) -> None:
    """Alembic 095 迁移移除工作区预算与预留流水表，并支持回滚往返。"""
    db_path = tmp_path / "alembic_095.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)})
    root = Path(__file__).resolve().parents[1]

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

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
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "yp_workspace_turn_budget" not in tables
    assert "yp_workspace_budget_reservation" not in tables

    migrate("downgrade", "094")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        indexes = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert "yp_workspace_turn_budget" in tables
    assert "yp_workspace_budget_reservation" in tables
    assert {"ix_yp_workspace_budget_reservation_run_id", "ix_yp_ws_budget_res_turn_state"} <= indexes

    migrate("upgrade", "head")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "yp_workspace_turn_budget" not in tables
    assert "yp_workspace_budget_reservation" not in tables


def test_workspace_collaborate_and_summary_run_without_workspace_budget_tables(tmp_path, monkeypatch) -> None:
    """移除工作区预算体系后，多成员协作派发、执行与汇总正常完成。"""
    summary_model = KnowledgeModel(
        responses=[AIMessage(content='{"synthesis":"成员已分别交付分析结果 [1][2]。","citations":["S1-1","S2-1"]}')],
    )
    monkeypatch.setattr(workspace_coordination, "build_chat_model", lambda *args, **kwargs: summary_model)

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="协作成员二", default_model_id=1))
            tid = str(uuid4())
            assert (await client.post("/api/v1/workspace/threads", headers=headers, json={"id": tid})).status_code == 201
            url = f"/api/v1/workspace/threads/{tid}"
            resp = await client.post(
                url + "/dispatch",
                headers=headers,
                json=dict(
                    mode="collaborate",
                    expected_version=1,
                    request_id=str(uuid4()),
                    member_ids=[1, 2],
                    consult_all=True,
                    message="请汇报进度",
                ),
            )
            assert resp.status_code == 201, resp.text

            snapshot = (await client.get(url, headers=headers)).json()["data"]
            r1, r2 = (turn["run_id"] for turn in snapshot["turns"])
            res1 = await execute_text_run(sessions, r1, KnowledgeModel(responses=[AIMessage(content="成员一完成。")]), tmp_path / "ckpt.db")
            res2 = await execute_text_run(sessions, r2, KnowledgeModel(responses=[AIMessage(content="成员二完成。")]), tmp_path / "ckpt.db")
            assert res1.state == RunState.COMPLETED, res1.failure_code
            assert res2.state == RunState.COMPLETED, res2.failure_code

            assert await workspace_coordination.coordinate_workspace_turn(sessions)
            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (tid, 1))
                assert dispatch is not None
                assert dispatch.coordination == WorkspaceCoordination.COMPLETED
                assert dispatch.summary is not None
                assert dispatch.summary["answer"]

    asyncio.run(exercise())
