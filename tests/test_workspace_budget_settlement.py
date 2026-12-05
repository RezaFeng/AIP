# -*- coding: utf-8 -*-

"""工作区预算估算预留、按上游实际用量结算退还及异常保守保留回归测试。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from langchain_core.messages import AIMessage
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_config
from app.core.enums.run import RunState
from app.db.session import check_mapped_schema
from app.models.model_catalog import ModelCatalog
from app.models.workspace_thread import WorkspaceTurnBudget
from app.services.run_executor import execute_text_run
from app.services.workspace_budget import (
    WorkspaceBudgetExceeded,
    initialize_workspace_budget,
    reserve_workspace_model,
    settle_workspace_model,
)
from tests.test_ag_ui import environment
from tests.test_knowledge import KnowledgeModel


def test_migration_089_adds_budget_settlement_and_routing_calls(tmp_path: Path) -> None:
    """Alembic 089 迁移正确创建预算预留流水表与路由次数列并可安全回滚。"""
    db_path = tmp_path / "alembic_089.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)})
    root = Path(__file__).resolve().parents[1]

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "089")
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
        cols = {row[1] for row in conn.execute("PRAGMA table_info('yp_workspace_turn_budget')")}
    assert "yp_workspace_budget_reservation" in tables
    assert {"max_routing_calls", "routing_calls"} <= cols

    migrate("downgrade", "088")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        cols = {row[1] for row in conn.execute("PRAGMA table_info('yp_workspace_turn_budget')")}
    assert "yp_workspace_budget_reservation" not in tables
    assert "routing_calls" not in cols


def test_tight_token_and_cost_budget_succeeds_across_calls_with_settlement(tmp_path, monkeypatch) -> None:
    """128K 窗口模型在紧凑预算下按估算预留并按实际用量退还差额，支持多次连续调用。"""
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_RESERVED_TOKENS", 12000)
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_RESERVED_COST", Decimal("0.02"))
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_BUDGET_CURRENCY", "USD")

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                model = await db.get(ModelCatalog, 1)
                model.context_window = 128000
                model.input_price = Decimal("1")
                model.output_price = Decimal("2")
                model.price_currency = "USD"
            url, identity = await _create_thread_and_run_pair(sessions, client, headers)

            r1, r2 = (turn["run_id"] for turn in (await client.get(url, headers=headers)).json()["data"]["turns"])
            msg1 = AIMessage(
                content="成员一完成",
                usage_metadata={"input_tokens": 200, "output_tokens": 50, "total_tokens": 250},
            )
            msg2 = AIMessage(
                content="成员二完成",
                usage_metadata={"input_tokens": 300, "output_tokens": 100, "total_tokens": 400},
            )
            res1 = await execute_text_run(sessions, r1, KnowledgeModel(responses=[msg1]), tmp_path / "ckpt.db")
            assert res1.state == RunState.COMPLETED, res1.failure_code
            res2 = await execute_text_run(sessions, r2, KnowledgeModel(responses=[msg2]), tmp_path / "ckpt.db")
            assert res2.state == RunState.COMPLETED, res2.failure_code

            async with sessions() as db:
                budget = await db.get(WorkspaceTurnBudget, (identity, 1))
                assert budget.calls == 2
                assert budget.reserved_tokens == 650
                assert budget.reserved_cost == Decimal("0.000800000000")

    asyncio.run(exercise())


async def _create_thread_and_run_pair(sessions, client, headers):
    from app.models.agent_config import AgentConfig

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
            message="请简明汇报进度",
        ),
    )
    assert resp.status_code == 201, resp.text
    return url, tid


def test_settlement_is_idempotent_and_missing_usage_or_crash_stays_fail_closed(tmp_path, monkeypatch) -> None:
    """重复结算不重复退还；缺失上游用量与未结算崩溃均保持保守预留不放水。"""
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_RESERVED_TOKENS", 10000)
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_RESERVED_COST", Decimal("0.05"))
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_BUDGET_CURRENCY", "USD")

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            tid = str(uuid4())
            assert (await client.post("/api/v1/workspace/threads", headers=headers, json={"id": tid})).status_code == 201
            identity = (tid, 1)
            model = ModelCatalog(id=99, context_window=32000, input_price=Decimal("1"), output_price=Decimal("2"), price_currency="USD")
            async with sessions.begin() as db:
                assert await initialize_workspace_budget(db, *identity, before_claim=True, settings=get_config().to_workspace_settings())
                res_id = await reserve_workspace_model(
                    db,
                    identity,
                    model,
                    estimated_input_tokens=1000,
                    max_output_tokens=2000,
                    reservation_id="res-1",
                )
                assert res_id == "res-1"
            async with sessions.begin() as db:
                await settle_workspace_model(db, "res-1", model, total_tokens=400, input_tokens=300, output_tokens=100)
                await settle_workspace_model(db, "res-1", model, total_tokens=100, input_tokens=50, output_tokens=50)
            async with sessions() as db:
                budget = await db.get(WorkspaceTurnBudget, identity)
                assert budget.reserved_tokens == 400
                assert budget.reserved_cost == Decimal("0.000500000000")

            async with sessions.begin() as db:
                await reserve_workspace_model(
                    db,
                    identity,
                    model,
                    estimated_input_tokens=2000,
                    max_output_tokens=3000,
                    reservation_id="res-no-usage",
                )
            async with sessions.begin() as db:
                await settle_workspace_model(db, "res-no-usage", model, total_tokens=None, input_tokens=None, output_tokens=None)
            async with sessions() as db:
                budget = await db.get(WorkspaceTurnBudget, identity)
                assert budget.reserved_tokens == 5400

            async with sessions.begin() as db:
                await reserve_workspace_model(
                    db,
                    identity,
                    model,
                    estimated_input_tokens=2000,
                    max_output_tokens=2000,
                    reservation_id="res-crashed",
                )
            with pytest.raises(WorkspaceBudgetExceeded):
                async with sessions.begin() as db:
                    await reserve_workspace_model(
                        db,
                        identity,
                        model,
                        estimated_input_tokens=2000,
                        max_output_tokens=2000,
                        reservation_id="res-overflow",
                    )

    asyncio.run(exercise())
