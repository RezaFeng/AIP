import ast
import asyncio
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import InterruptKind
from app.models.agent import AgentConfig
from app.models.base import CustomBaseModel
from app.models.session import AgentSession
from app.services.runs.lifecycle import claim_run, complete_run, create_run, fail_run


def test_delegation_interrupt_kind_exists() -> None:
    assert InterruptKind.DELEGATION == "delegation"


def test_models_do_not_call_get_config() -> None:
    root = Path(__file__).resolve().parents[1]
    for rel in ("app/models/run.py", "app/models/agent.py"):
        tree = ast.parse((root / rel).read_text(encoding="utf-8"), filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "app.core.config":
                raise AssertionError(f"{rel} imports app.core.config")
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "get_config":
                raise AssertionError(f"{rel} calls get_config")


def test_committed_checkpoint_advances_only_on_completed_matching_thread(tmp_path: Path) -> None:
    database = tmp_path / "committed-checkpoint.db"

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(
                    AgentConfig(
                        id=1,
                        owner_id=1,
                        name="demo",
                        default_model_id=1,
                    )
                )
                db.add(
                    AgentSession(
                        id="sess-1",
                        owner_id=1,
                        agent_id=1,
                        thread_id="thread-1",
                        title="demo",
                    )
                )

            async with sessions.begin() as db:
                run1 = await create_run(
                    db,
                    1,
                    input_text="hello",
                    agent_id=1,
                    session_id="sess-1",
                    thread_id="thread-1",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed1 = await claim_run(db, run1.id)
                await complete_run(db, run1.id, claimed1.lease_token, checkpoint_id="ckpt-1", final_text="ok")

            async with sessions() as db:
                session = await db.get(AgentSession, "sess-1")
                assert session is not None
                assert session.committed_checkpoint_id == "ckpt-1"

            async with sessions.begin() as db:
                run2 = await create_run(
                    db,
                    1,
                    input_text="fail me",
                    agent_id=1,
                    session_id="sess-1",
                    thread_id="thread-1",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed2 = await claim_run(db, run2.id)
                await fail_run(db, run2.id, claimed2.lease_token, "runtime_error", checkpoint_id="ckpt-dirty")

            async with sessions() as db:
                session = await db.get(AgentSession, "sess-1")
                assert session is not None
                assert session.committed_checkpoint_id == "ckpt-1"

            async with sessions.begin() as db:
                run3 = await create_run(
                    db,
                    1,
                    input_text="artifact reject",
                    agent_id=1,
                    session_id="sess-1",
                    thread_id="thread-1",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed3 = await claim_run(db, run3.id)
                with pytest.raises(ValueError):
                    await fail_run(db, run3.id, claimed3.lease_token, "artifact_required")
                await complete_run(db, run3.id, claimed3.lease_token, checkpoint_id="ckpt-2", final_text="done")

            async with sessions() as db:
                session = await db.get(AgentSession, "sess-1")
                assert session is not None
                assert session.committed_checkpoint_id == "ckpt-2"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_migration_100_backfills_committed_checkpoint_id(tmp_path: Path) -> None:
    database = tmp_path / "mig-100.db"
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }
    root = Path(__file__).resolve().parents[1]

    def run_alembic(*args: str) -> None:
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr

    run_alembic("upgrade", "099")

    async def seed_and_verify() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO yp_agent_session "
                        "(id, owner_id, agent_id, thread_id, title, archived, version, approval_policy_version, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                        "VALUES ('s1', 1, 1, 't1', 'demo', 0, 1, 1, '2026-12-07 10:00:00', '2026-12-07 10:00:00', 1, 1, 0, 1)"
                    )
                )
                await conn.execute(
                    text(
                        "INSERT INTO yp_agent_run "
                        "(id, owner_id, agent_id, session_id, thread_id, state, version, checkpoint_id, "
                        "agent_thinking_mode, agent_builtin_capabilities, tool_timeout_seconds, "
                        "publish_answer_artifact, model_call_count, reported_total_tokens, require_mcp_approval, tool_call_count, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                        "VALUES ('r1', 1, 1, 's1', 't1', 'completed', 1, 'ckpt-old', 'auto', '[]', 120, 0, 0, 0, 0, 0, "
                        "'2026-12-07 10:01:00', '2026-12-07 10:01:00', 1, 1, 0, 1)"
                    )
                )
                await conn.execute(
                    text(
                        "INSERT INTO yp_agent_run "
                        "(id, owner_id, agent_id, session_id, thread_id, state, version, checkpoint_id, "
                        "agent_thinking_mode, agent_builtin_capabilities, tool_timeout_seconds, "
                        "publish_answer_artifact, model_call_count, reported_total_tokens, require_mcp_approval, tool_call_count, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                        "VALUES ('r2', 1, 1, 's1', 't1', 'failed', 1, 'ckpt-bad', 'auto', '[]', 120, 0, 0, 0, 0, 0, "
                        "'2026-12-07 10:02:00', '2026-12-07 10:02:00', 2, 2, 0, 1)"
                    )
                )
        finally:
            await engine.dispose()

        run_alembic("upgrade", "100")

        engine2 = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine2.connect() as conn:
                val = (await conn.execute(text("SELECT committed_checkpoint_id FROM yp_agent_session WHERE id = 's1'"))).scalar_one()
                assert val == "ckpt-old"
        finally:
            await engine2.dispose()

    asyncio.run(seed_and_verify())


def test_migration_103_drops_skill_templates_and_answer_artifacts(tmp_path: Path) -> None:
    database = tmp_path / "mig-103.db"
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }
    root = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr

    async def inspect_schema() -> None:
        from sqlalchemy import inspect as sa_inspect

        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as conn:
                tables = await conn.run_sync(lambda sync_conn: set(sa_inspect(sync_conn).get_table_names()))
                assert "yp_skill_template" not in tables
                run_cols = await conn.run_sync(lambda sync_conn: {c["name"] for c in sa_inspect(sync_conn).get_columns("yp_agent_run")})
                assert "publish_answer_artifact" not in run_cols
                assert "answer_artifact_retry_at" not in run_cols
                run_skill_cols = await conn.run_sync(lambda sync_conn: {c["name"] for c in sa_inspect(sync_conn).get_columns("yp_run_skill")})
                assert "required_report" not in run_skill_cols
                artifact_cols = await conn.run_sync(lambda sync_conn: {c["name"] for c in sa_inspect(sync_conn).get_columns("yp_artifact")})
                assert "template_source" not in artifact_cols
        finally:
            await engine.dispose()

    asyncio.run(inspect_schema())
