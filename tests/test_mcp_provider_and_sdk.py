import ast
import asyncio
from pathlib import Path
import time

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunState
from app.core.settings import McpSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.runs.lifecycle import claim_run, create_run

APP_SERVICES = Path(__file__).resolve().parent.parent / "app" / "services"


def _accessed_attributes(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    attrs: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            attrs.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            attrs.add(node.value)
    return attrs


def _imported_names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                names.add(alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)
    return names


def test_mcp_client_and_tool_source_contracts_exist() -> None:
    from app.services.mcp.client import McpAuthMaterial, McpSessionHandle, McpSessionPool
    from app.services.mcp.tool_source import McpToolSource, create_worker_mcp_tool_source
    from app.services.tools.assembly import WorkerToolResolver, make_worker_tool_resolver
    from app.services.tools.registry import RunSessionCloseAware

    assert McpAuthMaterial is not None
    assert McpSessionHandle is not None
    source = create_worker_mcp_tool_source(settings=McpSettings())
    assert isinstance(source, McpToolSource)
    for method in ("specs", "sweep", "close_run", "aclose"):
        assert callable(getattr(source, method))

    resolver = make_worker_tool_resolver(None, source_overrides={"mcp": source})
    assert isinstance(resolver, WorkerToolResolver)
    assert isinstance(resolver, RunSessionCloseAware)
    assert not hasattr(resolver, "mcp_sessions")
    assert not hasattr(resolver, "mcp_provider")
    assert isinstance(source._session_pool, McpSessionPool)


def test_pure_mcp_client_has_no_db_or_sdk_private_couplings() -> None:
    client_path = APP_SERVICES / "mcp" / "client.py"
    client_imports = _imported_names(client_path)
    for forbidden_import in ("AsyncSession", "select", "transition_run_state", "Admin", "ModelCatalog", "ProviderConnection", "can_access_run_agent"):
        assert forbidden_import not in client_imports
    client_attrs = _accessed_attributes(client_path)
    for private_name in ("_cancel_remote", "_tool_cache", "_discover_session"):
        assert private_name not in client_attrs

    executor_attrs = _accessed_attributes(APP_SERVICES / "harness" / "engine.py")
    assert "mcp_sessions" not in executor_attrs
    assert "mcp_provider" not in executor_attrs


def test_sweep_evicts_expired_entries_without_db_queries() -> None:
    from app.services.mcp.client import McpSessionPool, _PoolEntry

    async def exercise() -> None:
        pool = McpSessionPool(settings=McpSettings(session_idle_seconds=5, session_max_seconds=60))
        task_alive = asyncio.create_task(asyncio.sleep(10))
        task_idle = asyncio.create_task(asyncio.sleep(10))
        now = time.monotonic()
        alive_entry = _PoolEntry(
            run_id="run-alive",
            connection_id=1,
            key=(1, "run-alive", 1, "a"),
            session=object(),
            task=task_alive,
            stop_event=asyncio.Event(),
            created=now,
            touched=now,
        )
        idle_entry = _PoolEntry(
            run_id="run-idle",
            connection_id=1,
            key=(1, "run-idle", 1, "b"),
            session=object(),
            task=task_idle,
            stop_event=asyncio.Event(),
            created=now - 20,
            touched=now - 10,
        )
        pool._register_entry(alive_entry)
        pool._register_entry(idle_entry)
        await pool.sweep()
        assert (1, "run-alive", 1, "a") in pool._entries
        assert (1, "run-idle", 1, "b") not in pool._entries
        assert "run-idle" not in pool._by_run
        task_alive.cancel()
        task_idle.cancel()
        await asyncio.gather(task_alive, task_idle, return_exceptions=True)
        await pool.aclose()

    asyncio.run(exercise())


@pytest.mark.parametrize("revoke_target", ["model", "provider"])
def test_watch_run_cancels_when_model_or_provider_revoked(tmp_path: Path, revoke_target: str) -> None:
    from app.services.worker.monitor import watch_run

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / f'watch_{revoke_target}.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="watch-owner", password="unused", role="user", status=1, is_deleted=0))
                db.add(ProviderConnection(id=1, name="p", name_key="p", kind="ollama", base_url="http://localhost:11434", creator_id=1, status=1, is_deleted=0))
                db.add(ModelCatalog(id=1, provider_id=1, external_id="m", display_name="m", creator_id=1, status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="A", default_model_id=1, status=1, is_deleted=0))
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="watch test")
                claimed = await claim_run(db, run.id)
                if revoke_target == "model":
                    (await db.get(ModelCatalog, 1)).status = 0
                else:
                    (await db.get(ProviderConnection, 1)).is_deleted = 1

            worker_task = asyncio.create_task(asyncio.sleep(10))
            await watch_run(sessions, run.id, claimed.lease_token, worker_task, poll_seconds=0.01, lease_seconds=30)
            with pytest.raises(asyncio.CancelledError):
                await worker_task
            assert worker_task.cancelled()
            async with sessions() as db:
                updated = await db.get(AgentRun, run.id)
                assert updated is not None and updated.state == RunState.CANCEL_REQUESTED
        finally:
            await engine.dispose()

    asyncio.run(exercise())
