"""验证 MCP SDK 适配层、McpToolProvider、精简 sweep 与运行时撤权监视。"""

import ast
import asyncio
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunState
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.services.runtime.manager import claim_run, create_run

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


def _method_imported_names(path: Path, class_name: str, method_name: str) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == method_name:
                    names: set[str] = set()
                    for child in ast.walk(item):
                        if isinstance(child, ast.ImportFrom):
                            names.update(alias.name for alias in child.names)
                        elif isinstance(child, ast.Import):
                            names.update(alias.name for alias in child.names)
                    return names
    raise AssertionError(f"未找到 {class_name}.{method_name}")


def test_sdk_adapter_and_provider_contracts_exist() -> None:
    """确认 mcp_sdk_adapter、McpToolProvider 与 WorkerToolResolver 协议到位且移除函数挂属性。"""
    import app.services.mcp.provider as mcp_provider
    import app.services.mcp.sdk_adapter as mcp_sdk_adapter
    from app.services.tools.registry import InterruptPauseAware
    from app.services.runtime.worker_tools import WorkerToolResolver, make_worker_tool_resolver

    for symbol in ("McpTransportControl", "CancellableClientSession", "ManagedMcpSession", "bind_transport_control"):
        assert hasattr(mcp_sdk_adapter, symbol)
    provider = mcp_provider.McpToolProvider()
    for method in ("call", "pause_for_interrupt", "close_run", "aclose"):
        assert callable(getattr(provider, method))

    resolver = make_worker_tool_resolver(None, mcp_provider=provider)
    assert isinstance(resolver, WorkerToolResolver)
    assert isinstance(resolver, InterruptPauseAware)
    assert not hasattr(resolver, "mcp_sessions")


def test_private_sdk_and_session_sweep_couplings_removed() -> None:
    """确认 mcp_tools 与 mcp_sessions 不再直接操作 SDK 私有字段，sweep 不再耦合权限查询。"""
    mcp_tools_attrs = _accessed_attributes(APP_SERVICES / "mcp" / "tools.py")
    for private_name in ("_request_id", "_cancel_remote", "_protocol_version", "_tool_cache"):
        assert private_name not in mcp_tools_attrs

    mcp_sessions_path = APP_SERVICES / "mcp" / "sessions.py"
    mcp_sessions_imports = _imported_names(mcp_sessions_path)
    for forbidden_import in ("transition_run_state", "Admin", "ModelCatalog", "ProviderConnection", "can_access_run_agent"):
        assert forbidden_import not in mcp_sessions_imports
    sweep_imports = _method_imported_names(mcp_sessions_path, "RunMcpSessions", "sweep")
    assert "load_run_tools" not in sweep_imports
    mcp_sessions_attrs = _accessed_attributes(mcp_sessions_path)
    for private_name in ("_cancel_remote", "_protocol_version"):
        assert private_name not in mcp_sessions_attrs

    executor_attrs = _accessed_attributes(APP_SERVICES / "runtime" / "executor.py")
    assert "mcp_sessions" not in executor_attrs


def test_sweep_batches_agent_run_queries_and_calls_fail_run_mcp_session_lost(tmp_path: Path) -> None:
    """sweep 单次批量查询 AgentRun，不发 N+1 查询，并经 run_manager 公开函数收敛丢失会话。"""
    from app.services.mcp.sessions import RunMcpSessions, _Entry

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'sweep.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        selects: list[str] = []

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def record_sql(_conn, _cursor, statement, _parameters, _context, _executemany):
            normalized = " ".join(statement.lower().split())
            if normalized.startswith("select") and "yp_agent_run" in normalized:
                selects.append(normalized)

        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="sweep-owner", password="unused", role="user", status=1, is_deleted=0))
                run_alive = await create_run(db, 1, input_text="keep alive")
                await claim_run(db, run_alive.id)
                run_alive.mcp_worker_id = "worker-a"
                run_alive.mcp_owner_expires_at = shanghai_now(naive=True) + timedelta(seconds=30)

                run_second = await create_run(db, 1, input_text="second alive")
                await claim_run(db, run_second.id)
                run_second.mcp_worker_id = "worker-a"
                run_second.mcp_owner_expires_at = shanghai_now(naive=True) + timedelta(seconds=30)

                run_cancelled = await create_run(db, 1, input_text="cancel requested")
                await claim_run(db, run_cancelled.id)
                run_cancelled.mcp_worker_id = "worker-a"
                run_cancelled.mcp_owner_expires_at = shanghai_now(naive=True) + timedelta(seconds=30)
                run_cancelled.state = RunState.CANCEL_REQUESTED

            pool = RunMcpSessions(sessions, "worker-a")
            task_alive = asyncio.create_task(asyncio.sleep(10))
            task_second = asyncio.create_task(asyncio.sleep(10))
            task_cancelled = asyncio.create_task(asyncio.sleep(10))
            pool.entries[(1, run_alive.id, 1, "a")] = _Entry(run_id=run_alive.id, key=(1, run_alive.id, 1, "a"), task=task_alive)
            pool.entries[(1, run_second.id, 1, "b")] = _Entry(run_id=run_second.id, key=(1, run_second.id, 1, "b"), task=task_second)

            selects.clear()
            await pool.sweep()
            assert len(selects) == 1
            assert (1, run_alive.id, 1, "a") in pool.entries
            assert (1, run_second.id, 1, "b") in pool.entries

            pool.entries[(1, run_cancelled.id, 1, "c")] = _Entry(run_id=run_cancelled.id, key=(1, run_cancelled.id, 1, "c"), task=task_cancelled)
            await pool.sweep()
            assert (1, run_cancelled.id, 1, "c") not in pool.entries

            async with sessions() as db:
                refreshed = await db.get(AgentRun, run_cancelled.id)
                assert refreshed is not None and refreshed.state == RunState.CANCEL_REQUESTED
            await pool.aclose()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize("revoke_target", ["model", "provider"])
def test_watch_run_cancels_when_model_or_provider_revoked(tmp_path: Path, revoke_target: str) -> None:
    """运行期间模型或供应商被停用或删除时，_watch_run 触发跨进程取消并停止执行任务。"""
    from app.services.runtime.executor import _watch_run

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
            await _watch_run(sessions, run.id, claimed.lease_token, worker_task, poll_seconds=0.01, lease_seconds=30)
            with pytest.raises(asyncio.CancelledError):
                await worker_task
            assert worker_task.cancelled()
            async with sessions() as db:
                updated = await db.get(AgentRun, run.id)
                assert updated is not None and updated.state == RunState.CANCEL_REQUESTED
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_run_manager_fail_run_mcp_session_lost_transitions_run_and_approval(tmp_path: Path) -> None:
    """run_manager.fail_run_mcp_session_lost 统一收敛失主 Run 与挂起审批状态。"""
    from app.core.enums.run import InterruptKind, InterruptState, RunRuntimeFailureReason
    from app.models.run import RunInterrupt
    from app.services.runtime.manager import create_interrupt_request, fail_run_mcp_session_lost

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'fail_lost.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="lost-owner", password="unused", role="user", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="lost run")
                claimed = await claim_run(db, run.id)
                created_interrupt = await create_interrupt_request(
                    db,
                    run.id,
                    claimed.lease_token,
                    "ckpt-1",
                    kind=InterruptKind.TOOL_APPROVAL,
                    payload={"actions": [{"name": "t", "arguments_hash": "a" * 64}]},
                )
            async with sessions.begin() as db:
                changed = await fail_run_mcp_session_lost(db, run.id)
                assert changed is True
                updated = await db.get(AgentRun, run.id)
                assert updated.state == RunState.FAILED
                assert updated.failure_code == RunRuntimeFailureReason.MCP_SESSION_LOST
                interrupt = await db.get(RunInterrupt, created_interrupt.id)
                assert interrupt.state == InterruptState.CANCELLED
        finally:
            await engine.dispose()

    asyncio.run(exercise())
