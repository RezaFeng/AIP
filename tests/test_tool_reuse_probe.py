import asyncio
import json
from pathlib import Path

from langchain_core.messages import ToolMessage
from langchain_core.tools import StructuredTool
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.services.tools.assembly as assembly_module
from app.core.config import get_config
from app.core.enums.run import RunCallKind, RunEventType
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolInvocationState, ToolKind
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool
from app.models.run import AgentRunEvent
from app.models.tool import ToolInvocation
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.registry import InvocationAuditTarget, ToolCallAuthResult, ToolContext, ToolSpec


def test_pilot_probe_and_result_cache_removed() -> None:
    root = Path(__file__).resolve().parents[1]
    assert not (root / "app/services/script_result_cache.py").exists()
    assert not (root / "app/services/tool_reuse_probe.py").exists()
    assert not (root / "app/services/tools/result_cache.py").exists()
    assert not (root / "scripts/report_tool_reuse.py").exists()
    config = get_config()
    assert not hasattr(config, "TOOL_RESULT_CACHE_ENABLED")
    assert not hasattr(config, "TOOL_RESULT_CACHE_KEY")
    assert not hasattr(config, "TOOL_RESULT_CACHE_TTL_SECONDS")
    assert not hasattr(config, "TOOL_REUSE_PROBE_TARGET")
    assert not hasattr(config, "TOOL_REUSE_PROBE_HMAC_KEY")
    assert not hasattr(config, "TOOL_RESULT_CACHE_TARGET")
    assert "cache_policy" not in ToolSpec.__dataclass_fields__
    assert "__all__" not in vars(assembly_module)


def test_middleware_executes_single_auth_and_emits_unified_metrics(tmp_path: Path) -> None:
    async def exercise() -> None:
        mw_settings = AppSettings()
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'mw.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        metric_logs: list[str] = []
        sink = logger.add(
            metric_logs.append,
            filter=lambda record: record["name"] == "app.services.tools.execution" and "tool_execution_metric" in record["message"],
        )
        auth_calls = 0
        handler_calls = 0
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="owner", password="x", role="user", update_time=shanghai_now()),
                        AgentConfig(id=1, owner_id=1, name="A1", default_model_id=1, version=1),
                        McpConnection(
                            id=1,
                            owner_id=1,
                            name="srv",
                            version=1,
                            config={"transport": "streamable_http", "url": "https://example.com/mcp", "auth_type": "none", "headers": {}},
                            enabled=True,
                            approval_mode="writes",
                            share_credentials=False,
                        ),
                        McpConnectionTool(
                            id=7,
                            connection_id=1,
                            remote_name="lookup",
                            description="read",
                            input_schema={"type": "object"},
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            enabled=True,
                        ),
                    ]
                )
                run = await create_run(db, 1, agent_id=1, input_text="run", max_tool_calls=10)
                claimed = await claim_run(db, run.id)

            async def authorize_call(*_args, **_kwargs) -> ToolCallAuthResult:
                nonlocal auth_calls
                auth_calls += 1
                return ToolCallAuthResult(
                    call_kind=RunCallKind.MCP,
                    display_name="lookup_snapshot",
                    record_invocation=True,
                    audit_target=InvocationAuditTarget(tool_id=7, tool_version=1),
                    invocation_effect=ToolEffect.READ,
                )

            def build_tool(_ctx: ToolContext):
                return StructuredTool.from_function(func=lambda query="": query, name="user_tool_7_lookup_snapshot", description="d")

            spec = ToolSpec(
                name="user_tool_7_lookup_snapshot",
                factory=build_tool,
                enabled=lambda current: current.id == claimed.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.MCP,
                display_name="lookup_snapshot",
                tool_id=7,
                tool_kind=ToolKind.MCP,
                record_invocation=True,
                policy_verified=True,
                require_active_on_resolve=False,
                authorize_call=authorize_call,
            )

            class _FakeLookupTool:
                name = spec.name

                async def ainvoke(self, payload, config=None):
                    del config
                    nonlocal handler_calls
                    handler_calls += 1
                    return ToolMessage(
                        content=json.dumps({"answer": f"secret-body:{payload['args']['query']}"}),
                        tool_call_id=payload["id"],
                        name=spec.name,
                    )

            tools_by_name = {spec.name: _FakeLookupTool()}
            semaphore = asyncio.Semaphore(2)

            async def invoke_lookup(call_id: str, query: str) -> ToolMessage:
                return await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=claimed.owner_id,
                    lease_token=claimed.lease_token,
                    settings=mw_settings,
                    state={"messages": []},
                    call={"name": spec.name, "id": call_id, "args": {"query": query}},
                    tools_by_name=tools_by_name,
                    tool_specs={spec.name: spec},
                    allowed_names=frozenset({spec.name}),
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=semaphore,
                    tool_timeout_seconds=10,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            first = await invoke_lookup("call-1", "SECRET-QUERY")
            second = await invoke_lookup("call-2", "SECRET-QUERY")

            assert auth_calls == 2
            assert handler_calls == 2
            assert json.loads(first.content) == {"answer": "secret-body:SECRET-QUERY"}
            assert json.loads(second.content) == {"answer": "secret-body:SECRET-QUERY"}

            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == claimed.id))).all()
                assert len(invocations) == 2
                assert all(item.state == ToolInvocationState.COMPLETED for item in invocations)
                completed_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == claimed.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_COMPLETED,
                        )
                    )
                ).all()
                assert len(completed_events) == 2

            assert len(metric_logs) == 2
            assert all("cache_outcome=" not in line for line in metric_logs)
            assert all("call_kind=mcp" in line and "succeeded=True" in line for line in metric_logs)
            assert all("SECRET-QUERY" not in line and "secret-body" not in line for line in metric_logs)
        finally:
            logger.remove(sink)
            await engine.dispose()

    asyncio.run(exercise())
