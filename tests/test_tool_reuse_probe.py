# -*- coding: utf-8 -*-

"""验证统一只读工具结果缓存策略、指标埋点及单次鉴权执行流水线。"""

import asyncio
import json
from pathlib import Path

import pytest
from langchain_core.messages import ToolMessage
from langchain_core.tools import StructuredTool
from loguru import logger
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.enums.run import RunCallKind, RunEventType
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolInvocationState, ToolKind, ToolResultCacheOutcome
from app.core.settings import AppSettings, RunRuntimeSettings
from app.db import redis_client
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.base import Base, shanghai_now
from app.models.run import AgentRunEvent
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.skill import RunSkill, Skill, SkillVersion
from app.models.skill import SkillScript
from app.models.tool import RunTool, ToolInvocation, UserTool, UserToolVersion
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.mcp.tool_source import McpToolSource
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.registry import InvocationAuditTarget, ToolCachePolicy, ToolCallAuthResult, ToolContext, ToolSourceContext, ToolSpec
from app.services.tools.result_cache import resolve_tool_result_cache
from app.services.tools.user_tools import ScriptToolSource


class _MemoryRedis:
    """仅模拟 Redis 键值读写与 NX 过期语义的底层存储替身。"""

    def __init__(self) -> None:
        self.items: dict[str, tuple[bytes | str, int | None]] = {}
        self.fail: bool = False

    async def get(self, key: str):
        if self.fail:
            raise RedisError("connection lost")
        entry = self.items.get(key)
        return None if entry is None else entry[0]

    async def set(self, key: str, value, *, ex: int | None = None, nx: bool = False):
        if self.fail:
            raise RedisError("connection lost")
        if nx and key in self.items:
            return False
        self.items[key] = (value if isinstance(value, bytes) else str(value).encode(), ex)
        return True

    async def publish(self, channel: str, message: str):
        return 0

    async def xadd(self, stream_key: str, fields: dict, **_kwargs):
        return "1-0"

    async def expire(self, key: str, ttl: int):
        return True


def test_pilot_probe_and_script_cache_removed() -> None:
    """确认旧版单工具试点探针、脚本专用缓存与离线报告脚本已移除。"""
    root = Path(__file__).resolve().parents[1]
    assert not (root / "app/services/script_result_cache.py").exists()
    assert not (root / "app/services/tool_reuse_probe.py").exists()
    assert not (root / "scripts/report_tool_reuse.py").exists()
    config = get_config()
    assert hasattr(config, "TOOL_RESULT_CACHE_ENABLED")
    assert not hasattr(config, "TOOL_REUSE_PROBE_TARGET")
    assert not hasattr(config, "TOOL_REUSE_PROBE_HMAC_KEY")
    assert not hasattr(config, "TOOL_RESULT_CACHE_TARGET")


def test_tool_cache_policy_covers_readonly_script_skill_and_mcp_excludes_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """ToolSpec 对所有只读用户工具自动附带缓存策略，写工具不缓存，键按租户/版本/参数隔离。"""

    async def exercise() -> None:
        redis = _MemoryRedis()
        cache_settings = RunRuntimeSettings(
            redis_enabled=True,
            tool_result_cache_enabled=True,
            tool_result_cache_key="cd" * 32,
        )
        monkeypatch.setattr(redis_client, "redis_pool", redis)

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'policy.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                now = shanghai_now()
                db.add_all(
                    [
                        Admin(id=1, username="u1", password="x", role="user", update_time=now),
                        Admin(id=2, username="u2", password="x", role="user", update_time=now),
                        AgentConfig(id=10, owner_id=1, name="A10", default_model_id=1, version=1),
                        AgentConfig(id=20, owner_id=2, name="A20", default_model_id=1, version=1),
                        Skill(id=5, owner_id=1, name="skill_ro_pkg", description="skill pkg", visibility=Visibility.PRIVATE, enabled=True, current_version=1),
                        SkillVersion(skill_id=5, version=1, content_hash="1" * 64, files={"SKILL.md": "skill_ro_pkg"}, manifest=[]),
                        SkillScript(skill_id=5, package_hash="1" * 64, path="scripts/ro.py", tool_id=1, tool_version=1),
                        UserTool(id=1, owner_id=1, name="skill_ro", description="skill read", kind=ToolKind.SCRIPT, visibility=Visibility.PRIVATE, skill_id=5),
                        UserToolVersion(
                            tool_id=1,
                            version=1,
                            content_hash="1" * 64,
                            input_schema={"type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}}},
                            effect=ToolEffect.READ,
                            requires_approval=False,
                            verified=True,
                            environment_image=f"sha256:{'0' * 64}",
                            script_language="python",
                            source_code="print('{}')",
                        ),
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
                            id=2,
                            connection_id=1,
                            remote_name="read_item",
                            description="mcp read",
                            input_schema={"type": "object", "properties": {"q": {"type": "string"}}},
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            enabled=True,
                        ),
                        McpConnectionTool(
                            id=3,
                            connection_id=1,
                            remote_name="write_item",
                            description="mcp write",
                            input_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
                            annotations={},
                            effect=ToolEffect.WRITE,
                            enabled=True,
                        ),
                    ]
                )
                run = await create_run(db, 1, agent_id=10, input_text="test")
                db.add_all(
                    [
                        RunSkill(run_id=run.id, skill_id=5, skill_version=1),
                        RunTool(run_id=run.id, tool_id=1, tool_version=1, content_hash="1" * 64),
                        RunMcpTool(
                            run_id=run.id,
                            connection_id=1,
                            connection_tool_id=2,
                            remote_name="read_item",
                            display_name="srv · read_item",
                            description="mcp read",
                            input_schema={"type": "object", "properties": {"q": {"type": "string"}}},
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            requires_approval=False,
                        ),
                        RunMcpTool(
                            run_id=run.id,
                            connection_id=1,
                            connection_tool_id=3,
                            remote_name="write_item",
                            display_name="srv · write_item",
                            description="mcp write",
                            input_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
                            annotations={},
                            effect=ToolEffect.WRITE,
                            requires_approval=True,
                        ),
                    ]
                )
            async with sessions() as db:
                run = await db.scalar(select(AgentRun))
                ctx = ToolSourceContext(sessions=sessions)
                script_specs = await ScriptToolSource().specs(db, run, context=ctx)
                mcp_specs = await McpToolSource().specs(db, run, context=ctx)

                skill_spec = next(item for item in script_specs if item.tool_id == 1)
                mcp_ro_spec = next(item for item in mcp_specs if item.name == mcp_model_tool_name(1, "read_item"))
                mcp_rw_spec = next(item for item in mcp_specs if item.name == mcp_model_tool_name(1, "write_item"))

                assert skill_spec.cache_policy is not None and skill_spec.cache_policy.namespace == ToolKind.SCRIPT.value
                assert mcp_ro_spec.cache_policy is not None and mcp_ro_spec.cache_policy.namespace == ToolKind.MCP.value
                assert mcp_rw_spec.cache_policy is None

                entry_a = await resolve_tool_result_cache(db, run, skill_spec, {"a": 1, "b": 2}, settings=cache_settings)
                entry_b = await resolve_tool_result_cache(db, run, skill_spec, {"b": 2, "a": 1}, settings=cache_settings)
                assert entry_a is not None and entry_b is not None and entry_a.key == entry_b.key
                assert entry_a.key.startswith("yp:tool-result:v1:")
                assert await resolve_tool_result_cache(db, run, mcp_rw_spec, {"id": 1}, settings=cache_settings) is None

                assert await entry_a.fill(json.dumps({"ok": True})) is True
                outcome, cached = await entry_a.read()
                assert outcome == ToolResultCacheOutcome.HIT and json.loads(cached) == {"ok": True}

                envelope = json.dumps({"delivery": "stored", "read_tool": "read_tool_result", "artifact_id": "a1"})
                assert await entry_b.fill(envelope) is None

                agent = await db.get(AgentConfig, 10)
                agent.version += 1
                await db.flush()
                entry_bumped = await resolve_tool_result_cache(db, run, skill_spec, {"a": 1, "b": 2}, settings=cache_settings)
                assert entry_bumped is not None and entry_bumped.key != entry_a.key

                redis.items[entry_a.key] = (b"corrupted", 60)
                outcome, _ = await entry_a.read()
                assert outcome == ToolResultCacheOutcome.UNAVAILABLE

                redis.fail = True
                outcome, _ = await entry_a.read()
                assert outcome == ToolResultCacheOutcome.UNAVAILABLE
                assert await entry_a.fill(json.dumps({"ok": True})) is False

                disabled_settings = RunRuntimeSettings(
                    redis_enabled=True,
                    tool_result_cache_enabled=False,
                    tool_result_cache_key="cd" * 32,
                )
                assert await resolve_tool_result_cache(db, run, mcp_ro_spec, {"q": "x"}, settings=disabled_settings) is None
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_middleware_executes_single_auth_and_emits_unified_metrics(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """命中缓存时仅单次鉴权、不调用实际 handler、完成审计并输出 tool_execution_metric。"""

    async def exercise() -> None:
        redis = _MemoryRedis()
        mw_settings = AppSettings(
            run=RunRuntimeSettings(
                redis_enabled=True,
                tool_result_cache_enabled=True,
                tool_result_cache_key="ef" * 32,
            ),
        )
        monkeypatch.setattr(redis_client, "redis_pool", redis)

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
                cache_policy=ToolCachePolicy(namespace="mcp", version_token="7:1:hash:lookup"),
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

            async def invoke_cached(call_id: str, query: str) -> ToolMessage:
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

            first = await invoke_cached("call-1", "SECRET-QUERY")
            second = await invoke_cached("call-2", "SECRET-QUERY")

            assert auth_calls == 2
            assert handler_calls == 1
            assert json.loads(first.content) == {"answer": "secret-body:SECRET-QUERY"}
            assert json.loads(second.content) == {"answer": "secret-body:SECRET-QUERY"}

            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == claimed.id))).all()
                assert len(invocations) == 2
                assert all(item.state == ToolInvocationState.COMPLETED for item in invocations)
                completed_events = (
                    await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == claimed.id, AgentRunEvent.event_type == RunEventType.TOOL_COMPLETED))
                ).all()
                assert len(completed_events) == 2

            assert len(metric_logs) == 2
            assert "cache_outcome=miss" in metric_logs[0]
            assert "cache_outcome=hit" in metric_logs[1]
            assert "call_kind=mcp" in metric_logs[1] and "succeeded=True" in metric_logs[1]
            assert all("SECRET-QUERY" not in line and "secret-body" not in line for line in metric_logs)
        finally:
            logger.remove(sink)
            await engine.dispose()

    asyncio.run(exercise())
