# -*- coding: utf-8 -*-
"""验证不可变 RunContext 配置快照、调用超时与全局限流一致性。"""

import app.services.artifacts.message_attachments as message_attachments
import app.services.mcp.client as mcp_client
import asyncio
import httpx
import io
import pytest
from contextlib import asynccontextmanager
from dataclasses import FrozenInstanceError
from datetime import timedelta
from fastapi import UploadFile
from mcp import McpError
from mcp.types import CallToolResult, ErrorData, TextContent
from pathlib import Path
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from types import SimpleNamespace
from unittest.mock import MagicMock
from app.core.config import BaseConfig, get_config
from app.core.enums.tool import ToolKind
from app.core.middleware import ArtifactUploadLimitMiddleware
from app.core.security import get_current_admin
from app.core.settings import AppSettings, CodeSandboxSettings, McpSettings, RunRuntimeSettings, ScriptSandboxSettings
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun
from app.schemas.agent import AgentCreateIn, AgentUpdateIn
from app.schemas.provider import ProviderUpdateIn
from app.services.artifacts.attachment_text import extract_context_text
from app.services.artifacts.store import ArtifactValidationError, save_upload
from app.services.harness.graph import HarnessToolScheduler, RunAuthorizationSnapshot, RunBudgets, RunContext, RuntimeRunConfig
from app.services.runs.events import RunEventBuffer
from app.services.runs.lifecycle import create_run
from app.services.tools.execution import ToolNotSentTimeoutError, effective_tool_timeout
from tests.support.paths import REPO_ROOT


# ── test_run_context ──

def test_base_config_exports_frozen_domain_settings() -> None:
    """BaseConfig 导出的全领域快照应为不可变对象且与源配置一致。"""
    base = BaseConfig(
        _env_file=None,
        RUNTIME_RECURSION_LIMIT=42,
        RUN_STREAM_FLUSH_INTERVAL_MS=250,
        CODE_SANDBOX_TIMEOUT_SECONDS=95,
        MCP_CALL_TIMEOUT_SECONDS=180,
        TOOL_CALL_RUN_LIMIT=3,
        TOOL_CALL_USER_LIMIT=4,
        TOOL_CALL_GLOBAL_LIMIT=10,
    )
    app_settings = base.to_app_settings()
    assert isinstance(app_settings, AppSettings)
    assert app_settings.run.recursion_limit == 42
    assert app_settings.run.stream_flush_interval_ms == 250
    assert app_settings.run.tool_call_concurrency == 3
    assert app_settings.code_sandbox.timeout_seconds == 95
    assert app_settings.mcp.call_timeout_seconds == 180
    with pytest.raises(FrozenInstanceError):
        app_settings.run.recursion_limit = 99
    with pytest.raises(FrozenInstanceError):
        app_settings.code_sandbox.timeout_seconds = 10


def test_run_context_is_immutable_and_initializes_middleware() -> None:
    """RunContext 及其子值对象不可变，并可直接驱动 AuthorizedToolsMiddleware。"""
    settings = AppSettings(
        run=RunRuntimeSettings(
            recursion_limit=12,
            tool_call_run_limit=3,
            tool_call_user_limit=4,
            tool_call_global_limit=8,
            secret_key="injected-secret-key",
        ),
    )
    context = RunContext(
        run_id="run-1",
        owner_id=7,
        lease_token="lease-1",
        thread_id="thread-1",
        session_id="session-1",
        agent_id=2,
        orchestration_thread_id=None,
        provider_id=5,
        budgets=RunBudgets(
            tool_timeout_seconds=15,
            model_timeout_seconds=60,
            max_total_tokens=2000,
            recursion_limit=12,
            tool_call_concurrency=3,
            lease_seconds=30,
            poll_seconds=5.0,
            execution_timeout_seconds=120.0,
        ),
        authorization=RunAuthorizationSnapshot(
            allowed_names=frozenset({"t1"}),
            tool_aliases={"alias_t1": "t1", "ignored": "missing"},
            skill_paths=frozenset({"/skills/demo/SKILL.md"}),
        ),
        settings=settings,
    )
    with pytest.raises(FrozenInstanceError):
        context.lease_token = "mutated"
    with pytest.raises(FrozenInstanceError):
        context.budgets.tool_timeout_seconds = 999

    scheduler = HarnessToolScheduler(
        context,
        sessions=MagicMock(),
        tools=[],
        interrupt_on={},
        session_allowed_names=(),
        resuming_call_ids=set(),
    )
    assert scheduler.allowed_names == frozenset({"t1"})
    assert context.authorization.tool_aliases == {"alias_t1": "t1", "ignored": "missing"}
    assert scheduler.tool_timeout_seconds == 15
    assert scheduler.tool_call_semaphore._value == 3
    assert context.authorization.skill_paths == frozenset({"/skills/demo/SKILL.md"})
    assert scheduler.deferred_tools == {}
    assert scheduler.session_allowed_names == frozenset()


def test_runtime_run_config_and_event_buffer_use_injected_settings() -> None:
    """RuntimeRunConfig 与 RunEventBuffer 应仅使用显式注入的运行参数。"""
    run = AgentRun(id="run-ctx-2", owner_id=3, thread_id="thread-ctx-2")
    runtime_cfg = RuntimeRunConfig.from_run(run, [], recursion_limit=17)
    assert runtime_cfg.graph_config()["recursion_limit"] == 17

    buffer = RunEventBuffer(MagicMock(), "run-ctx-2", "lease-2", flush_interval_ms=320, flush_max_chars=512)
    assert buffer._flush_interval_seconds == pytest.approx(0.32)
    assert buffer._flush_max_chars == 512


def test_effective_tool_timeout_uses_injected_settings() -> None:
    """工具超时裁决应直接读取注入的 AppSettings 而非全局配置。"""
    settings = AppSettings(
        mcp=McpSettings(call_timeout_seconds=77),
        script_sandbox=ScriptSandboxSettings(execution_timeout_seconds=33),
        code_sandbox=CodeSandboxSettings(timeout_seconds=44),
    )
    assert effective_tool_timeout(120, kind=ToolKind.MCP, settings=settings) == 77
    assert effective_tool_timeout(120, kind=ToolKind.SCRIPT, settings=settings) == 33
    assert effective_tool_timeout(120, timeout_cap=lambda active: active.code_sandbox.timeout_seconds, settings=settings) == 44


# ── test_call_timeouts ──

def test_category_timeouts_use_agent_and_deployment_limits() -> None:
    settings = AppSettings(
        mcp=McpSettings(call_timeout_seconds=300),
        script_sandbox=ScriptSandboxSettings(execution_timeout_seconds=90),
    )
    assert effective_tool_timeout(600, kind=ToolKind.MCP, settings=settings) == 300
    assert effective_tool_timeout(120, kind=ToolKind.MCP, settings=settings) == 120
    assert effective_tool_timeout(600, kind=ToolKind.SCRIPT, settings=settings) == 90
    assert effective_tool_timeout(45, kind=ToolKind.SCRIPT, settings=settings) == 45
    assert effective_tool_timeout(600, settings=settings) == 600


@pytest.mark.parametrize("mode", ["success", "initialize", "invoke", "combined"])
def test_mcp_call_deadline_covers_all_phases(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    config = get_config()
    monkeypatch.setattr(config, "MCP_CALL_TIMEOUT_SECONDS", 0.12)
    phases = []
    session_closed = []
    connection_closed = []

    async def phase(name: str) -> None:
        phases.append(name)
        await asyncio.sleep(0.08 if mode == "combined" else 0.3 if mode == name else 0)

    @asynccontextmanager
    async def fake_stream(url, *, http_client, terminate_on_close=False):
        try:
            yield None, None, lambda: None
        finally:
            connection_closed.append(True)

    class Session:
        def __init__(self, read, write, *, read_timeout_seconds, control):
            assert read_timeout_seconds == timedelta(seconds=0.12)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            session_closed.append(True)

        async def initialize(self):
            await phase("initialize")
            return SimpleNamespace(protocolVersion="2025-06-18")

        async def call_tool(self, name, *, arguments, read_timeout_seconds, progress_callback=None):
            assert read_timeout_seconds == timedelta(seconds=0.12)
            await phase("invoke")
            return CallToolResult(isError=False, content=[TextContent(type="text", text="ok")])

    monkeypatch.setattr(mcp_client, "streamable_http_client", fake_stream)
    monkeypatch.setattr(mcp_client, "_McpClientSession", Session)

    async def exercise() -> None:
        auth = mcp_client.resolve_auth_material({"transport": "streamable_http", "url": "https://mcp.example/mcp"}, None)
        if mode == "success":
            result = await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
            assert result.content[0].text == "ok"
        elif mode == "initialize":
            with pytest.raises(ToolNotSentTimeoutError):
                await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
        else:
            with pytest.raises(TimeoutError):
                await mcp_client.call_mcp_tool(auth, "review", {}, 300, settings=get_config().to_mcp_settings())
        assert connection_closed == [True] and session_closed == [True]
        if mode == "initialize":
            assert phases == ["initialize"]
        if mode == "combined":
            assert phases == ["initialize", "invoke"]

    asyncio.run(exercise())


def test_mcp_discovery_and_sdk_timeout_normalization(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_config(), "MCP_DISCOVERY_TIMEOUT_SECONDS", 0.03)
    closed = []

    @asynccontextmanager
    async def stalled_open(auth, timeout_seconds, **_kwargs):
        assert timeout_seconds == 0.03
        try:
            await asyncio.sleep(1)
            yield None
        finally:
            closed.append(True)

    monkeypatch.setattr(mcp_client, "open_mcp_session", stalled_open)

    async def exercise() -> None:
        with pytest.raises(TimeoutError):
            await mcp_client.discover_mcp_tools(
                {"transport": "streamable_http", "url": "https://mcp.example/mcp"},
                settings=get_config().to_mcp_settings(),
            )
        assert closed == [True]
        for error in (
            httpx.ReadTimeout("private-detail"),
            McpError(ErrorData(code=408, message="private-detail")),
            ExceptionGroup("private-group", [TimeoutError("private-detail")]),
        ):
            assert mcp_client.is_mcp_timeout(error) is True
        assert mcp_client.is_mcp_timeout(ValueError("schema changed")) is False

    asyncio.run(exercise())


# ── test_runtime_limits ──

"""验证配置覆盖、参数默认值及 API、上传和 worker 的一致性。"""





def test_environment_limits_and_default_consistency(monkeypatch: pytest.MonkeyPatch) -> None:
    """环境变量支持非默认值，非法或互相矛盾的配置在加载时失败。"""
    monkeypatch.setenv("ARTIFACT_UPLOAD_MAX_BYTES", "31457280")
    monkeypatch.setenv("ATTACHMENT_CONTEXT_MAX_BYTES", "41943040")
    monkeypatch.setenv("RUN_EXECUTION_TIMEOUT_SECONDS", "1")
    monkeypatch.setenv("RUNTIME_RECURSION_LIMIT", "500")
    monkeypatch.setenv("MCP_CALL_TIMEOUT_SECONDS", "300")
    monkeypatch.setenv("AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", "300")
    monkeypatch.setenv("AGENT_DEFAULT_MAX_OUTPUT_TOKENS", "8192")
    config = BaseConfig(_env_file=None)
    assert config.ARTIFACT_UPLOAD_MAX_BYTES == 30 * 1024 * 1024
    assert config.ATTACHMENT_CONTEXT_MAX_BYTES == 40 * 1024 * 1024
    assert "RUN_EXECUTION_TIMEOUT_SECONDS" not in BaseConfig.model_fields
    assert config.RUNTIME_RECURSION_LIMIT == 500
    assert config.MCP_CALL_TIMEOUT_SECONDS == 300
    assert config.AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS == 300
    assert config.AGENT_DEFAULT_MAX_OUTPUT_TOKENS == 8192
    for field in (
        "ARTIFACT_UPLOAD_MAX_BYTES",
        "ATTACHMENT_CONTEXT_MAX_BYTES",
        "RUNTIME_RECURSION_LIMIT",
        "MCP_CONNECT_TIMEOUT_SECONDS",
        "MCP_DISCOVERY_TIMEOUT_SECONDS",
        "MCP_CALL_TIMEOUT_SECONDS",
        "SCRIPT_EXECUTION_TIMEOUT_SECONDS",
        "SCRIPT_TEST_TIMEOUT_SECONDS",
    ):
        with pytest.raises(ValidationError):
            BaseConfig(
                _env_file=None,
                **{
                    field: 0,
                },
            )
    for field in ("MODEL_TIMEOUT_SECONDS", "TOOL_TIMEOUT_SECONDS", "MAX_OUTPUT_TOKENS"):
        maximum = "AGENT_MAX_OUTPUT_TOKENS" if field == "MAX_OUTPUT_TOKENS" else f"AGENT_MAX_{field}"
        with pytest.raises(ValidationError, match="不能超过"):
            BaseConfig(
                _env_file=None,
                **{
                    f"AGENT_DEFAULT_{field}": 999,
                    maximum: 998,
                },
            )


def test_dynamic_agent_run_and_provider_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Agent 创建、更新与供应商参数采用配置默认值和动态上限。"""
    config = get_config()
    monkeypatch.setattr(config, "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", 300)
    monkeypatch.setattr(config, "AGENT_MAX_MODEL_TIMEOUT_SECONDS", 900)
    monkeypatch.setattr(config, "AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS", 240)
    monkeypatch.setattr(config, "AGENT_MAX_TOOL_TIMEOUT_SECONDS", 600)
    monkeypatch.setattr(config, "AGENT_DEFAULT_MAX_OUTPUT_TOKENS", 8192)
    monkeypatch.setattr(config, "AGENT_MAX_OUTPUT_TOKENS", 32768)
    agent = AgentCreateIn(name="配置验证助手", default_model_id=1)
    assert (agent.model_timeout_seconds, agent.tool_timeout_seconds, agent.max_output_tokens) == (300, 240, 8192)
    explicit = AgentCreateIn(name="明确指定", default_model_id=1, model_timeout_seconds=800, max_output_tokens=16384)
    assert explicit.model_timeout_seconds == 800 and explicit.max_output_tokens == 16384
    assert ProviderUpdateIn(timeout_seconds=900).timeout_seconds == 900
    assert AgentUpdateIn(expected_version=1).model_dump(exclude_unset=True) == {
        "expected_version": 1,
    }
    for field, value in (("model_timeout_seconds", 901), ("tool_timeout_seconds", 601), ("max_output_tokens", 32769)):
        with pytest.raises(ValidationError):
            AgentCreateIn(
                name="越界值",
                default_model_id=1,
                **{
                    field: value,
                },
            )
        with pytest.raises(ValidationError):
            AgentUpdateIn(
                expected_version=1,
                **{
                    field: value,
                },
            )
    with pytest.raises(ValidationError):
        ProviderUpdateIn(timeout_seconds=901)


def test_authenticated_limits_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """安全接口返回部署的业务配置，且不泄露密钥等完整配置。"""
    config = get_config()
    monkeypatch.setattr(config, "ARTIFACT_UPLOAD_MAX_BYTES", 30 * 1024 * 1024)
    monkeypatch.setattr(config, "ATTACHMENT_CONTEXT_MAX_BYTES", 40 * 1024 * 1024)
    monkeypatch.setattr(config, "RUNTIME_RECURSION_LIMIT", 500)
    monkeypatch.setattr(config, "MCP_CALL_TIMEOUT_SECONDS", 300)
    monkeypatch.setattr(config, "AGENT_DEFAULT_MAX_OUTPUT_TOKENS", 8192)

    async def current_admin() -> Admin:
        """只为隔离接口测试提供用户身份，不接触业务数据库。"""
        return Admin(id=1, username="limits-user")

    async def exercise() -> None:
        """检查未认证阻断以及精确的安全响应字段。"""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.get("/api/v1/agents/runtime-limits")).status_code in {401, 403}
            app.dependency_overrides[get_current_admin] = current_admin
            try:
                response = await client.get("/api/v1/agents/runtime-limits")
                assert response.status_code == 200, response.text
                data = response.json()["data"]
                assert data["upload_max_bytes"] == 30 * 1024 * 1024
                assert data["context_max_bytes"] == 40 * 1024 * 1024
                assert "execution_timeout_seconds" not in data
                assert data["recursion_limit"] == 500
                assert data["mcp_call_timeout_seconds"] == 300
                assert data["default_max_output_tokens"] == 8192
                assert set(data) == {
                    "upload_max_bytes",
                    "context_max_bytes",
                    "max_files",
                    "recursion_limit",
                    "mcp_connect_timeout_seconds",
                    "mcp_discovery_timeout_seconds",
                    "mcp_call_timeout_seconds",
                    "script_execution_timeout_seconds",
                    "script_test_timeout_seconds",
                    "default_model_timeout_seconds",
                    "max_model_timeout_seconds",
                    "default_tool_timeout_seconds",
                    "max_tool_timeout_seconds",
                    "default_max_output_tokens",
                    "max_output_tokens",
                }
            finally:
                app.dependency_overrides.pop(get_current_admin, None)

    asyncio.run(exercise())


def test_upload_and_context_use_live_configuration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """非默认的小容量覆盖上传、提取与 worker 累计正文及元数据检查。"""
    monkeypatch.setattr(get_config(), "ARTIFACT_UPLOAD_MAX_BYTES", 1024)
    monkeypatch.setattr(get_config(), "ATTACHMENT_CONTEXT_MAX_BYTES", 1024)
    monkeypatch.setattr(message_attachments, "artifact_root", lambda *_args, **_kwargs: tmp_path)

    async def exercise() -> None:
        first, _ = await save_upload(UploadFile(file=io.BytesIO(b"x" * 600), filename="first.txt"), 1, tmp_path, settings=get_config().to_artifact_settings())
        second, _ = await save_upload(UploadFile(file=io.BytesIO(b"x" * 600), filename="second.txt"), 1, tmp_path, settings=get_config().to_artifact_settings())
        assert "x" * 600 in await message_attachments.build_attachment_context([first], settings=get_config().to_artifact_settings())
        with pytest.raises(message_attachments.AttachmentContextUnavailable):
            await message_attachments.build_attachment_context([first, second], settings=get_config().to_artifact_settings())
        first_context = await message_attachments.build_attachment_context([first], settings=get_config().to_artifact_settings())
        second_context = await message_attachments.build_attachment_context([second], settings=get_config().to_artifact_settings())
        serialized_bytes = len(first_context.encode()) + len(second_context.encode())
        monkeypatch.setattr(get_config(), "ATTACHMENT_CONTEXT_MAX_BYTES", serialized_bytes)
        with pytest.raises(message_attachments.AttachmentContextUnavailable):
            await message_attachments.build_attachment_context([first, second], settings=get_config().to_artifact_settings())
        monkeypatch.setattr(get_config(), "ATTACHMENT_CONTEXT_MAX_BYTES", serialized_bytes + 1)
        ctx_text = await message_attachments.build_attachment_context([first, second], settings=get_config().to_artifact_settings())
        assert len(ctx_text.encode()) == serialized_bytes + 1
        monkeypatch.setattr(get_config(), "ATTACHMENT_CONTEXT_MAX_BYTES", 1024)
        with pytest.raises(ArtifactValidationError):
            await save_upload(UploadFile(file=io.BytesIO(b"x" * 1025), filename="overflow.txt"), 1, tmp_path, settings=get_config().to_artifact_settings())
        assert extract_context_text(b"x" * 1024, "text/plain", max_bytes=get_config().to_artifact_settings().attachment_context_max_bytes) == "x" * 1024
        with pytest.raises(ValueError):
            extract_context_text(b"x" * 1025, "text/plain", max_bytes=get_config().to_artifact_settings().attachment_context_max_bytes)
        independent, _ = await save_upload(
            UploadFile(file=io.BytesIO(b"x" * 1025), filename="override.txt"),
            1,
            tmp_path,
            max_bytes=2048,
            settings=get_config().to_artifact_settings(),
        )
        assert independent.byte_size == 1025

    asyncio.run(exercise())


def test_multipart_limit_follows_upload_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    """配置改变后同步限制声明长度及流式请求，保留 Skill 的独立预算。"""
    monkeypatch.setattr(get_config(), "ARTIFACT_UPLOAD_MAX_BYTES", 1024)
    limit = 5 * 1024 + 1024 * 1024

    async def downstream(scope, receive, send) -> None:
        """读取完整请求后才发送响应，以复验无 Content-Length 的边界。"""
        while True:
            body = await receive()
            if not body.get("more_body"):
                break
        await send(
            {
                "type": "http.response.start",
                "status": 204,
                "headers": [],
            },
        )
        await send(
            {
                "type": "http.response.body",
                "body": b"",
            },
        )

    async def streamed():
        """分块发送超限数据，避免依赖请求声明长度。"""
        yield b"x" * limit
        yield b"x"

    async def exercise() -> None:
        """通过真实 ASGI 中间件检查请求总容量。"""
        middleware = ArtifactUploadLimitMiddleware(downstream)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=middleware), base_url="http://test") as client:
            assert (await client.post("/api/v1/artifacts/uploads", content=b"x" * limit)).status_code == 204
            assert (await client.post("/api/v1/artifacts/uploads", content=b"x" * (limit + 1))).status_code == 413
            assert (await client.post("/api/v1/artifacts/uploads", content=streamed())).status_code == 413
            assert (await client.post("/api/v1/skills/import", content=b"x" * (limit + 1))).status_code == 204

    asyncio.run(exercise())


def test_run_and_orm_defaults_preserve_existing_configuration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """新对象使用配置默认值，已保存 Agent 参数和 Run 快照不被环境变化覆盖。"""
    config = get_config()
    monkeypatch.setattr(config, "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", 300)
    monkeypatch.setattr(config, "AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS", 240)
    monkeypatch.setattr(config, "AGENT_DEFAULT_MAX_OUTPUT_TOKENS", 8192)

    async def exercise() -> None:
        """在临时数据库复核直接 ORM 创建、服务创建及已保存值。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'limits.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="limits-user", password="not-used"))
                agent = AgentConfig(
                    owner_id=1,
                    **AgentCreateIn(name="默认参数", default_model_id=1).model_dump(
                        exclude={"skill_ids", "tool_ids", "mcp_connections", "builtin_capabilities"}
                    ),
                )
                existing = AgentConfig(owner_id=1, name="已存参数", default_model_id=1, max_output_tokens=2048, model_timeout_seconds=60)
                db.add_all([agent, existing])
                await db.flush()
                assert (agent.max_output_tokens, agent.model_timeout_seconds, agent.tool_timeout_seconds) == (8192, 300, 240)
                run = await create_run(db, 1, input_text="默认运行参数", run_settings=config.to_run_runtime_settings())
                assert (run.agent_max_output_tokens, run.model_timeout_seconds, run.tool_timeout_seconds) == (8192, 300, 240)
                snapshot_id, existing_id = run.id, existing.id
            monkeypatch.setattr(config, "AGENT_DEFAULT_MAX_OUTPUT_TOKENS", 16384)
            async with sessions() as db:
                old_run = await db.get(type(run), snapshot_id)
                old_agent = await db.get(AgentConfig, existing_id)
                assert old_run.agent_max_output_tokens == 8192 and old_run.model_timeout_seconds == 300
                assert old_agent.max_output_tokens == 2048 and old_agent.model_timeout_seconds == 60
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_runtime_default_migration_preserves_rows(tmp_path: Path) -> None:
    """从 046 升降级时仅改变列默认值，保留 Agent 参数与 Run 快照。"""
    import os
    import sqlite3
    import subprocess
    import sys

    database = tmp_path / "runtime-default-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(action: str, revision: str) -> None:
        """仅迁移测试数据库，不读取或改写本地业务库。"""
        subprocess.run([sys.executable, "-m", "alembic", action, revision], cwd=root, env=env, capture_output=True, check=True, text=True)

    def seed() -> tuple[int, str]:
        with sqlite3.connect(database) as connection:
            connection.execute(
                "INSERT INTO yp_admin (id, username, password, is_tourist, create_time, update_time, create_timestamp, update_timestamp) "
                "VALUES (1, 'migration-user', 'not-used', 0, '2026-01-01', '2026-01-01', 1, 1)",
            )
            cursor = connection.execute(
                "INSERT INTO yp_agent_config "
                "(owner_id, name, system_prompt, default_model_id, temperature, max_output_tokens, "
                "model_timeout_seconds, tool_timeout_seconds, enabled, version, create_time, update_time, "
                "create_timestamp, update_timestamp) "
                "VALUES (1, '历史配置', '', 1, 1, 2048, 60, 30, 1, 1, '2026-01-01', '2026-01-01', 1, 1)",
            )
            agent_id = int(cursor.lastrowid)
            run_id = "run-default-migration-1"
            connection.execute(
                "INSERT INTO yp_agent_run "
                "(id, owner_id, thread_id, state, version, event_seq, agent_max_output_tokens, "
                "model_timeout_seconds, tool_timeout_seconds, create_time, update_time, "
                "create_timestamp, update_timestamp) "
                "VALUES (?, 1, 'thread-1', 'queued', 0, 1, 3072, 75, 45, '2026-01-01', '2026-01-01', 1, 1)",
                (run_id,),
            )
            return agent_id, run_id

    migrate("upgrade", "048")
    agent_id, run_id = seed()
    migrate("downgrade", "046")
    for action, revision, expected_default in (("upgrade", "048", None), ("downgrade", "046", "'120'"), ("upgrade", "head", None)):
        migrate(action, revision)
        with sqlite3.connect(database) as connection:
            if revision in {"048", "head"}:
                assert connection.execute("SELECT thinking_mode FROM yp_agent_config WHERE id=?", (agent_id,)).fetchone() == ("auto",)
                assert connection.execute("SELECT agent_thinking_mode FROM yp_agent_run WHERE id=?", (run_id,)).fetchone() == ("auto",)
            for table in ("yp_agent_config", "yp_agent_run"):
                columns = connection.execute(f"PRAGMA table_info({table})").fetchall()
                assert {column[4] for column in columns if column[1] in {"model_timeout_seconds", "tool_timeout_seconds"}} == {expected_default}
            assert connection.execute(
                "SELECT max_output_tokens, model_timeout_seconds, tool_timeout_seconds FROM yp_agent_config WHERE id=?",
                (agent_id,),
            ).fetchone() == (2048, 60, 30)
            assert connection.execute(
                "SELECT agent_max_output_tokens, model_timeout_seconds, tool_timeout_seconds FROM yp_agent_run WHERE id=?",
                (run_id,),
            ).fetchone() == (3072, 75, 45)
