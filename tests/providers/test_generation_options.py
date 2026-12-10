# -*- coding: utf-8 -*-
"""验证可空模型时限、可空输出额度与思考模式偏好契约。"""

import app.services.providers.model_adapter as model_adapter
import asyncio
import httpx
import json
import os
import pytest
import sqlite3
import subprocess
import sys
from decimal import Decimal
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from pathlib import Path
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelThinkingMode, ProviderKind
from app.core.enums.run import SessionModelReason
from app.core.security import get_current_admin
from app.core.settings import CONTEXT_OVERHEAD_TOKENS
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.schemas.agent import AgentCreateIn
from app.services.harness.engine import execute_text_run
from app.services.harness.graph import RuntimeRunConfig
from app.services.providers.model_adapter import build_chat_model, thinking_request_options
from app.services.runs.lifecycle import RunConflictError, create_run
from app.services.providers.model_availability import check_model_eligibility
from app.services.worker.dispatcher import resolve_stored_model
from tests.support.ag_ui import submit_agent_run
from tests.support.paths import REPO_ROOT


# ── test_optional_model_timeout ──

"""验证可空模型时限从 HTTP 配置、持久化快照到真实 Worker 的完整语义。"""





def test_optional_model_timeout_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """未配置和空环境变量均不设置平台倒计时，显式正数仍校验部署上限。"""
    monkeypatch.delenv("AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", raising=False)
    assert BaseConfig(_env_file=None).AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS is None
    monkeypatch.setenv("AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", "")
    assert BaseConfig(_env_file=None).AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS is None
    assert BaseConfig(_env_file=None, AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS=60).AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS == 60
    for value in (0, -1):
        with pytest.raises(ValidationError):
            BaseConfig(_env_file=None, AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS=value)
    with pytest.raises(ValidationError, match="不能超过"):
        BaseConfig(_env_file=None, AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS=301, AGENT_MAX_MODEL_TIMEOUT_SECONDS=300)


def test_optional_model_timeout_http_and_run_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """显式清空覆盖非空部署默认值，省略更新保留原值，AG-UI 提交固定空值快照。"""
    monkeypatch.setattr(get_config(), "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", 300)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'optional-timeout.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="optional-timeout-owner", password="unused", role="admin", status=1, is_deleted=0)

        async def session_override():
            async with sessions() as db:
                yield db

        previous = app.dependency_overrides.copy()
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all([
                    actor,
                    ProviderConnection(id=1, name="测试连接", name_key="timeout", kind="openai_compatible", base_url="http://127.0.0.1:9/v1", creator_id=1),
                    ModelCatalog(id=1, provider_id=1, external_id="test-model", display_name="测试模型", verified_capabilities=["text"], creator_id=1),
                ])
            app.dependency_overrides[get_db_session] = session_override
            app.dependency_overrides[get_current_admin] = lambda: actor
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                for supplied, expected in (({}, 300), ({"model_timeout_seconds": None}, None)):
                    response = await client.post("/api/v1/agents", json={"name": "时限测试", "default_model_id": 1, **supplied})
                    assert response.status_code == 201, response.text
                    agent = response.json()["data"]
                    assert agent["model_timeout_seconds"] == expected
                url = f"/api/v1/agents/{agent['id']}"
                for changes, expected in (({"model_timeout_seconds": 60}, 60), ({"description": "保留原时限"}, 60), ({"model_timeout_seconds": None}, None)):
                    response = await client.put(url, json={"expected_version": agent["version"], **changes})
                    assert response.status_code == 200, response.text
                    agent = response.json()["data"]
                    assert agent["model_timeout_seconds"] == expected
                for value in (0, -1, get_config().AGENT_MAX_MODEL_TIMEOUT_SECONDS + 1):
                    response = await client.put(url, json={"expected_version": agent["version"], "model_timeout_seconds": value})
                    assert response.status_code == 400, response.text
                default_agent = (await client.get("/api/v1/agents/default")).json()["data"]
                upd = await client.put(
                    f"/api/v1/agents/{default_agent['id']}",
                    json={"expected_version": 1, "model_timeout_seconds": None},
                )
                assert upd.status_code == 200, upd.text
                response = await client.post("/api/v1/sessions", json={})
                assert response.status_code == 201, response.text
                session_id = response.json()["data"]["id"]
                response = await submit_agent_run(client, f"/api/v1/sessions/{session_id}/runs", json={"input_text": "验证空时限快照"})
                assert response.status_code == 201, response.text
                run_id = response.json()["data"]["id"]
            async with sessions() as db:
                assert (await db.get(AgentConfig, agent["id"])).model_timeout_seconds is None
                assert (await db.get(AgentRun, run_id)).model_timeout_seconds is None
            async with sessions.begin() as db:
                default_run = await create_run(db, 1, input_text="默认时限", run_settings=get_config().to_app_settings().run)
                assert default_run.model_timeout_seconds == get_config().AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS
                empty_run = await create_run(db, 1, input_text="空时限", request_key="optional-timeout", model_timeout_seconds=None)
                assert empty_run.model_timeout_seconds is None
                replay = await create_run(db, 1, input_text="空时限", request_key="optional-timeout", model_timeout_seconds=None)
                assert replay.id == empty_run.id
                with pytest.raises(RunConflictError):
                    await create_run(db, 1, input_text="空时限", request_key="optional-timeout", model_timeout_seconds=60)
        finally:
            app.dependency_overrides.clear()
            app.dependency_overrides.update(previous)
            await engine.dispose()

    asyncio.run(exercise())


class TimeoutProbeModel(FakeMessagesListChatModel):
    """执行真实 Harness 图，仅在模型边界模拟等待和上游超时。"""

    outcome: str

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        if self.outcome == "platform_timeout":
            await asyncio.Event().wait()
        await asyncio.sleep(0.03)
        if self.outcome == "provider_timeout":
            raise httpx.ReadTimeout("private-upstream-timeout")
        return await super()._agenerate(messages, stop=stop, run_manager=run_manager, **kwargs)


@pytest.mark.parametrize("outcome", ["success", "platform_timeout", "provider_timeout"])
def test_worker_respects_nullable_timeout_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    """空快照不被 Worker 当前默认值覆盖，显式平台时限和供应商超时仍各自生效。"""
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="timeout-worker", password="unused"))
                run = await create_run(db, 1, input_text="测试等待", model_timeout_seconds=1 if outcome == "platform_timeout" else None)
            monkeypatch.setattr(get_config(), "AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS", 0.001)
            result = await execute_text_run(
                sessions,
                run.id,
                TimeoutProbeModel(outcome=outcome, responses=[AIMessage(content="完成")]),
                tmp_path / "checkpoints.db",
                timeout_seconds=5,
            )
            expected = {
                "success": ("completed", None),
                "platform_timeout": ("timed_out", "model_execution_timeout"),
                "provider_timeout": ("timed_out", "provider_timeout"),
            }
            assert (result.state, result.failure_code) == expected[outcome]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_optional_model_timeout_migration(tmp_path: Path) -> None:
    """真实迁移保留历史非空配置，可写空值且支持回退后再升级。"""
    database = tmp_path / "migration.db"
    env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)}
    root = REPO_ROOT

    def migrate(*args):
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, capture_output=True, text=True, check=True)

    migrate("upgrade", "059")
    with sqlite3.connect(database) as db:
        db.execute(
            "INSERT INTO yp_agent_config (id,owner_id,name,system_prompt,default_model_id,temperature,"
            "max_output_tokens,model_timeout_seconds,tool_timeout_seconds,enabled,version,create_time,"
            "update_time,create_timestamp,update_timestamp,is_deleted,status) "
            "VALUES (1,1,'保留历史','',1,1,4096,60,30,1,1,'2026-11-19','2026-11-19',1,1,0,1)"
        )
        db.execute(
            "INSERT INTO yp_agent_run (id,owner_id,thread_id,state,version,event_seq,"
            "model_timeout_seconds,tool_timeout_seconds,create_time,update_time,create_timestamp,"
            "update_timestamp,is_deleted,status) "
            "VALUES ('run',1,'thread','completed',1,0,75,30,'2026-11-19','2026-11-19',1,1,0,1)"
        )
    migrate("upgrade", "060")
    with sqlite3.connect(database) as db:
        for name, expected in (("yp_agent_config", 60), ("yp_agent_run", 75)):
            assert db.execute(f"SELECT model_timeout_seconds FROM {name}").fetchone() == (expected,)
            column = next(row for row in db.execute(f"PRAGMA table_info({name})") if row[1] == "model_timeout_seconds")
            assert column[3] == 0 and column[4] is None
            db.execute(f"UPDATE {name} SET model_timeout_seconds=NULL")
    migrate("downgrade", "059")
    with sqlite3.connect(database) as db:
        for name in ("yp_agent_config", "yp_agent_run"):
            assert db.execute(f"SELECT model_timeout_seconds FROM {name}").fetchone() == (120,)
    migrate("upgrade", "head")
    migrate("check")


# ── test_optional_output_tokens ──

"""验证输出额度可空、运行快照和 SDK 实际请求的一致性。"""






def test_optional_output_agent_http_and_snapshot(tmp_path: Path) -> None:
    """通过正式路由验证创建省略、显式空值、修改清空、快照及幂等提交。"""

    async def exercise() -> None:
        """隔离数据库和认证依赖，保留真实接口校验与持久化逻辑。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'optional-output.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="optional-output-owner", password="unused", role="admin", status=1, is_deleted=0)

        async def session_override():
            """为每个 HTTP 请求提供独立事务会话。"""
            async with sessions() as db:
                yield db

        previous_overrides = app.dependency_overrides.copy()
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
                db.add(
                    ProviderConnection(
                        id=1,
                        name="本地兼容供应商",
                        name_key="optional-output",
                        kind=ProviderKind.OPENAI_COMPATIBLE,
                        base_url="http://127.0.0.1:9/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="local-model",
                        display_name="本地测试模型",
                        verified_capabilities=[ModelCapability.TEXT],
                        context_window=65536,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
            app.dependency_overrides[get_db_session] = session_override
            app.dependency_overrides[get_current_admin] = lambda: actor
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                default = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "保留创建默认值",
                        "default_model_id": 1,
                    },
                )
                assert default.status_code == 201, default.text
                assert default.json()["data"]["max_output_tokens"] == get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS
                created = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "供应商决定额度",
                        "default_model_id": 1,
                        "max_output_tokens": None,
                    },
                )
                assert created.status_code == 201, created.text
                agent = created.json()["data"]
                assert agent["max_output_tokens"] is None
                agent_url = f"/api/v1/agents/{agent['id']}"
                for change, expected in (
                    (
                        {
                            "description": "保留空值",
                        },
                        None,
                    ),
                    (
                        {
                            "max_output_tokens": 2048,
                        },
                        2048,
                    ),
                    (
                        {
                            "max_output_tokens": None,
                        },
                        None,
                    ),
                ):
                    updated = await client.put(
                        agent_url,
                        json={
                            "expected_version": agent["version"],
                            **change,
                        },
                    )
                    assert updated.status_code == 200, updated.text
                    agent = updated.json()["data"]
                    assert agent["max_output_tokens"] == expected
                default_agent = (await client.get("/api/v1/agents/default")).json()["data"]
                upd = await client.put(
                    f"/api/v1/agents/{default_agent['id']}",
                    json={"expected_version": 1, "max_output_tokens": None},
                )
                assert upd.status_code == 200, upd.text
                session = await client.post("/api/v1/sessions", json={})
                assert session.status_code == 201, session.text
                session_id = session.json()["data"]["id"]
                payload = {
                    "input_text": "检查可空额度",
                    "request_key": str(uuid4()),
                    "expected_session_version": 1,
                }
                submitted = await submit_agent_run(client, f"/api/v1/sessions/{session_id}/runs", json=payload)
                assert submitted.status_code == 201, submitted.text
                run_id = submitted.json()["data"]["id"]
                retry = await submit_agent_run(client, f"/api/v1/sessions/{session_id}/runs", json=payload)
                assert retry.status_code == 201 and retry.json()["data"]["id"] == run_id
                async with sessions() as db:
                    saved = await db.get(AgentConfig, agent["id"])
                    run = await db.get(AgentRun, run_id)
                    assert saved.max_output_tokens is None and run.agent_max_output_tokens is None
                    resolved = await resolve_stored_model(db, run)
                    assert resolved.max_tokens is None
                    await resolved.async_client._client.close()
                blocked = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "无效额度",
                        "default_model_id": 1,
                        "max_output_tokens": 0,
                    },
                )
                assert blocked.status_code == 400
        finally:
            app.dependency_overrides.clear()
            app.dependency_overrides.update(previous_overrides)
            await engine.dispose()

    asyncio.run(exercise())


def test_output_snapshot_distinguishes_omission_and_null(tmp_path: Path) -> None:
    """内部提交省略额度沿用平台默认值，显式空值持久化且参与幂等冲突判断。"""

    async def exercise() -> None:
        """独立事务核对运行快照与原有默认值兼容性。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'output-snapshot.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                default = await create_run(db, 1, input_text="默认额度")
                assert default.agent_max_output_tokens == get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS
                uncapped = await create_run(db, 1, input_text="供应商额度", agent_max_output_tokens=None, request_key="optional-null")
                assert uncapped.agent_max_output_tokens is None
                again = await create_run(db, 1, input_text="供应商额度", agent_max_output_tokens=None, request_key="optional-null")
                assert again.id == uncapped.id
                with pytest.raises(RunConflictError):
                    await create_run(db, 1, input_text="供应商额度", request_key="optional-null")
                with pytest.raises(ValueError, match="快照"):
                    await create_run(
                        db,
                        1,
                        session_id=str(uuid4()),
                        agent_id=1,
                        thread_id=str(uuid4()),
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_temperature=Decimal("1"),
                    )
            async with sessions() as db:
                saved = await db.get(AgentRun, uncapped.id)
                assert saved.agent_max_output_tokens is None
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize("kind", [ProviderKind.OPENAI_COMPATIBLE, ProviderKind.OPENAI, ProviderKind.OLLAMA, ProviderKind.AZURE_OPENAI])
@pytest.mark.parametrize("limit", [None, 256])
def test_optional_output_wire_payload(monkeypatch: pytest.MonkeyPatch, kind: ProviderKind, limit: int | None) -> None:
    """保留真实 LangChain 与 SDK，验证空值不产生任何输出额度请求参数。"""

    async def exercise() -> None:
        """仅替换 HTTP 传输并核对最终序列化的请求体。"""
        monkeypatch.setattr(model_adapter, "decrypt_credentials", lambda _: ("test-key", {}))
        provider = ProviderConnection(
            id=1,
            kind=kind,
            base_url="https://local.example/v1",
            api_version="2024-10-21",
            timeout_seconds=5,
            status=1,
            is_deleted=0,
        )
        catalog = ModelCatalog(id=1, provider_id=1, external_id="compatible-model", status=1, is_deleted=0)
        requests = []

        def respond(request: httpx.Request) -> httpx.Response:
            """以正常完成响应检查 HTTP 请求体中的空值是否真正被省略。"""
            payload = json.loads(request.content)
            requests.append(payload)
            for key in ("max_tokens", "max_completion_tokens", "max_output_tokens"):
                if limit is None:
                    assert key not in payload
            if limit is not None:
                assert payload.get("max_completion_tokens", payload.get("max_tokens")) == limit
            return httpx.Response(
                200,
                json={
                    "id": "local-output-test",
                    "model": "compatible-model",
                    "choices": [
                        {
                            "index": 0,
                            "finish_reason": "stop",
                            "message": {
                                "role": "assistant",
                                "content": "OK",
                            },
                        },
                    ],
                    "usage": {
                        "prompt_tokens": 8,
                        "completion_tokens": 2,
                        "total_tokens": 10,
                    },
                },
            )

        constructor_name = "AzureChatOpenAI" if kind == ProviderKind.AZURE_OPENAI else "ChatOpenAI"
        constructor = getattr(model_adapter, constructor_name)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:

            def configured_client(**kwargs):
                """保留真实 SDK 构造，只注入隔离 HTTP 客户端。"""
                return constructor(http_async_client=client, **kwargs)

            monkeypatch.setattr(model_adapter, constructor_name, configured_client)
            model = build_chat_model(catalog, provider, max_output_tokens=limit)
            result = await model.ainvoke("请回复 OK")
            assert result.text == "OK" and len(requests) == 1

    asyncio.run(exercise())


def test_provider_required_limit_and_input_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """必须指定额度的供应商拒绝空值，空额度只预留上下文而不向供应商增加输出上限。"""
    monkeypatch.setattr(model_adapter, "decrypt_credentials", lambda _: ("test-key", {}))
    provider = ProviderConnection(id=1, kind=ProviderKind.ANTHROPIC, base_url="https://local.example/v1", status=1, is_deleted=0)
    catalog = ModelCatalog(id=1, provider_id=1, external_id="claude-test", verified_capabilities=[ModelCapability.TEXT], status=1, is_deleted=0)
    with pytest.raises(CustomException, match="Anthropic"):
        build_chat_model(catalog, provider, max_output_tokens=None)
    agent = AgentConfig(max_output_tokens=None)
    issue = check_model_eligibility(
        catalog,
        provider,
        max_output_tokens=agent.max_output_tokens,
        thinking_mode=agent.thinking_mode,
        requires_tools=False,
    )
    assert issue[0] == SessionModelReason.OUTPUT and "Anthropic" in issue[1]
    configured = build_chat_model(catalog, provider, max_output_tokens=256)
    assert configured.max_tokens == 256
    probe = build_chat_model(catalog, provider)
    assert probe.max_tokens == 1024
    config = RuntimeRunConfig(run_id="run", owner_id=1, thread_id="thread", model_id=1, tool_names=(), context_window=65536, max_output_tokens=None)
    assert config.input_budget() == 65536 - 16384 - CONTEXT_OVERHEAD_TOKENS
    assert AgentCreateIn(name="保留默认", default_model_id=1).max_output_tokens == get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS


def test_optional_output_migration(tmp_path: Path) -> None:
    """验证已有整数额度不被改写，空值可写入，回退及重升后结构一致。"""
    database = tmp_path / "output-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(action: str, revision: str) -> None:
        """仅迁移独立测试库，不访问本地真实业务数据。"""
        subprocess.run([sys.executable, "-m", "alembic", action, revision], cwd=root, env=env, capture_output=True, check=True, text=True)

    migrate("upgrade", "048")
    with sqlite3.connect(database) as connection:
        connection.execute(
            """INSERT INTO yp_agent_config
            (id, owner_id, name, system_prompt, default_model_id, temperature, max_output_tokens, model_timeout_seconds, tool_timeout_seconds,
             version, enabled, status, is_deleted, create_time, update_time, create_timestamp, update_timestamp)
            VALUES (1, 1, '历史智能体', '', 1, 1, 16384, 120, 120, 1, 1, 1, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 0, 0)""",
        )
    migrate("upgrade", "049")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT max_output_tokens FROM yp_agent_config WHERE id=1").fetchone() == (16384,)
        connection.execute("UPDATE yp_agent_config SET max_output_tokens=NULL WHERE id=1")
    migrate("downgrade", "048")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT max_output_tokens FROM yp_agent_config WHERE id=1").fetchone() == (4096,)
    migrate("upgrade", "head")
    subprocess.run([sys.executable, "-m", "alembic", "check"], cwd=root, env=env, capture_output=True, check=True, text=True)


def test_uncapped_output_still_reserves_complete_request_headroom() -> None:
    """未指定供应商输出额度时，系统指令和工具仍计入预留输出后的完整输入边界。"""
    from langchain_core.exceptions import ContextOverflowError
    from langchain_core.messages import HumanMessage, SystemMessage
    from app.services.harness.context import count_context_tokens, prepare_step_context

    async def exercise() -> None:
        """构造能装入原始窗口但挤占输出空间的不可压缩单条请求。"""
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            config = RuntimeRunConfig("reserve-run", 1, "reserve-thread", 1, (), context_window=8192)
            request_budget = config.request_input_budget()
            assert request_budget is not None
            messages = [HumanMessage(content="facts " * 1000)]
            system_text = "rules " * 3600
            count = count_context_tokens([SystemMessage(content=system_text), *messages])
            assert request_budget < count < 8192
            with pytest.raises(ContextOverflowError):
                await prepare_step_context(
                    {"messages": messages},
                    system_prompt_text=system_text,
                    context_window=config.context_window,
                    max_output_tokens=config.max_output_tokens,
                    request_input_budget=request_budget,
                    compaction_input_budget=config.compaction_input_budget(),
                    compaction_trigger_tokens=100000,
                    sessions=sessions,
                    run_id=config.run_id,
                    all_tools=[],
                    deferred_tools={},
                    tool_specs={},
                    allowed_names=frozenset(),
                    summarizer=None,
                    budget_observer=None,
                )
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_thinking_mode ──

@pytest.mark.parametrize("kind", [kind for kind in ProviderKind if kind != ProviderKind.OPENAI_COMPATIBLE])
def test_unsupported_thinking_protocol_is_rejected(kind: ProviderKind) -> None:
    """不向未实现本次扩展协议的供应商静默发送或忽略思考开关。"""
    assert thinking_request_options(kind, ModelThinkingMode.AUTO) == {}
    for mode in (ModelThinkingMode.ENABLED, ModelThinkingMode.DISABLED):
        with pytest.raises(CustomException) as error:
            thinking_request_options(kind, mode)
        assert error.value.status_code == 409


def test_thinking_mode_api_snapshot_and_compatibility(tmp_path: Path) -> None:
    """通过正式路由验证创建、修改、模型选择、快照与幂等，不调用真实模型。"""

    async def exercise() -> None:
        """使用隔离库复验客户端配置到排队任务的完整写入契约。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'thinking.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def database():
            """向 API 提供独立测试事务。"""
            async with sessions() as db:
                yield db

        async def current_admin() -> Admin:
            """复用已认证测试身份，避免依赖真实令牌与登录状态。"""
            return Admin(id=1, role="admin", status=1, is_deleted=0)

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="thinking-user", password="not-used", role="admin"))
                for identifier, kind in ((1, "openai_compatible"), (2, "ollama")):
                    db.add(
                        ProviderConnection(
                            id=identifier,
                            name=kind,
                            name_key=kind,
                            kind=kind,
                            base_url="https://example.invalid/v1",
                            creator_id=1,
                        ),
                    )
                    db.add(
                        ModelCatalog(
                            id=identifier,
                            provider_id=identifier,
                            external_id=f"model-{identifier}",
                            display_name=f"模型 {identifier}",
                            verified_capabilities=["text", "tools"],
                            context_window=32768,
                            creator_id=1,
                        ),
                    )
            app.dependency_overrides[get_db_session] = database
            app.dependency_overrides[get_current_admin] = current_admin
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                denied = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "不支持的开关",
                        "default_model_id": 2,
                        "thinking_mode": "disabled",
                    },
                )
                assert denied.status_code == 409, denied.text
                created = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "兼容审查助手",
                        "default_model_id": 1,
                        "thinking_mode": "disabled",
                    },
                )
                assert created.status_code == 201, created.text
                agent = created.json()["data"]
                assert agent["thinking_mode"] == "disabled" and agent["version"] == 1
                agent_id = agent["id"]
                assert (
                    await client.put(
                        f"/api/v1/agents/{agent_id}",
                        json={
                            "expected_version": 1,
                            "thinking_mode": None,
                        },
                    )
                ).status_code == 400
                assert (
                    await client.put(
                        f"/api/v1/agents/{agent_id}",
                        json={
                            "expected_version": 1,
                            "default_model_id": 2,
                        },
                    )
                ).status_code == 409
                default_agent = (await client.get("/api/v1/agents/default")).json()["data"]
                upd_default = await client.put(
                    f"/api/v1/agents/{default_agent['id']}",
                    json={"expected_version": 1, "default_model_id": 1, "thinking_mode": "disabled"},
                )
                assert upd_default.status_code == 200, upd_default.text
                session = await client.post("/api/v1/sessions", json={})
                assert session.status_code == 201, session.text
                base = f"/api/v1/sessions/{session.json()['data']['id']}"
                options = await client.get(f"{base}/models")
                assert options.status_code == 200, options.text
                async with sessions() as db:
                    loaded_agent = await db.get(AgentConfig, agent_id)
                    issue = check_model_eligibility(
                        await db.get(ModelCatalog, 2),
                        await db.get(ProviderConnection, 2),
                        max_output_tokens=loaded_agent.max_output_tokens,
                        thinking_mode=loaded_agent.thinking_mode,
                        requires_tools=False,
                    )
                    assert issue is not None and issue[0] == SessionModelReason.THINKING
                submitted = await submit_agent_run(
                    client,
                    f"{base}/runs",
                    json={
                        "input_text": "请开始审核",
                        "request_key": "thinking-snapshot",
                    },
                )
                assert submitted.status_code == 201, submitted.text
                run = submitted.json()["data"]
                assert run["agent_thinking_mode"] == "disabled"
                changed = await client.put(
                    f"/api/v1/agents/{agent_id}",
                    json={
                        "expected_version": 1,
                        "thinking_mode": "auto",
                    },
                )
                assert changed.status_code == 200, changed.text
                replay = await submit_agent_run(
                    client,
                    f"{base}/runs",
                    json={
                        "input_text": "请开始审核",
                        "request_key": "thinking-snapshot",
                    },
                )
                assert replay.status_code == 201, replay.text
                assert replay.json()["data"]["id"] == run["id"]
                assert replay.json()["data"]["agent_thinking_mode"] == "disabled"
                # Standalone model submission is gone; thinking is fixed by the authorized Agent snapshot.
                assert (
                    await client.post(
                        "/api/v1/runs",
                        json={
                            "model_id": 1,
                            "input_text": "不能绕过 Agent",
                        },
                    )
                ).status_code == 404
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            app.dependency_overrides.pop(get_current_admin, None)
            await engine.dispose()

    asyncio.run(exercise())
