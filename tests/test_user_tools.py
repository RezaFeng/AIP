# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 14:52:58
# @Author  : yangyuexiong
# @File    : test_user_tools.py

"""验证用户 Tool 的权限、版本快照及不依赖 Skill 的对话调用。"""

import asyncio
import hashlib
import json
import shutil
import subprocess
from contextlib import asynccontextmanager
from datetime import timedelta
from math import ceil
from pathlib import Path
import socket
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from loguru import logger
from pydantic import SecretStr
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.run import RunCallFailure
from app.core.password import hash_password
from app.core.middleware import _mask_fields
from app.db import redis_client
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.agent import AgentShare
from app.models.artifact import Artifact
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.skill import AgentSkill, Skill, SkillVersion
from app.models.tool import AgentTool, RunTool, ToolInvocation, UserTool, UserToolVersion
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, create_run, fail_run
import app.services.mcp.client as mcp_client
from app.services.sandbox.script_runner import SandboxConfigurationError, run_script
from app.services.skills.package_runtime import snapshot_run_skills
from app.services.skills.service import validate_package
from app.services.tools.definitions import (
    model_tool_name,
    skill_tool_catalog,
    tool_name_aliases,
    validate_tool_definition,
)
from app.services.tools.user_tools import snapshot_run_tools
from app.services.tools.assembly import make_worker_tool_resolver


class ToolModel(FakeMessagesListChatModel):
    """允许真实 Harness 图绑定脚本 Tool 的假模型。"""

    tool_messages: list[ToolMessage] = []

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        """记录实际提供给模型的工具内容。"""
        self.tool_messages.extend(message for message in messages if isinstance(message, ToolMessage))
        response = self.responses[self.i]
        if isinstance(response, AIMessage) and response.tool_calls and response.tool_calls[0]["id"] == "read-script-result":
            result = json.loads(next(message.content for message in self.tool_messages if message.tool_call_id == "call-double"))
            response.tool_calls[0]["args"] = {
                "artifact_id": result.get("artifact_id", "missing"),
            }
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """使用预先设置的调用序列。"""
        return self


def _schema() -> dict:
    """生成仅接受一个整数的工具输入结构。"""
    return {
        "type": "object",
        "properties": {
            "value": {
                "type": "integer",
            },
        },
        "required": ["value"],
        "additionalProperties": False,
    }


def test_tool_schema_error_distinguishes_output_example_from_size_limit() -> None:
    """将返回结果误填为输入结构时，提示类型错误而非误报容量超限。"""
    fields = {
        "input_schema": {
            "iso8601": "2026-11-02T14:30:00.123456+08:00",
            "timestamp": 1793601000,
            "weekday_cn": "星期一",
        },
    }
    with pytest.raises(ValueError, match="不能提交示例参数或返回结果"):
        validate_tool_definition("script", "current_time", fields)
    fields["input_schema"] = {
        "type": "object",
        "properties": {
            "large": {
                "type": "string",
                "description": "x" * (16 * 1024),
            },
        },
    }
    with pytest.raises(ValueError, match="不能超过 16 KiB"):
        validate_tool_definition("script", "current_time", fields)


def test_tool_request_logging_masks_credentials_and_source() -> None:
    """HTTP 日志不得暴露 MCP Bearer 凭据或用户脚本源码。"""
    assert _mask_fields(
        {
            "mcp_bearer_token": "secret-token",
            "source_code": "print('secret')",
        },
        set(),
    ) == {
        "mcp_bearer_token": "***",
        "source_code": "***",
    }


def test_private_public_tool_and_agent_binding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """跨用户只能选公开 Tool，且创建 Agent 可不关联 Skill。"""

    async def exercise() -> None:
        """在隔离库中调用 Tool 与 Agent 的公开接口。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'tool-api.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="tool-a", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        Admin(id=2, username="tool-b", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=3,
                            name="test-provider",
                            name_key="test-provider",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=5,
                            provider_id=3,
                            external_id="test-tool-model",
                            display_name="Tool Model",
                            capabilities=["text", "tools"],
                            verified_capabilities=["text", "tools"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ],
                )

            async def session_override():
                """让 HTTP 请求使用隔离业务库。"""
                async with sessions() as db:
                    yield db

            app.dependency_overrides[get_db_session] = session_override
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                    async def auth(username: str) -> dict[str, str]:
                        """登录测试用户并取回 Bearer 头。"""
                        response = await client.post(
                            "/api/v1/auth/login",
                            json={
                                "identifier": username,
                                "password": "StrongPassword123",
                            },
                        )
                        return {
                            "Authorization": f"Bearer {response.json()['data']['access_token']}",
                        }

                    owner, other = await auth("tool-a"), await auth("tool-b")
                    payload = {
                        "name": "double_value",
                        "description": "将输入整数乘以二",
                        "kind": "script",
                        "input_schema": _schema(),
                        "script_language": "python",
                        "source_code": "import json, sys\nargs = json.load(sys.stdin)\nprint(json.dumps({'result': args['value'] * 2}))\n",
                    }
                    created = await client.post("/api/v1/tools", headers=owner, json=payload)
                    assert created.status_code == 201, created.text
                    tool_id = created.json()["data"]["id"]
                    assert created.json()["data"]["verified"] is False
                    assert created.json()["data"]["enabled"] is False
                    assert (
                        await client.post(
                            "/api/v1/tools",
                            headers=owner,
                            json={
                                **payload,
                                "visibility": "public",
                            },
                        )
                    ).status_code == 409
                    assert (
                        await client.post(
                            "/api/v1/agents",
                            headers=owner,
                            json={
                                "name": "Unverified Tool",
                                "default_model_id": 5,
                                "tool_ids": [tool_id],
                            },
                        )
                    ).status_code == 404
                    assert (await client.get(f"/api/v1/tools/{tool_id}", headers=other)).status_code == 404
                    catalog = (await client.get("/api/v1/tools/catalog", headers=other)).json()["data"]
                    assert catalog["builtin"] and catalog["user_tools"] == []

                    async def missing_dependency(*args, **kwargs):
                        """模拟镜像未预装依赖，不公开脚本源码或错误输出。"""
                        raise SandboxConfigurationError("沙箱镜像缺少依赖 example_lib，请联系维护者构建预装依赖的镜像")

                    with monkeypatch.context() as patch:
                        patch.setattr("app.services.tools.user_tools.run_script", missing_dependency)
                        failed = await client.post(
                            f"/api/v1/tools/{tool_id}/test",
                            headers=owner,
                            json={
                                "arguments": {
                                    "value": 21,
                                },
                            },
                        )
                        assert failed.status_code == 400
                        assert "沙箱镜像缺少依赖 example_lib" in failed.text
                        unchanged = (await client.get(f"/api/v1/tools/{tool_id}", headers=owner)).json()["data"]
                        assert unchanged["verified"] is False and unchanged["enabled"] is False
                    tested = await client.post(
                        f"/api/v1/tools/{tool_id}/test",
                        headers=owner,
                        json={
                            "arguments": {
                                "value": 21,
                            },
                        },
                    )
                    assert tested.status_code == 200, tested.text
                    published = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        headers=owner,
                        json={
                            "expected_version": 1,
                            "visibility": "public",
                        },
                    )
                    assert published.status_code == 200, published.text
                    detail = (await client.get(f"/api/v1/tools/{tool_id}", headers=other)).json()["data"]
                    assert "source_code" not in detail and "mcp_url" not in detail
                    assert detail["model_name"] == f"user_tool_{tool_id}_double_value"
                    assert (
                        await client.put(
                            f"/api/v1/tools/{tool_id}",
                            headers=other,
                            json={
                                "expected_version": 2,
                            },
                        )
                    ).status_code == 404
                    agent = await client.post(
                        "/api/v1/agents",
                        headers=other,
                        json={
                            "name": "Only Tool",
                            "default_model_id": 5,
                            "skill_ids": [],
                            "tool_ids": [tool_id],
                        },
                    )
                    assert agent.status_code == 201, agent.text
                    assert agent.json()["data"]["tool_ids"] == [tool_id]
                    assert agent.json()["data"]["skill_ids"] == []
                    async with sessions.begin() as db:
                        audit_run = await create_run(db, 2, input_text="audit")
                        db.add(
                            ToolInvocation(
                                run_id=audit_run.id,
                                call_id="call-audit",
                                tool_id=tool_id,
                                tool_version=2,
                                state="completed",
                                arguments_hash="a" * 64,
                                is_deleted=0,
                                status=1,
                            ),
                        )
                    calls_response = await client.get(f"/api/v1/tools/runs/{audit_run.id}/calls", headers=other)
                    assert calls_response.status_code == 200
                    assert calls_response.json()["data"][0]["state"] == "completed"
                    assert isinstance(calls_response.json()["data"][0]["create_time"], str)
                    assert (await client.get(f"/api/v1/tools/runs/{audit_run.id}/calls", headers=owner)).status_code == 404
                    # 超过旧的 16 个上限仍可创建、编辑，且 Run 不截断工具快照。
                    async with sessions.begin() as db:
                        tool_ids = []
                        for index in range(20):
                            item = UserTool(owner_id=2, name=f"bulk_tool_{index}", description="批量绑定工具", kind="script", visibility="private")
                            db.add(item)
                            await db.flush()
                            db.add(
                                UserToolVersion(
                                    tool_id=item.id,
                                    version=1,
                                    content_hash="b" * 64,
                                    input_schema=_schema(),
                                    effect="read",
                                    requires_approval=False,
                                    verified=True,
                                    environment_image="sha256:" + "a" * 64,
                                    source_code="print('{}')",
                                )
                            )
                            tool_ids.append(item.id)
                    bulk = await client.post("/api/v1/agents", headers=other, json={"name": "Many Tools", "default_model_id": 5, "tool_ids": tool_ids})
                    assert bulk.status_code == 201, bulk.text
                    assert set(bulk.json()["data"]["tool_ids"]) == set(tool_ids)
                    agent_id = agent.json()["data"]["id"]
                    updated = await client.put(
                        f"/api/v1/agents/{agent_id}", headers=other, json={"expected_version": agent.json()["data"]["version"], "tool_ids": tool_ids}
                    )
                    assert updated.status_code == 200, updated.text
                    assert set(updated.json()["data"]["tool_ids"]) == set(tool_ids)
                    repeated = await client.put(
                        f"/api/v1/agents/{agent_id}",
                        headers=other,
                        json={"expected_version": updated.json()["data"]["version"], "tool_ids": [*tool_ids, tool_ids[0]]},
                    )
                    assert repeated.status_code == 400, repeated.text
                    async with sessions.begin() as db:
                        bulk_run = await create_run(db, 2, agent_id=agent_id, model_id=5, input_text="检查完整工具列表")
                        await snapshot_run_tools(db, bulk_run.id, agent_id, 2)
                        bulk_run = await claim_run(db, bulk_run.id)
                    async with sessions() as db:
                        snapshots = (await db.scalars(select(RunTool).where(RunTool.run_id == bulk_run.id))).all()
                        assert {row.tool_id for row in snapshots} == set(tool_ids)
                        resolved = (await make_worker_tool_resolver(sessions)(db, bulk_run)).tools
                        assert {tool.name for tool in resolved if tool.name.startswith("user_tool_")} == {
                            f"user_tool_{item_id}_bulk_tool_{index}" for index, item_id in enumerate(tool_ids)
                        }
                    changed = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        headers=owner,
                        json={
                            "expected_version": 2,
                            "source_code": "import json, sys\na = json.load(sys.stdin)\nprint(json.dumps({'result': a['value'] * 3}))\n",
                        },
                    )
                    assert changed.status_code == 200, changed.text
                    assert changed.json()["data"]["verified"] is False
                    assert changed.json()["data"]["enabled"] is False
                    assert changed.json()["data"]["visibility"] == "private"
                    async with sessions() as db:
                        selected = await db.scalar(select(UserTool).where(UserTool.id == tool_id))
                        assert selected.visibility == "private"
            finally:
                app.dependency_overrides.pop(get_db_session, None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_script_sandbox_blocks_network_and_times_out() -> None:
    """真实容器不得连网，超时脚本必须终止。"""

    async def exercise() -> None:
        """分别检查网络隔离和运行时限。"""
        with pytest.raises(ValueError, match="输入超过"):
            await run_script(
                "python",
                "print('{}')",
                {
                    "data": "x" * (64 * 1024),
                },
                10,
            )
        result = await run_script("python", "import httpx, json\nprint(json.dumps({'httpx': httpx.__version__}))", {}, 10)
        assert json.loads(result)["httpx"] == "0.28.1"
        with pytest.raises(ValueError, match="沙箱镜像缺少依赖 yp_missing_dependency"):
            await run_script("python", "import yp_missing_dependency", {}, 10)
        with pytest.raises(ValueError, match="脚本执行失败"):
            await run_script("python", "import httpx\nhttpx.get('https://example.com', timeout=1)\n", {}, 10)
        with pytest.raises(ValueError, match="脚本执行失败"):
            await run_script("python", "import socket\nsocket.create_connection(('1.1.1.1', 80), timeout=1)\n", {}, 10)
        with pytest.raises(TimeoutError):
            await run_script("python", "while True: pass\n", {}, 1)

    asyncio.run(exercise())


def test_terminal_run_marks_unfinished_tool_call_unknown(tmp_path: Path) -> None:
    """执行器失败时未完成的 Tool 调用保留未知状态，避免误判为成功。"""

    async def exercise() -> None:
        """在隔离库创建运行、调用审计，再将运行置为失败。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'tool-audit.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="check")
            async with sessions.begin() as db:
                claimed = await claim_run(db, run.id)
                db.add(
                    ToolInvocation(
                        run_id=run.id,
                        call_id="unfinished",
                        tool_id=3,
                        tool_version=1,
                        state="running",
                        arguments_hash="a" * 64,
                        is_deleted=0,
                        status=1,
                    ),
                )
            async with sessions.begin() as db:
                await fail_run(db, run.id, claimed.lease_token, "runtime_error")
            async with sessions() as db:
                invocation = await db.scalar(select(ToolInvocation).where(ToolInvocation.call_id == "unfinished"))
                assert invocation.state == "unknown"
                assert invocation.failure_code == "run_terminated"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "use_skill,short_name,result_case",
    [(False, False, "small"), (False, True, "small"), (True, True, "small"), (False, False, "stored"), (False, False, "retention"), (False, False, "capture")],
)
def test_script_tool_runs_without_skill(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_skill: bool, short_name: bool, result_case: str) -> None:
    """Agent 只关联 Tool 时，模型可在真实沙箱中调用并留下脱敏记录。"""

    async def exercise() -> None:
        """运行真实图、Docker 沙箱和隔离数据库。"""
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        measure_reuse = (use_skill, short_name, result_case) == (False, False, "small")
        metric_logs = []
        metric_sink = None
        if measure_reuse:
            metric_sink = logger.add(
                metric_logs.append,
                filter=lambda record: record["name"] == "app.services.tools.execution" and "tool_execution_metric" in record["message"],
            )
        if result_case == "retention":
            monkeypatch.setattr(get_config(), "SCRIPT_RESULT_MAX_BYTES", 16 * 1024)
        elif result_case == "capture":
            monkeypatch.setattr(get_config(), "SCRIPT_RESULT_MAX_BYTES", 128 * 1024)
        repeats = 10000 if result_case == "capture" else 5000
        expected = {
            "result": "中文😀" * repeats if result_case != "small" else 42,
        }
        expression = f"'中文😀' * {repeats}" if result_case != "small" else "a['value'] * 2"
        shared = result_case == "stored"
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'tool-run.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="tool-owner", password="unused", role="user", status=1, is_deleted=0),
                        AgentConfig(
                            id=3,
                            owner_id=2 if shared else 1,
                            name="Tool Agent",
                            default_model_id=1,
                            enabled=True,
                            version=1,
                            status=1,
                            is_deleted=0,
                        ),
                        UserTool(
                            id=4,
                            owner_id=2 if shared else 1,
                            name="double_value",
                            description="将整数乘二",
                            kind="script",
                            visibility="public" if shared else "private",
                            enabled=True,
                            current_version=1,
                            status=1,
                            is_deleted=0,
                        ),
                        UserToolVersion(
                            tool_id=4,
                            version=1,
                            content_hash="a" * 64,
                            input_schema=_schema(),
                            effect="read",
                            requires_approval=False,
                            verified=True,
                            script_language="python",
                            source_code=f"import json, sys\na = json.load(sys.stdin)\nprint(json.dumps({{'result': {expression}}}, ensure_ascii=False))\n",
                            environment_image=get_config().SCRIPT_SANDBOX_IMAGE,
                            status=1,
                            is_deleted=0,
                        ),
                        AgentTool(agent_id=3, tool_id=4, tool_version=1, status=1, is_deleted=0),
                    ],
                )
                if shared:
                    db.add(Admin(id=2, username="share-owner", password="unused", role="user", status=1, is_deleted=0))
                    db.add(AgentShare(agent_id=3, user_id=1, status=1, is_deleted=0))
                if use_skill:
                    files = {
                        "SKILL.md": "---\nname: double-number\ndescription: 将整数翻倍\n---\n调用 double_value.py 获取结果。",
                    }
                    name, description, manifest, digest = validate_package(files)
                    db.add(
                        Skill(
                            id=2,
                            owner_id=1,
                            name=name,
                            description=description,
                            category="数学",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                            status=1,
                            is_deleted=0,
                        ),
                    )
                    db.add(SkillVersion(skill_id=2, version=1, content_hash=digest, files=files, manifest=manifest, status=1, is_deleted=0))
                    db.add(AgentSkill(agent_id=3, skill_id=2, skill_version=1, status=1, is_deleted=0))
                await db.flush()
                run = await create_run(db, 1, agent_id=3, input_text="double 21")
                await snapshot_run_tools(db, run.id, 3, 1)
                if use_skill:
                    await snapshot_run_skills(db, run.id, 3, 1)
            model_name = model_tool_name(UserTool(id=4, name="double_value"))
            model = ToolModel(
                responses=[
                    *(
                        [
                            AIMessage(
                                content="",
                                tool_calls=[
                                    {
                                        "name": "read_file",
                                        "args": {
                                            "file_path": "/skills/double-number/SKILL.md",
                                        },
                                        "id": "call-read-skill",
                                    },
                                ],
                            ),
                        ]
                        if use_skill
                        else []
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "double_value" if short_name else model_name,
                                "args": {
                                    "value": 21,
                                },
                                "id": "call-double",
                            },
                        ],
                    ),
                    *(
                        [
                            AIMessage(
                                content="",
                                tool_calls=[
                                    {
                                        "name": model_name,
                                        "args": {
                                            "value": 21,
                                        },
                                        "id": "call-double-again",
                                    },
                                ],
                            )
                        ]
                        if measure_reuse
                        else []
                    ),
                    *(
                        [
                            AIMessage(
                                content="",
                                tool_calls=[
                                    {
                                        "name": "read_tool_result",
                                        "args": {},
                                        "id": "read-script-result",
                                    },
                                ],
                            ),
                        ]
                        if result_case == "stored"
                        else []
                    ),
                    AIMessage(content="42"),
                ],
            )
            app_settings = get_config().to_app_settings()
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                tmp_path / "checkpoints.db",
                resolve_tools=make_worker_tool_resolver(sessions, settings=app_settings),
                lease_seconds=10,
                poll_seconds=1,
                settings=app_settings,
            )
            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id))).all()
                assert len(invocations) == (2 if measure_reuse else 1)
                items = (await db.scalars(select(Artifact).where(Artifact.run_id == run.id, Artifact.tool_result.is_not(None)))).all()
                assert (await db.scalars(select(RunTool).where(RunTool.run_id == run.id))).one().tool_version == 1
            if result_case == "capture":
                assert result.state == "completed", result.failure_code
                assert invocations[0].state == "failed" and invocations[0].failure_code == RunCallFailure.RESPONSE_LIMIT
                assert not items
                delivery = json.loads(next(message.content for message in model.tool_messages if message.tool_call_id == "call-double"))
                assert delivery["error"] == RunCallFailure.RESPONSE_LIMIT.value and delivery["retryable"] is True
                return
            assert result.state == "completed", result.failure_code
            assert invocations[0].state == "completed" and len(invocations[0].arguments_hash) == 64
            delivery = json.loads(next(message.content for message in model.tool_messages if message.tool_call_id == "call-double"))
            if result_case == "small":
                assert delivery == expected and not items
                if measure_reuse:
                    assert len(metric_logs) == 2
                    assert all(item.state == "completed" for item in invocations)
                    assert all("cache_outcome=bypass" in line and "tool_name=user_tool_4_double_value" in line for line in metric_logs)
                    assert all('"value"' not in line and "result" not in line and ": 21" not in line and ": 42" not in line for line in metric_logs)
                return
            assert delivery["operation_succeeded"] is True and delivery["preview_complete"] is False
            assert len(json.dumps(delivery, ensure_ascii=False).encode()) < 8192
            assert delivery["source"]["tool_kind"] == "script"
            if result_case == "retention":
                assert delivery["delivery"] == "unavailable" and not items and "artifact_id" not in delivery
                return
            assert delivery["delivery"] == "stored"
            assert delivery["read_tool"] == "read_tool_result"
            (item,) = items
            assert item.id == delivery["artifact_id"] and item.sha256 == delivery["sha256"]
            assert delivery["media_type"] == "application/json" and delivery["filename"] == item.filename
            first_page = json.loads(next(message.content for message in model.tool_messages if message.tool_call_id == "read-script-result"))
            assert first_page["artifact_id"] == item.id
            assert first_page["sha256"] == item.sha256 and first_page["next_offset"] > 0
            await _verify_script_result_api(sessions, item, expected)
        finally:
            if metric_sink is not None:
                logger.remove(metric_sink)
            await engine.dispose()

    asyncio.run(exercise())


def test_private_script_result_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """在真实 Run、Docker 和隔离 Redis 中验证固定快照复用及失效。"""
    redis_server = shutil.which("redis-server")
    if redis_server is None:
        pytest.skip("需要本地 redis-server 以启动隔离缓存")

    async def exercise(redis: Redis) -> None:
        """比较同一批请求，再逐项验证隔离、失效和 Redis 故障。"""
        config = get_config()
        monkeypatch.setattr(config, "REDIS_ENABLED", True)
        monkeypatch.setattr(config, "TOOL_RESULT_CACHE_ENABLED", False)
        monkeypatch.setattr(config, "TOOL_RESULT_CACHE_KEY", SecretStr("ab" * 32))
        monkeypatch.setattr(redis_client, "redis_pool", redis)
        logs = []
        sink = logger.add(logs.append, filter=lambda record: record["name"] == "app.services.tools.execution")
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cache-runs.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        resolver = make_worker_tool_resolver(sessions)
        image = config.SCRIPT_SANDBOX_IMAGE
        source = """import json, sys
rows = [[11, 13], [3], [5, 7], [17, 19]]
index = json.load(sys.stdin)["value"]
print(json.dumps({"snapshot": "private-v1", "count": sum(rows[index])}))
"""

        async def run_calls(values: tuple[int, ...], *, agent_id: int = 3) -> list[dict]:
            """通过正式执行器提交一轮查询并核对每次调用的审计。"""
            async with sessions.begin() as db:
                run = await create_run(db, 1, agent_id=agent_id, input_text="统计快照", max_model_calls=len(values) + 1, max_tool_calls=len(values))
                await snapshot_run_tools(db, run.id, agent_id, 1)
            responses = [
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "name": "user_tool_4_snapshot_count",
                            "args": {
                                "value": value,
                            },
                            "id": f"snapshot-{index}",
                        },
                    ],
                )
                for index, value in enumerate(values)
            ]
            model = ToolModel(responses=[*responses, AIMessage(content="统计完成")])
            result = await execute_text_run(sessions, run.id, model, tmp_path / "cache-checkpoints.db", resolve_tools=resolver, lease_seconds=30)
            assert result.state == "completed" and result.tool_call_count == len(values)
            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id))).all()
                assert len(invocations) == len(values) and all(item.state == "completed" for item in invocations)
            by_call = {item.tool_call_id: json.loads(item.content) for item in model.tool_messages}
            return [by_call[f"snapshot-{index}"] for index in range(len(values))]

        async def workload() -> list[float]:
            """跨多个 Run 重复查询相同地区，记录各轮墙钟耗时。"""
            elapsed = []
            for values in ((0, 1, 2, 3), (0, 1, 0, 1), (2, 3, 0, 1), (0, 1, 2, 3)):
                start = perf_counter()
                outputs = await run_calls(values)
                elapsed.append((perf_counter() - start) * 1000)
                assert [item["count"] for item in outputs] == [(24, 3, 12, 36)[value] for value in values]
            return elapsed

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="snapshot-owner", password="unused", role="user"))
                db.add(Admin(id=2, username="another-user", password="unused", role="user"))
                db.add(UserTool(id=4, owner_id=1, name="snapshot_count", description="统计固定数据快照", kind="script", visibility="private"))
                for agent_id in (3, 5):
                    db.add(AgentConfig(id=agent_id, owner_id=1, name=f"Snapshot {agent_id}", default_model_id=1))
                    db.add(AgentTool(agent_id=agent_id, tool_id=4, tool_version=1))
                db.add_all(
                    [
                        UserToolVersion(
                            tool_id=4,
                            version=version,
                            content_hash=str(version) * 64,
                            input_schema=_schema(),
                            effect="read",
                            requires_approval=False,
                            verified=True,
                            script_language="python",
                            source_code=source if version == 1 else source.replace("private-v1", "private-v2").replace("11, 13", "22, 26"),
                            environment_image=image,
                        )
                        for version in (1, 2)
                    ]
                )
            baseline = await workload()
            assert sum("cache_outcome=bypass" in line for line in logs) == 16
            logs.clear()
            monkeypatch.setattr(config, "TOOL_RESULT_CACHE_ENABLED", True)
            cached = await workload()
            hits = sorted(float(line.rsplit("duration_ms=", 1)[1].split(" ", 1)[0]) for line in logs if "cache_outcome=hit " in line)
            misses = [line for line in logs if "cache_outcome=miss " in line]
            assert len(misses) == 4
            assert len(hits) == 12
            hit_p95 = hits[ceil(0.95 * len(hits)) - 1]
            print(f"IT-14 16 queries / 4 Runs: 12 hits; Run median {median(baseline):.2f} → {median(cached):.2f} ms; hit P95 {hit_p95} ms")

            keys = await redis.keys("yp:tool-result:*")
            assert len(keys) == 4
            for key in keys:
                assert b"private-v1" not in await redis.get(key) and 0 < await redis.ttl(key) <= config.TOOL_RESULT_CACHE_TTL_SECONDS
            logs.clear()
            assert (await run_calls((0,), agent_id=5))[0]["count"] == 24
            assert sum("cache_outcome=miss" in line for line in logs) == 1

            async with sessions.begin() as db:
                shadow = await create_run(db, 2, input_text="尝试读取私有快照")
                db.add(
                    RunTool(
                        run_id=shadow.id,
                        tool_id=4,
                        tool_version=1,
                        content_hash="1" * 64,
                    )
                )
                await db.flush()
                claimed = await claim_run(db, shadow.id)
                with pytest.raises(CustomException, match="授权或版本已失效"):
                    await resolver(db, claimed)

            async with sessions.begin() as db:
                agent = await db.get(AgentConfig, 3)
                agent.version += 1
            logs.clear()
            assert (await run_calls((0,)))[0]["count"] == 24
            assert sum("cache_outcome=miss" in line for line in logs) == 1
            assert (await run_calls((0,)))[0]["count"] == 24
            assert any("cache_outcome=hit " in line for line in logs)

            async with sessions.begin() as db:
                tool = await db.get(UserTool, 4)
                tool.is_deleted = 1
                tool.enabled = False
            async with sessions.begin() as db:
                run = await create_run(db, 1, agent_id=3, input_text="读取已撤权快照")
                await snapshot_run_tools(db, run.id, 3, 1)
                claimed = await claim_run(db, run.id)
                with pytest.raises(CustomException, match="授权或版本已失效"):
                    await resolver(db, claimed)

            async with sessions.begin() as db:
                tool = await db.get(UserTool, 4)
                tool.is_deleted, tool.enabled, tool.current_version = 0, True, 2
                binding = await db.scalar(select(AgentTool).where(AgentTool.agent_id == 3))
                binding.tool_version = 2
            monkeypatch.setattr(config, "TOOL_RESULT_CACHE_TTL_SECONDS", 1)
            assert (await run_calls((0,)))[0]["count"] == 48
            assert (await run_calls((0,)))[0]["snapshot"] == "private-v2"
            v2_keys = set(await redis.keys("yp:tool-result:*")) - set(keys)
            expiring = [key for key in v2_keys if 0 < await redis.pttl(key) <= 1000]
            assert len(expiring) >= 1
            deadline = asyncio.get_running_loop().time() + 2
            while await redis.exists(expiring[0]) and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.05)
            assert not await redis.exists(expiring[0])
            await redis.set(expiring[0], b"corrupted", ex=10)
            logs.clear()
            assert (await run_calls((0,)))[0]["snapshot"] == "private-v2"
            assert any("cache_outcome=unavailable " in line for line in logs)
            logs.clear()
            monkeypatch.setattr(redis_client, "redis_pool", None)
            assert (await run_calls((0,)))[0]["snapshot"] == "private-v2"
            assert any("cache_outcome=unavailable " in line for line in logs)
        finally:
            logger.remove(sink)
            await engine.dispose()

    async def with_redis(socket_path: str) -> None:
        """等待仅监听 Unix socket 的临时 Redis 就绪。"""
        async with Redis(unix_socket_path=socket_path) as redis:
            deadline = asyncio.get_running_loop().time() + 3
            while True:
                try:
                    await redis.ping()
                    break
                except RedisError:
                    if asyncio.get_running_loop().time() >= deadline:
                        raise
                    await asyncio.sleep(0.02)
            await exercise(redis)

    with TemporaryDirectory(dir="/tmp") as directory:
        socket_path = str(Path(directory) / "redis.sock")
        with subprocess.Popen(
            [redis_server, "--port", "0", "--unixsocket", socket_path, "--save", "", "--appendonly", "no"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as process:
            try:
                asyncio.run(with_redis(socket_path))
            finally:
                process.terminate()


async def _verify_script_result_api(sessions, item: Artifact, expected: dict) -> None:
    """核对分页完整性、下载、跨用户隔离、过期和共享撤权。"""
    from app.core.security import get_current_admin

    async def db_override():
        """隔离结果 API 的数据库。"""
        async with sessions() as db:
            yield db

    actor = Admin(id=1, username="tool-owner")
    app.dependency_overrides[get_db_session] = db_override
    app.dependency_overrides[get_current_admin] = lambda: actor
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            url = f"/api/v1/artifacts/{item.id}"
            offset = 0
            fragments = []
            while True:
                response = await client.get(
                    f"{url}/result-page",
                    params={
                        "expected_sha256": item.sha256,
                        "offset": offset,
                    },
                )
                assert response.status_code == 200
                assert "storage_key" not in response.text
                page = response.json()["data"]
                assert page["offset"] == offset
                fragments.append(page["text_fragment"])
                if page["next_offset"] is None:
                    assert page["complete"] and page["end_offset"] == page["total_characters"]
                    break
                assert page["next_offset"] > offset
                offset = page["next_offset"]
            assert len(fragments) > 1
            reconstructed = "".join(fragments)
            assert json.loads(reconstructed) == expected
            download = await client.get(f"{url}/download")
            assert download.status_code == 200 and download.headers["content-type"] == "application/json"
            assert item.filename in download.headers["content-disposition"]
            assert download.content == reconstructed.encode()
            assert hashlib.sha256(download.content).hexdigest() == item.sha256
            params = {
                "expected_sha256": item.sha256,
            }
            actor.id = 2
            assert (await client.get(f"{url}/result-page", params=params)).status_code == 404
            assert (await client.get(f"{url}/download")).status_code == 404
            actor.id = 1
            assert (await client.get(f"{url}/result-page", params={**params, "expected_sha256": "0" * 64})).status_code == 409
            async with sessions.begin() as db:
                (await db.get(Artifact, item.id)).expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            assert (await client.get(f"{url}/result-page", params=params)).status_code == 404
            assert (await client.get(f"{url}/download")).status_code == 404
            async with sessions.begin() as db:
                (await db.get(Artifact, item.id)).expires_at = item.expires_at
                (await db.get(UserTool, 4)).visibility = "private"
            assert (await client.get(f"{url}/result-page", params=params)).status_code == 404
            assert (await client.get(f"{url}/download")).status_code == 404
            async with sessions.begin() as db:
                (await db.get(UserTool, 4)).visibility = "public"
                share = await db.scalar(select(AgentShare).where(AgentShare.agent_id == 3, AgentShare.user_id == 1))
                await db.delete(share)
            assert (await client.get(f"{url}/result-page", params=params)).status_code == 404
            assert (await client.get(f"{url}/download")).status_code == 404
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        app.dependency_overrides.pop(get_current_admin, None)


def test_tool_aliases_reject_ambiguity_and_reserved_names() -> None:
    """同名、运行时保留名和其他工具规范名都不得被别名覆盖。"""
    one = UserTool(id=6, owner_id=1, name="get_time")
    assert tool_name_aliases([one], frozenset()) == {
        "get_time": "user_tool_6_get_time",
    }
    other = UserTool(id=7, owner_id=2, name="get_time")
    assert tool_name_aliases([one, other], frozenset()) == {}
    assert tool_name_aliases([one], {"get_time"}) == {}
    colliding = UserTool(id=8, owner_id=1, name="user_tool_6_get_time")
    assert "user_tool_6_get_time" not in tool_name_aliases([one, colliding], frozenset())
    assert tool_name_aliases([], frozenset()) == {}
    catalog = skill_tool_catalog([one, other], {})
    assert "必须明确工具 ID/所有者" in catalog
    assert "user_tool_6_get_time" in catalog and "user_tool_7_get_time" in catalog


def test_mcp_modern_client_lifecycle_and_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace
    from cryptography.fernet import Fernet

    seen = []
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(get_config(), "MCP_CONNECT_TIMEOUT_SECONDS", 4)

    @asynccontextmanager
    async def fake_stream(url, *, http_client, terminate_on_close=True):
        assert terminate_on_close is False
        assert url == "https://mcp.example.com/mcp"
        assert not http_client.is_closed
        assert http_client.headers["Authorization"] == "Bearer test-token"
        assert http_client.timeout.connect == 4 and http_client.timeout.read == 7
        assert not http_client.follow_redirects
        assert http_client._trust_env is False
        seen.append(http_client)
        yield "read", "write", lambda: None

    class FakeSession:
        def __init__(self, *_args, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def initialize(self):
            return SimpleNamespace(protocolVersion="2025-06-18")

    monkeypatch.setattr(mcp_client, "streamable_http_client", fake_stream)
    monkeypatch.setattr(mcp_client, "_McpClientSession", FakeSession)

    async def exercise() -> None:
        from app.core.credentials import encrypt_credentials

        config = {"transport": "streamable_http", "url": "https://mcp.example.com/mcp"}
        secret = encrypt_credentials("test-token", {})
        auth = mcp_client.resolve_auth_material(config, secret)
        async with mcp_client.open_mcp_session(auth, 7, settings=get_config().to_mcp_settings()) as handle:
            assert handle.protocol_version == "2025-06-18"
        assert seen[-1].is_closed
        with pytest.raises(RuntimeError):
            async with mcp_client.open_mcp_session(auth, 7, settings=get_config().to_mcp_settings()):
                raise RuntimeError("session failed")
        assert seen[-1].is_closed

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "url",
    [
        "ftp://mcp.example.com/mcp",
        "http://user:pass@mcp.example.com/mcp",
        "http://@mcp.example.com/mcp",
        "http://mcp.example.com:0/mcp",
        "http://mcp.example.com:65536/mcp",
        "http://mcp.example.com:invalid/mcp",
        "http://mcp.example.com/mcp#secret",
        "http://mcp.example.com/\nsecret",
    ],
)
def test_mcp_rejects_invalid_http_address(url) -> None:
    from pydantic import ValidationError
    from app.schemas.mcp_connection import McpConnectionCreateIn

    with pytest.raises(ValidationError):
        McpConnectionCreateIn(name="bad", transport="streamable_http", url=url)


def test_mcp_loopback_discovery_and_call_over_real_http(monkeypatch) -> None:
    import uvicorn
    from mcp.server.fastmcp import FastMCP
    from mcp.types import ToolAnnotations

    from app.services.mcp.client import call_mcp_tool, discover_mcp_tools, resolve_auth_material

    async def exercise():
        server = FastMCP("loopback-test", stateless_http=True, json_response=True)

        @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
        async def echo(value: int) -> int:
            return value

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            application = uvicorn.Server(uvicorn.Config(server.streamable_http_app(), log_level="critical"))
            task = asyncio.create_task(application.serve(sockets=[listener]))
            try:
                async with asyncio.timeout(5):
                    while not application.started:
                        if task.done():
                            await task
                            raise RuntimeError("测试 MCP 服务未启动")
                        await asyncio.sleep(0.01)

                target = {
                    "transport": "streamable_http",
                    "url": f"http://127.0.0.1:{port}/mcp",
                }
                tools = await discover_mcp_tools(target)
                assert [item["name"] for item in tools] == ["echo"]
                auth = resolve_auth_material(target, None)
                result = await call_mcp_tool(auth, "echo", {"value": 42}, 5, expected_read_only=True)
                assert "42" in result.content[0].text
            finally:
                application.should_exit = True
                await asyncio.wait_for(task, timeout=5)

    asyncio.run(exercise())
