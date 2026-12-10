# -*- coding: utf-8 -*-
"""AG-UI 协议提交、隔离 HTTP/数据库测试环境与官方 Schema 校验夹具。"""

from contextlib import asynccontextmanager
import json
from pathlib import Path
import re
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from uuid import NAMESPACE_URL, uuid4, uuid5

from ag_ui.encoder import EventEncoder
from fastapi.responses import StreamingResponse
import httpx
from jsonschema import Draft202012Validator
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.session import AgentSession
from app.services.runs.streaming.ag_ui import EVENT_ADAPTER, load_projection
from app.services.sessions import protocol as ag_ui
from tests.support.paths import FIXTURES_DIR

SCHEMA = json.loads((FIXTURES_DIR / "ag-ui" / "1.0.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA)


def validate_frames(frames: list[dict]) -> list[dict]:
    """直接对官方冻结 JSON Schema 验证实际线事件，不只验证自定义模型。"""
    assert [frame["sequence"] for frame in frames] == list(range(1, len(frames) + 1))
    for frame in frames:
        VALIDATOR.validate(frame["event"])
    return [frame["event"] for frame in frames]


def sse_events(text: str) -> list[dict]:
    """读取 SSE 数据帧，忽略注释和项目命名资源通知。"""
    return [json.loads(line[6:]) for line in text.splitlines() if line.startswith("data: ")]


@asynccontextmanager
async def environment(tmp_path: Path):
    """使用独立数据库与真实登录，避免触碰本地业务数据或真实供应商。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'ag-ui.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="ag-ui-user", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0))
        db.add(Admin(id=2, username="ag-ui-other", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0))
        db.add(
            ProviderConnection(
                id=1,
                name="ag-ui",
                name_key="ag-ui",
                kind="ollama",
                base_url="http://localhost:11434/v1",
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(
            ModelCatalog(
                id=1,
                provider_id=1,
                external_id="test",
                display_name="测试模型",
                capabilities=["text", "tools"],
                verified_capabilities=["text", "tools"],
                context_window=32768,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
        )
        db.add(AgentConfig(id=1, owner_id=1, name="协议助手", default_model_id=1, system_prompt=""))
        db.add(AgentSession(id="session", owner_id=1, agent_id=1, thread_id="checkpoint-thread", title="协议会话"))

    async def database():
        """将应用的数据库依赖替换为本测试独立会话。"""
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = database
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            login = await client.post(
                "/api/v1/auth/login",
                json={
                    "identifier": "ag-ui-user",
                    "password": "StrongPassword123",
                },
            )
            headers = {
                "Authorization": f"Bearer {login.json()['data']['access_token']}",
            }
            yield sessions, client, headers
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@asynccontextmanager
async def isolated_db(tmp_path: Path, filename: str = "governance.db"):
    """为独立测试场景建立隔离 SQLite 业务库并负责释放连接。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / filename}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield sessions
    finally:
        await engine.dispose()


@asynccontextmanager
async def http_platform(sessions):
    """通过真实认证路由提供两名普通用户的隔离 HTTP 客户端与鉴权头。"""
    async with sessions.begin() as db:
        for index, username in enumerate(("governance-a", "governance-b"), 1):
            db.add(Admin(id=index, username=username, password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            headers = []
            for username in ("governance-a", "governance-b"):
                response = await client.post(
                    "/api/v1/auth/login",
                    json={
                        "identifier": username,
                        "password": "StrongPassword123",
                    },
                )
                assert response.status_code == 200
                headers.append(
                    {
                        "Authorization": f"Bearer {response.json()['data']['access_token']}",
                    },
                )
            yield client, headers
    finally:
        app.dependency_overrides.clear()


async def _submission_stream(run_id, request, actor, db, **kwargs):
    """只截短观察连接，不替换授权、输入校验、数据库事务或 Worker。"""
    run = await ag_ui.get_authorized_run(db, run_id, actor.id)
    _, frames = await load_projection(db, run)
    encoder = EventEncoder()
    after = kwargs.get("after", 0)
    content = "".join(
        f"id: {run_id}:{frame['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(frame["event"]))
        for frame in frames
        if frame["sequence"] > after
    )
    return StreamingResponse(iter([content]), media_type="text/event-stream")


async def submit_agent_run(client, session_run_path, *, json, **kwargs):
    """将业务场景参数构造成实际 RunAgentInput，返回便于核对的业务 Run。"""
    match = re.fullmatch(r"(.*/api/v1)(?:/agents/\d+)?/sessions/([^/]+)/runs", session_run_path)
    assert match, session_run_path
    api_root, session_id = match.groups()
    endpoint = f"{api_root}/ag-ui"
    history = await client.get(f"{endpoint}/threads/{session_id}", **kwargs)
    if history.status_code != 200:
        return history
    messages = history.json()["data"]["messages"]
    key = json.get("request_key", str(uuid4()))
    user_id = str(uuid5(NAMESPACE_URL, session_run_path + key))
    prior = next((i for i, message in enumerate(messages) if message["id"] == user_id), len(messages))
    props = {key: value for key, value in json.items() if key not in {"input_text", "request_key"}}
    body = {
        "threadId": session_id,
        "runId": key,
        "protocolVersion": "1.0",
        "messages": [
            *messages[:prior],
            {
                "id": user_id,
                "role": "user",
                "content": json.get("input_text", ""),
            },
        ],
        "forwardedProps": props,
    }
    with patch.object(ag_ui, "build_run_stream", _submission_stream):
        response = await client.post(endpoint, json=body, **kwargs)
    if response.status_code != 200:
        return response
    run = await client.get(f"/api/v1/runs/{response.headers['X-Y-Point-Run-ID']}", **kwargs)
    return httpx.Response(201, json=run.json(), request=response.request)


async def read_thread_messages(client, session_message_path, **kwargs):
    """从协议历史和交付元数据组装业务断言，不调用已移除的消息历史接口。"""
    url = urlsplit(session_message_path)
    match = re.fullmatch(r"(.*/api/v1)(?:/agents/\d+)?/sessions/([^/]+)/messages", url.path)
    assert match, session_message_path
    api_root, session_id = match.groups()
    response = await client.get(f"{api_root}/ag-ui/threads/{session_id}", **kwargs)
    if response.status_code != 200:
        return response
    thread = response.json()["data"]
    query = parse_qs(url.query)
    after = int(query.get("after", [0])[0])
    messages = [
        {
            **thread["messageDetails"][item["id"]],
            "content": item["content"],
            "role": item["role"],
        }
        for item in thread["messages"]
        if item["id"] in thread["messageDetails"] and thread["messageDetails"][item["id"]]["id"] > after
    ]
    return httpx.Response(
        200,
        json={
            "code": 200,
            "message": "success",
            "data": messages,
        },
        request=response.request,
    )


async def resume_agent_run(client, run_id, *, decision="approve", expected_approval_id=None, **kwargs):
    """通过相同 AG-UI POST 回答审批，保留原业务 Run。"""
    run_response = await client.get(f"/api/v1/runs/{run_id}", **kwargs)
    if run_response.status_code != 200:
        return run_response
    run = run_response.json()["data"]
    endpoint = "/api/v1/ag-ui"
    history = await client.get(f"{endpoint}/threads/{run['session_id']}", **kwargs)
    approval = await client.get(f"/api/v1/runs/{run_id}/interrupt", **kwargs)
    body = {
        "threadId": run["session_id"],
        "runId": str(uuid4()),
        "messages": history.json()["data"]["messages"],
        "resume": [
            {
                "interruptId": expected_approval_id or approval.json()["data"]["id"],
                "status": "resolved",
                "payload": {
                    "decision": decision,
                },
            }
        ],
    }
    with patch.object(ag_ui, "build_run_stream", _submission_stream):
        return await client.post(endpoint, json=body, **kwargs)
