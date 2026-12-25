# -*- coding: utf-8 -*-
"""AG-UI 协议提交、隔离 HTTP/数据库测试环境与官方 Schema 校验夹具。"""

from collections.abc import Sequence
from contextlib import asynccontextmanager
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from ag_ui.encoder import EventEncoder
from fastapi.responses import StreamingResponse
import httpx
from jsonschema import Draft202012Validator
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode
from app.core.tenant import system_cross_tenant_scope
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.session import AgentSession
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant
from app.services.runtime.lifecycle import get_owned_run
from app.services.runtime.attempts import replay_ag_ui_frames
from app.services.runtime.streaming.ag_ui import EVENT_ADAPTER
from tests.support.paths import FIXTURES_DIR
from tests.support.v2 import cached_password_hash, create_test_sqlite_engine

SCHEMA = json.loads((FIXTURES_DIR / "ag-ui" / "1.0.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA)


def validate_frames(frames: list[dict]) -> list[dict]:
    """直接对官方冻结 JSON Schema 验证实际线事件，不只验证自定义模型。"""
    seqs = [frame["sequence"] for frame in frames]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs) and all(s >= 1 for s in seqs)
    for frame in frames:
        VALIDATOR.validate(frame["event"])
    return [frame["event"] for frame in frames]


def parse_sse_frames(body: str) -> list[tuple[str | None, str | None, dict[str, Any]]]:
    """解析 SSE 原始文本为 `(event_id, event_name, payload)` 列表；未命名协议帧的 `event_name` 为 None。"""
    frames: list[tuple[str | None, str | None, dict[str, Any]]] = []
    cur_id: str | None = None
    cur_event: str | None = None
    cur_data: list[str] = []
    for line in body.splitlines():
        if not line:
            if cur_data:
                frames.append((cur_id, cur_event, json.loads("\n".join(cur_data))))
                cur_id, cur_event, cur_data = None, None, []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("id:"):
            cur_id = line.split(":", 1)[1].strip()
        elif line.startswith("event:"):
            cur_event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            cur_data.append(line.split(":", 1)[1].lstrip(" "))
    if cur_data:
        frames.append((cur_id, cur_event, json.loads("\n".join(cur_data))))
    return frames


def extract_protocol_frames(
    frames: Sequence[tuple[str | None, str | None, dict[str, Any]]],
    run_id: str,
) -> list[tuple[int, dict[str, Any]]]:
    """严格提取标准 AG-UI 协议帧：对需要游标的协议帧拒绝缺失或错误 ID，绝不静默过滤。"""
    protocol: list[tuple[int, dict[str, Any]]] = []
    for event_id, event_name, payload in frames:
        if event_name is None:
            assert event_id is not None, f"AG-UI 协议帧缺少游标 id: {payload!r}"
            prefix, sep, seq_str = event_id.rpartition(":")
            assert sep == ":" and prefix == run_id and seq_str.isdecimal() and int(seq_str) >= 1, (
                f"AG-UI 协议帧游标格式或 run_id 不合法: expected '{run_id}:<pos_int>', got {event_id!r}"
            )
            protocol.append((int(seq_str), payload))
        else:
            assert event_name.startswith("agent."), f"未知 SSE 命名事件: {event_name!r}"
            assert event_id is None, f"命名侧信道事件 {event_name!r} 不应携带协议游标 id={event_id!r}"
    return protocol


@asynccontextmanager
async def environment(tmp_path: Path):
    """使用独立数据库与真实登录，避免触碰本地业务数据或真实供应商。"""
    engine = create_test_sqlite_engine(tmp_path / "ag-ui.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    with system_cross_tenant_scope("ag_ui_env_seed"):
        async with sessions.begin() as db:
            tenant, root_org = await ensure_default_tenant(db)
            await ensure_builtin_roles(db)
            db.add(Admin(id=1, username="ag-ui-user", password=cached_password_hash("StrongPassword123"), role="user", status=1, is_deleted=0))
            db.add(Admin(id=2, username="ag-ui-other", password=cached_password_hash("StrongPassword123"), role="user", status=1, is_deleted=0))
            await db.flush()
            for uid in (1, 2):
                await enroll_tenant_member(
                    db,
                    tenant_id=tenant.id,
                    user_id=uid,
                    primary_org_unit_id=root_org.id,
                    role_codes=(BuiltinRoleCode.BUILDER.value, BuiltinRoleCode.MEMBER.value),
                )
            db.add(
                ProviderConnection(
                    id=1,
                    tenant_id=tenant.id,
                    name="ag-ui",
                    name_key="ag-ui",
                    kind="openai_chat",
                    base_url="http://localhost:8000/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                ),
            )
            db.add(
                ModelCatalog(
                    id=1,
                    tenant_id=tenant.id,
                    provider_id=1,
                    external_id="test",
                    display_name="测试模型",
                    capability_overrides={"text": True, "tools": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=1,
                    published_version=1,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(AgentConfig(id=1, tenant_id=tenant.id, owner_id=1, name="协议助手", default_model_id=1, system_prompt=""))
            db.add(AgentSession(id="session", tenant_id=tenant.id, owner_id=1, agent_id=1, thread_id="checkpoint-thread", title="协议会话"))

    async def database():
        """将应用的数据库依赖替换为本测试独立会话。"""
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = database
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            login = await client.post(
                "/api/v2/auth/tokens",
                json={
                    "identifier": "ag-ui-user",
                    "password": "StrongPassword123",
                },
            )
            assert login.status_code == 201, login.text
            headers = {
                "Authorization": f"Bearer {login.json()['access_token']}",
            }
            yield sessions, client, headers
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@asynccontextmanager
async def isolated_db(tmp_path: Path, filename: str = "governance.db"):
    """为独立测试场景建立隔离 SQLite 业务库并负责释放连接。"""
    engine = create_test_sqlite_engine(tmp_path / filename)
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
            db.add(Admin(id=index, username=username, password=cached_password_hash("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            headers = []
            for username in ("governance-a", "governance-b"):
                response = await client.post(
                    "/api/v2/auth/tokens",
                    json={
                        "identifier": username,
                        "password": "StrongPassword123",
                    },
                )
                assert response.status_code == 201, response.text
                headers.append(
                    {
                        "Authorization": f"Bearer {response.json()['access_token']}",
                    },
                )
            yield client, headers
    finally:
        app.dependency_overrides.clear()


async def _submission_stream(run_id, request, actor, db, **kwargs):
    """只截短观察连接，不替换授权、输入校验、数据库事务或 Worker。"""
    run = await get_owned_run(db, run_id, actor.id)
    after = kwargs.get("after", 0)
    frames = await replay_ag_ui_frames(db, run.id, after=after, limit=500)
    encoder = EventEncoder()
    content = "".join(f"id: {run_id}:{frame['sequence']}\n" + encoder.encode(EVENT_ADAPTER.validate_python(frame["event"])) for frame in frames)
    return StreamingResponse(iter([content]), media_type="text/event-stream")


async def submit_agent_run(client, session_run_path, *, json, **kwargs):
    """通过 v2 原生会话提交端点创建运行，返回 201 RunOut。"""
    match = re.fullmatch(r"(.*/api/v[12])(?:/agents/\d+)?/sessions/([^/]+)/runs", session_run_path)
    assert match, session_run_path
    _api_root, session_id = match.groups()
    headers = dict(kwargs.pop("headers", {}) or {})
    key = json.get("request_key", str(uuid4()))
    headers.setdefault("Idempotency-Key", key)
    if "expected_session_version" in json and json["expected_session_version"] is not None:
        headers.setdefault("If-Match", f'"v{json["expected_session_version"]}"')
    body = {k: v for k, v in json.items() if k not in {"content", "request_key", "expected_session_version"}}
    body["input_text"] = json.get("input_text", json.get("content", ""))
    return await client.post(f"/api/v2/sessions/{session_id}/runs", json=body, headers=headers, **kwargs)


async def read_thread_messages(client, session_message_path, **kwargs):
    """通过 v2 原生游标分页消息接口读取会话消息。"""
    url = urlsplit(session_message_path)
    match = re.fullmatch(r"(.*/api/v[12])(?:/agents/\d+)?/sessions/([^/]+)/messages", url.path)
    assert match, session_message_path
    _api_root, session_id = match.groups()
    return await client.get(f"/api/v2/sessions/{session_id}/messages", **kwargs)


async def resume_agent_run(client, run_id, *, decision="approve", expected_approval_id=None, **kwargs):
    """通过 v2 中断审批端点恢复运行。"""
    interrupt_id = expected_approval_id
    if interrupt_id is None:
        interrupts = await client.get(f"/api/v2/runs/{run_id}/interrupts", **kwargs)
        if interrupts.status_code != 200:
            return interrupts
        items = interrupts.json()
        pending = next((item for item in items if item["state"] == "pending"), items[0] if items else None)
        assert pending is not None, f"运行 {run_id} 没有可恢复的中断"
        interrupt_id = pending["id"]
    return await client.post(
        f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve",
        json={"kind": "tool_approval", "decision": decision},
        **kwargs,
    )


async def append_ag_ui_events(
    db,
    run_id: str,
    attempt,
    events: Sequence[dict[str, Any]],
    *,
    allow_cancel_requested: bool = False,
):
    """Test helper replacing retired attempts.append_ag_ui_events using append_running_events."""
    from app.services.runtime.attempts import append_running_events, build_ag_ui_draft, max_ag_ui_seq

    seq = await max_ag_ui_seq(db, run_id)
    drafts = [build_ag_ui_draft(ev, ag_ui_seq=seq + i) for i, ev in enumerate(events, 1)]
    return await append_running_events(db, run_id, attempt, drafts, allow_cancel_requested=allow_cancel_requested)
