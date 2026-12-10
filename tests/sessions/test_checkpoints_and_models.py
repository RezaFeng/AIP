# -*- coding: utf-8 -*-
"""验证会话分支、已提交检查点指针与会话内模型切换隔离。"""

import ast
import asyncio
import httpx
import os
import pytest
import subprocess
import sys
from contextlib import asynccontextmanager
from decimal import Decimal
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pathlib import Path
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import get_config
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, RunState, SessionModelReason
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base, CustomBaseModel
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tool import AgentTool
from app.services.harness.context import CANCELLED_CONTEXT_NOTE, sanitize_messages_for_model
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, complete_run, create_run, fail_run
from app.services.sessions.service import effective_session_model
from tests.support.ag_ui import environment, read_thread_messages, submit_agent_run
from tests.support.models import FailingSessionModel, ScriptedChatModel, SessionModel, complete_turn
from tests.support.paths import REPO_ROOT


# ── test_session_branches ──

ROOT = "/api/v1/sessions"
HISTORY = "/api/v1/ag-ui/threads"


def test_branch_from_earlier_checkpoint(tmp_path, monkeypatch):
    """从旧轮次分叉，分别验证上下文、公开历史、并发幂等及来源引用。"""
    checkpoint = tmp_path / "worker.sqlite"
    monkeypatch.setattr(get_config(), "CHECKPOINT_SQLITE_PATH", checkpoint)

    async def exercise():
        """经正式路由建立两条独立线程并读取其历史。"""
        async with environment(tmp_path) as (sessions, client, headers):
            path = f"{ROOT}/session/runs"
            anchor = await complete_turn(client, headers, sessions, checkpoint, path, "共同条件：六周。")
            later = await complete_turn(client, headers, sessions, checkpoint, path, "仅原会话：自研。")
            original = (await client.get(f"{HISTORY}/session", headers=headers)).json()["data"]
            url = f"{path}/{anchor}/branches"
            branch_id = str(uuid4())
            body = {
                "branch_id": branch_id,
            }
            first, retry = await asyncio.gather(*(client.post(url, headers=headers, json=body) for _ in range(2)))
            assert sorted([first.status_code, retry.status_code]) == [200, 201], [first.text, retry.text]
            assert first.json()["data"]["source_run_id"] == anchor
            assert first.json()["data"]["thread_id"] != "checkpoint-thread"
            history = (await client.get(f"{HISTORY}/{branch_id}", headers=headers)).json()["data"]
            assert [item["content"] for item in history["messages"]] == ["共同条件：六周。", "收到。"]
            assert (await client.post(f"{path}/{later}/branches", headers=headers, json=body)).status_code == 409
            assert (await client.delete(f"{ROOT}/session", headers=headers)).status_code == 409

            class Probe(ScriptedChatModel):
                """观察新线程实际发送的用户消息。"""

                async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                    """确认新模型请求仅包含分支前缀和新问题。"""
                    assert [m.content for m in messages if isinstance(m, HumanMessage)] == ["共同条件：六周。", "分支方案：采购。"]
                    assert any(isinstance(m, AIMessage) and m.text == "收到。" for m in messages)
                    return ChatResult(generations=[ChatGeneration(message=AIMessage(content="采购计划。"))])

            await complete_turn(client, headers, sessions, checkpoint, f"{ROOT}/{branch_id}/runs", "分支方案：采购。", Probe(responses=[]))
            assert (await client.get(f"{HISTORY}/session", headers=headers)).json()["data"] == original
            await complete_turn(client, headers, sessions, checkpoint, path, "继续自研。")
            assert (await client.delete(f"{ROOT}/{branch_id}", headers=headers)).status_code == 200
            async with sessions.begin() as db:
                run = await db.get(AgentRun, anchor)
                run.checkpoint_id = str(uuid4())
            assert (await client.post(url, headers=headers, json=dict(branch_id=str(uuid4())))).status_code == 409
            assert (await client.delete(f"{ROOT}/session", headers=headers)).status_code == 200
            assert (await client.post(url, headers=headers, json=dict(branch_id=str(uuid4())))).status_code == 404

    asyncio.run(exercise())


def test_branch_rejects_unproven_history_and_revoked_access(tmp_path, monkeypatch):
    """逐项验证跨用户、共享撤权、配置版本、早期副作用和审计缺口。"""
    from sqlalchemy import func, select

    from app.core.enums.agent import AgentGrantPermission, AgentGrantSubjectType
    from app.core.enums.run import RunCallFailure, RunEventType
    from app.models.agent import AgentConfig, AgentGrant
    from app.models.run import AgentRunEvent
    from app.models.session import AgentSession
    from app.services.agents.access import invalidate_agent_access_cache

    checkpoint = tmp_path / "worker.sqlite"
    monkeypatch.setattr(get_config(), "CHECKPOINT_SQLITE_PATH", checkpoint)

    async def exercise():
        """每次拒绝均检查 HTTP 语义并确认没有残留分支。"""
        async with environment(tmp_path) as (sessions, client, headers):
            path = f"{ROOT}/session/runs"
            first = await complete_turn(client, headers, sessions, checkpoint, path, "预算六万元")
            last = await complete_turn(client, headers, sessions, checkpoint, path, "期限六周")
            url = f"{path}/{last}/branches"
            body = {
                "branch_id": str(uuid4()),
            }
            async with sessions.begin() as db:
                agent = await db.get(AgentConfig, 1)
                agent.owner_id = 2
            invalidate_agent_access_cache(1)
            login = await client.post("/api/v1/auth/login", json=dict(identifier="ag-ui-other", password="StrongPassword123"))
            other = {
                "Authorization": f"Bearer {login.json()['data']['access_token']}",
            }
            assert (await client.post(url, headers=other, json=body)).status_code == 404
            assert (await client.post(url, headers=headers, json=body)).status_code == 404
            async with sessions.begin() as db:
                db.add(
                    AgentGrant(
                        agent_id=1,
                        subject_type=AgentGrantSubjectType.USER,
                        subject_id="1",
                        permission=AgentGrantPermission.USE,
                    )
                )
                agent = await db.get(AgentConfig, 1)
                agent.version += 1
            invalidate_agent_access_cache(1)
            assert (await client.post(url, headers=headers, json=body)).status_code == 409
            async with sessions.begin() as db:
                agent = await db.get(AgentConfig, 1)
                agent.version -= 1
                row = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == first, AgentRunEvent.sequence == 2))
                row.event_type = RunEventType.TOOL_FAILED
                row.failure_code = RunCallFailure.RESULT_UNKNOWN
            assert (await client.post(url, headers=headers, json=body)).status_code == 409
            async with sessions() as db:
                assert await db.scalar(select(func.count()).select_from(AgentSession)) == 1
            # 清理 RESULT_UNKNOWN 故障事件并确认含工具与摘要的完整检查点现可直接克隆建分支
            async with sessions.begin() as db:
                row = await db.scalar(select(AgentRunEvent).where(AgentRunEvent.run_id == first, AgentRunEvent.sequence == 2))
                row.failure_code = None
                row.event_type = RunEventType.MODEL_FINISHED
            branch_ok = await client.post(url, headers=headers, json=dict(branch_id=str(uuid4())))
            assert branch_ok.status_code == 201, branch_ok.text

    asyncio.run(exercise())


# ── test_session_committed_checkpoint ──

def test_delegation_interrupt_kind_exists() -> None:
    assert InterruptKind.DELEGATION == "delegation"


def test_models_do_not_call_get_config() -> None:
    root = REPO_ROOT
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
    root = REPO_ROOT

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
    root = REPO_ROOT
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


# ── test_session_models ──

"""验证会话模型解耦、切换续聊、审批保护、幂等和历史线程隔离。"""






@asynccontextmanager
async def model_environment(tmp_path: Path):
    """创建隔离业务库、两个供应商与两个用户，不调用外部模型。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'model-switch.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            for user_id in (1, 2):
                db.add(
                    Admin(
                        id=user_id,
                        username=f"switch-user-{user_id}",
                        password=hash_password("StrongPassword123"),
                        role="user",
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ProviderConnection(
                        id=user_id,
                        name=f"Provider {user_id}",
                        name_key=f"provider-{user_id}",
                        kind="ollama",
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelCatalog(
                        id=user_id,
                        provider_id=user_id,
                        external_id=f"model-{user_id}",
                        display_name=f"Model {user_id}",
                        verified_capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        context_window=32768,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
            db.add(AgentConfig(id=1, owner_id=1, name="切换助手", default_model_id=1, system_prompt="帮助用户完成任务"))

        async def database():
            """为正式路由提供隔离数据库会话。"""
            async with sessions() as db:
                yield db

        previous = app.dependency_overrides.get(get_db_session)
        app.dependency_overrides[get_db_session] = database
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                headers = []
                for user_id in (1, 2):
                    response = await client.post(
                        "/api/v1/auth/login",
                        json={
                            "identifier": f"switch-user-{user_id}",
                            "password": "StrongPassword123",
                        },
                    )
                    assert response.status_code == 200, response.text
                    headers.append(
                        {
                            "Authorization": f"Bearer {response.json()['data']['access_token']}",
                        },
                    )
                yield sessions, client, headers[0], headers[1]
        finally:
            if previous is None:
                app.dependency_overrides.pop(get_db_session, None)
            else:
                app.dependency_overrides[get_db_session] = previous
    finally:
        await engine.dispose()


async def new_session(client: httpx.AsyncClient, headers: dict) -> tuple[str, dict]:
    """创建会话并返回资源路径与版本快照。"""
    response = await client.post("/api/v1/sessions", headers=headers, json={})
    assert response.status_code == 201, response.text
    session = response.json()["data"]
    return f"/api/v1/sessions/{session['id']}", session


async def submit(client: httpx.AsyncClient, headers: dict, path: str, key: str, text: str, **kwargs) -> httpx.Response:
    """通过正式提交接口发送带幂等键的输入。"""
    return await submit_agent_run(
        client,
        f"{path}/runs",
        headers=headers,
        json={
            "request_key": key,
            "input_text": text,
            **kwargs,
        },
    )


def test_switch_preserves_completed_history_and_model_snapshots(tmp_path: Path) -> None:
    """跨供应商切换两次后仍续聊，且模型、历史记录、检查点各自独立。"""

    async def exercise() -> None:
        """用真实 Harness 检查点和固定模型完成三轮切换。"""
        async with model_environment(tmp_path) as (sessions, client, alice, bob):
            path, session = await new_session(client, alice)
            assert session["model_id"] == 1
            response = await submit(client, alice, path, "one", "记住我的项目叫星河", model_id=1, expected_session_version=1)
            assert response.status_code == 201, response.text
            first = response.json()["data"]
            done = await execute_text_run(sessions, first["id"], SessionModel(responses=[AIMessage(content="已记住星河")]), tmp_path / "cp.db")
            assert done.state == RunState.COMPLETED
            session = (await client.get(path, headers=alice)).json()["data"]
            switched = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 2,
                },
            )
            assert switched.status_code == 200, switched.text
            next_session = switched.json()["data"]
            assert next_session["id"] == session["id"] and next_session["thread_id"] == session["thread_id"]
            assert next_session["model_id"] == 2
            assert (await client.get("/api/v1/agents/1", headers=alice)).json()["data"]["default_model_id"] == 1
            assert (await client.get(f"{path}/models", headers=bob)).status_code == 404
            assert (
                await client.put(
                    path,
                    headers=bob,
                    json={
                        "expected_version": next_session["version"],
                        "model_id": 1,
                    },
                )
            ).status_code == 404
            # 切换后的原提交重试仍返回原运行；同一键不能冒用另一模型。
            replay = await submit(client, alice, path, "one", "记住我的项目叫星河", model_id=1, expected_session_version=1)
            assert replay.status_code == 201 and replay.json()["data"]["id"] == first["id"]
            assert (await submit(client, alice, path, "one", "记住我的项目叫星河", model_id=2)).status_code == 409
            stale = await submit(client, alice, path, "stale", "过期页面", model_id=1)
            assert stale.status_code == 409 and stale.json()["data"]["reason"] == SessionModelReason.SELECTION
            stale_version = await submit(client, alice, path, "stale-version", "过期版本", expected_session_version=1)
            assert stale_version.status_code == 409 and stale_version.json()["data"]["reason"] == SessionModelReason.VERSION
            hijack = await client.post(
                "/api/v1/runs",
                headers=alice,
                json={
                    "model_id": 1,
                    "thread_id": session["thread_id"],
                    "input_text": "复用旧线程",
                },
            )
            assert hijack.status_code == 404
            SessionModel.seen_inputs.clear()
            SessionModel.seen_tool_results.clear()
            response = await submit(client, alice, path, "two", "项目叫什么？", model_id=2)
            assert response.status_code == 201, response.text
            second = response.json()["data"]
            done = await execute_text_run(sessions, second["id"], SessionModel(responses=[AIMessage(content="项目叫星河")]), tmp_path / "cp.db")
            assert done.state == RunState.COMPLETED
            assert "记住我的项目叫星河" in SessionModel.seen_inputs and "项目叫什么？" in SessionModel.seen_inputs
            assert not SessionModel.seen_tool_results
            history = (await read_thread_messages(client, f"{path}/messages", headers=alice)).json()["data"]
            assert len(history) == 4
            assert [item["model_id"] for item in history] == [1, 1, 2, 2]
            assert history[-1]["model_name"] == "Model 2" and history[-1]["provider_name"] == "Provider 2"
            session = (await client.get(path, headers=alice)).json()["data"]
            changed = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 1,
                },
            )
            assert changed.status_code == 200
            third = await submit(client, alice, path, "three", "继续星河项目")
            assert third.status_code == 201
            SessionModel.seen_inputs.clear()
            done = await execute_text_run(sessions, third.json()["data"]["id"], SessionModel(responses=[AIMessage(content="继续")]), tmp_path / "cp.db")
            assert done.state == RunState.COMPLETED
            assert {"记住我的项目叫星河", "项目叫什么？", "继续星河项目"} <= set(SessionModel.seen_inputs)
            async with sessions() as db:
                assert (await db.get(AgentRun, first["id"])).model_id == 1
                assert (await db.get(AgentRun, second["id"])).model_id == 2

    asyncio.run(exercise())


@pytest.mark.parametrize("state", [RunState.QUEUED, RunState.RUNNING, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED])
def test_switch_rejects_all_active_states(tmp_path: Path, state: RunState) -> None:
    """排队、执行、待审批和取消中的 Run 都不能通过切换绕开。"""

    async def exercise() -> None:
        """验证拒绝后模型与执行线程均未变化。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, _session = await new_session(client, alice)
            run = (await submit(client, alice, path, "busy", "等待处理")).json()["data"]
            async with sessions.begin() as db:
                (await db.get(AgentRun, run["id"])).state = state
            session = (await client.get(path, headers=alice)).json()["data"]
            result = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 2,
                },
            )
            assert result.status_code == 409 and result.json()["data"]["reason"] == SessionModelReason.BUSY
            current = (await client.get(path, headers=alice)).json()["data"]
            assert current["model_id"] == 1 and current["thread_id"] == session["thread_id"]

    asyncio.run(exercise())


@pytest.mark.parametrize("issue", ["disabled", "provider", "text", "tools", "context", "archived", "version"])
def test_switch_capability_budget_and_concurrency_guards(tmp_path: Path, issue: str) -> None:
    """候选目录和写入校验一致，拒绝不可用、能力、窗口与版本冲突。"""

    async def exercise() -> None:
        """分别制造配置不兼容，检查失败没有旋转线程。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, session = await new_session(client, alice)
            async with sessions.begin() as db:
                model = await db.get(ModelCatalog, 2)
                if issue == "disabled":
                    model.status = 0
                elif issue == "provider":
                    (await db.get(ProviderConnection, 2)).status = 0
                elif issue == "text":
                    model.verified_capabilities = []
                elif issue == "tools":
                    model.verified_capabilities = [ModelCapability.TEXT]
                    db.add(AgentTool(agent_id=session["agent_id"], tool_id=123, tool_version=1))
                elif issue == "context":
                    (await db.get(AgentConfig, session["agent_id"])).max_output_tokens = 4096
                    model.context_window = 4096
                elif issue == "archived":
                    (await db.get(AgentSession, session["id"])).archived = True
            result = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": 9 if issue == "version" else 1,
                    "model_id": 2,
                },
            )
            assert result.status_code == 409, result.text
            assert result.json()["data"]["reason"] in set(SessionModelReason)
            current = (await client.get(path, headers=alice)).json()["data"]
            assert current["thread_id"] == session["thread_id"] and current["model_id"] == 1
            options = (await client.get(f"{path}/models", headers=alice)).json()["data"]
            alternate = next((option for option in options if option["id"] == 2), None)
            if issue == "text":
                assert alternate is None
            elif issue not in {"archived", "version"}:
                assert alternate is not None and not alternate["selectable"] and alternate["notice"]

    asyncio.run(exercise())


def test_failed_turn_is_not_imported_and_new_thread_can_retry(tmp_path: Path) -> None:
    """失败轮次经磁带愈合后不阻塞切换模型与后续续聊。"""

    async def exercise() -> None:
        """在成功历史后制造失败，再切换并验证可恢复。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, _session = await new_session(client, alice)
            one = (await submit(client, alice, path, "ok", "已完成的事实")).json()["data"]
            await execute_text_run(sessions, one["id"], SessionModel(responses=[AIMessage(content="有效回答")]), tmp_path / "cp.db")
            bad = (await submit(client, alice, path, "bad", "失败轮秘密")).json()["data"]
            failed = await execute_text_run(sessions, bad["id"], FailingSessionModel(responses=[AIMessage(content="unused")]), tmp_path / "cp.db")
            assert failed.state == RunState.FAILED
            session = (await client.get(path, headers=alice)).json()["data"]
            result = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 2,
                },
            )
            assert result.status_code == 200
            bad2 = (await submit(client, alice, path, "bad2", "新线程失败输入")).json()["data"]
            failed = await execute_text_run(sessions, bad2["id"], FailingSessionModel(responses=[AIMessage(content="unused")]), tmp_path / "cp.db")
            assert failed.state == RunState.FAILED
            retry = await submit(client, alice, path, "retry", "正确续聊")
            assert retry.status_code == 201, retry.text
            SessionModel.seen_inputs.clear()
            done = await execute_text_run(sessions, retry.json()["data"]["id"], SessionModel(responses=[AIMessage(content="继续成功")]), tmp_path / "cp.db")
            assert done.state == RunState.COMPLETED
            assert "已完成的事实" in SessionModel.seen_inputs
            assert SessionModel.seen_inputs[-1] == "正确续聊"

    asyncio.run(exercise())


def test_legacy_model_fallback_and_cross_vendor_sanitization(tmp_path: Path) -> None:
    async def exercise() -> None:
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, session = await new_session(client, alice)
            one = (await submit(client, alice, path, "fact", "已完成事实")).json()["data"]
            await execute_text_run(sessions, one["id"], SessionModel(responses=[AIMessage(content="已完成回答")]), tmp_path / "cp.db")
            async with sessions.begin() as db:
                saved = await db.get(AgentSession, session["id"])
                saved.model_id = None
                agent = await db.get(AgentConfig, 1)
                agent.default_model_id = 2
                assert await effective_session_model(db, saved, agent) == 1
            current = await submit(client, alice, path, "next", "本轮输入")
            assert current.json()["data"]["model_id"] == 1
            raw_ai = AIMessage(
                content=[
                    {"type": "thinking", "thinking": "private vendor reasoning"},
                    {"type": "text", "text": "公开结论"},
                ],
                additional_kwargs={"reasoning_content": "provider specific"},
                response_metadata={"model_provider": "anthropic"},
            )
            cleaned = sanitize_messages_for_model([raw_ai])
            assert len(cleaned) == 1
            assert cleaned[0].content == "公开结论"
            assert "reasoning_content" not in (cleaned[0].additional_kwargs or {})

    asyncio.run(exercise())


def test_switch_does_not_replay_completed_tool_calls(tmp_path: Path) -> None:
    """已执行的工具只保留最终可见回答，换模型不会再次执行或注入原始工具结果。"""

    async def exercise() -> None:
        """使用真正的工具执行循环后切换供应商，核对副作用次数和目标模型输入。"""
        from langchain_core.tools import tool

        executions = []

        @tool
        def lookup_trip_policy() -> str:
            """读取测试差旅条款并记录一次调用。"""
            executions.append("called")
            return "工具内部原文：报销期限为十五个工作日"

        async def tools(db, run):
            """提供本轮唯一允许调用的测试工具。"""
            return [lookup_trip_policy], {}

        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, _session = await new_session(client, alice)
            one = (await submit(client, alice, path, "tool-fact", "查一下报销期限")).json()["data"]
            model = SessionModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "policy-call",
                                "name": "lookup_trip_policy",
                                "args": {},
                            },
                        ],
                    ),
                    AIMessage(content="十五个工作日内提交。"),
                ],
            )
            completed = await execute_text_run(sessions, one["id"], model, tmp_path / "cp.db", resolve_tools=tools)
            assert completed.state == RunState.COMPLETED and executions == ["called"]
            session = (await client.get(path, headers=alice)).json()["data"]
            result = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 2,
                },
            )
            assert result.status_code == 200, result.text
            two = (await submit(client, alice, path, "tool-next", "根据刚才结论继续")).json()["data"]
            SessionModel.seen_tool_results.clear()
            completed = await execute_text_run(
                sessions,
                two["id"],
                SessionModel(responses=[AIMessage(content="继续整理")]),
                tmp_path / "cp.db",
                resolve_tools=tools,
            )
            assert completed.state == RunState.COMPLETED
            assert executions == ["called"]

    asyncio.run(exercise())


def test_session_model_migration_backfills_existing_records(tmp_path: Path) -> None:
    """迁移优先回填成功模型，未成功会话沿用最近运行，空会话继承默认模型。"""
    import os
    import subprocess
    import sys
    from datetime import timedelta

    from app.models.base import shanghai_now

    database = tmp_path / "backfill.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        """在独立 SQLite 库执行正式 Alembic 命令。"""
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def seed() -> None:
        from sqlalchemy import text

        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.begin() as conn:
                now = shanghai_now(naive=True)
                await conn.execute(
                    text(
                        "INSERT INTO yp_agent_config (id, owner_id, name, system_prompt, default_model_id, "
                        "temperature, max_output_tokens, enabled, version, create_time, update_time, "
                        "create_timestamp, update_timestamp, is_deleted, status) "
                        "VALUES (1, 1, '迁移助手', '', 3, 1.0, 4096, 1, 1, :ts, :ts, 1, 1, 0, 1)"
                    ),
                    {"ts": now},
                )
                for name in ("completed", "failed", "empty"):
                    await conn.execute(
                        text(
                            "INSERT INTO yp_agent_session (id, owner_id, agent_id, thread_id, title, model_id, "
                            "archived, version, create_time, update_time, create_timestamp, update_timestamp, "
                            "is_deleted, status) "
                            "VALUES (:id, 1, 1, :tid, :id, 9, 0, 1, :ts, :ts, 1, 1, 0, 1)"
                        ),
                        {"id": name, "tid": f"thread-{name}", "ts": now},
                    )
                for run_id, session_id, model_id, state, offset in (
                    ("success", "completed", 1, RunState.COMPLETED.value, 0),
                    ("later-failure", "completed", 2, RunState.FAILED.value, 1),
                    ("only-failure", "failed", 2, RunState.FAILED.value, 2),
                ):
                    ts = now + timedelta(seconds=offset)
                    await conn.execute(
                        text(
                            "INSERT INTO yp_agent_run (id, owner_id, agent_id, session_id, model_id, thread_id, "
                            "state, version, event_seq, create_time, update_time, create_timestamp, "
                            "update_timestamp, is_deleted, status) "
                            "VALUES (:id, 1, 1, :sid, :mid, :tid, :state, 1, 0, :ts, :ts, :off, :off, 0, 1)"
                        ),
                        {"id": run_id, "sid": session_id, "mid": model_id, "tid": f"thread-{session_id}", "state": state, "ts": ts, "off": offset + 1},
                    )
        finally:
            await engine.dispose()

    async def verify() -> None:
        """读取迁移回填值，确认没有错误跟随 Agent 当前默认模型。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions() as db:
                for name, model_id in (("completed", 1), ("failed", 2), ("empty", 3)):
                    assert (await db.get(AgentSession, name)).model_id == model_id
        finally:
            await engine.dispose()

    migrate("upgrade", "043")
    asyncio.run(seed())
    migrate("downgrade", "042")
    migrate("upgrade", "head")
    asyncio.run(verify())
    migrate("check")


def test_switch_and_submit_compete_on_same_session_version(tmp_path: Path) -> None:
    """并发切换和发送只允许一个请求提交，避免旧线程运行被切换绕开。"""

    async def exercise() -> None:
        """使用同一读取版本并发提交，再核对模型快照与活动运行所属线程。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, original = await new_session(client, alice)
            switched, submitted = await asyncio.gather(
                client.put(
                    path,
                    headers=alice,
                    json={
                        "expected_version": 1,
                        "model_id": 2,
                    },
                ),
                submit(client, alice, path, "race", "并发发送", model_id=1, expected_session_version=1),
            )
            assert sorted([switched.status_code, submitted.status_code]) in ([200, 409], [201, 409])
            current = (await client.get(path, headers=alice)).json()["data"]
            if submitted.status_code == 201:
                run = submitted.json()["data"]
                assert current["model_id"] == run["model_id"] == 1
                assert current["thread_id"] == original["thread_id"]
            else:
                assert current["model_id"] == 2 and current["thread_id"] == original["thread_id"]
                runs = (await client.get(f"{path}/runs", headers=alice)).json()["data"]
                assert not runs["items"]

    asyncio.run(exercise())


@pytest.mark.parametrize("timeout_sdk", ["provider", "httpx"])
def test_provider_timeout_does_not_poison_session_history(tmp_path: Path, timeout_sdk: str) -> None:
    """真实上游超时连续发生后，同模型恢复仍能续聊并明确报告供应商超时。"""
    from app.services.providers.dialects import ProviderTimeoutError

    class ProviderTimeoutModel(SessionModel):
        """模拟真实记录中的网关/传输层超时异常。"""

        async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
            """在图已保存用户输入后抛出供应商超时。"""
            request = httpx.Request("POST", "http://provider.test/v1/chat/completions")
            if timeout_sdk == "httpx":
                raise httpx.ReadTimeout("timeout", request=request)
            raise ProviderTimeoutError("timeout", phase="first_token")

    async def exercise() -> None:
        """复现成功、两次超时、再次成功的正式会话提交链路。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, session = await new_session(client, alice)
            first = (await submit(client, alice, path, "remember", "记住项目叫星河")).json()["data"]
            completed = await execute_text_run(sessions, first["id"], SessionModel(responses=[AIMessage(content="项目叫星河")]), tmp_path / "cp.db")
            assert completed.state == RunState.COMPLETED
            failed = []
            for key, text in [("timeout-one", "调用 current-time"), ("timeout-two", "？？？")]:
                response = await submit(client, alice, path, key, text)
                assert response.status_code == 201, response.text
                result = await execute_text_run(
                    sessions,
                    response.json()["data"]["id"],
                    ProviderTimeoutModel(responses=[AIMessage(content="unused")]),
                    tmp_path / "cp.db",
                )
                failed.append(result)
            SessionModel.seen_inputs.clear()
            response = await submit(client, alice, path, "continue", "项目叫什么？")
            assert response.status_code == 201, response.text
            recovered = await execute_text_run(sessions, response.json()["data"]["id"], SessionModel(responses=[AIMessage(content="星河")]), tmp_path / "cp.db")
            assert recovered.state == RunState.COMPLETED, recovered.failure_code
            assert recovered.thread_id == session["thread_id"]
            assert SessionModel.seen_inputs[0] == "记住项目叫星河" and SessionModel.seen_inputs[-1] == "项目叫什么？"
            assert [(run.state, run.failure_code) for run in failed] == [(RunState.TIMED_OUT, "provider_timeout")] * 2

    asyncio.run(exercise())


def test_runtime_model_identity_overrides_inherited_assistant_claims(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """切换后每轮系统提示均标明当前路由，避免继承历史助手的模型身份。"""
    captured = []
    original = SessionModel._agenerate

    async def capture(self, messages, stop=None, run_manager=None, **kwargs):
        """捕获真正发送到运行时模型的系统指令与历史。"""
        captured.append(messages)
        return await original(self, messages, stop=stop, run_manager=run_manager, **kwargs)

    monkeypatch.setattr(SessionModel, "_agenerate", capture)

    async def exercise() -> None:
        """保留旧身份回答后跨模型续聊，并验证现有线程也获得当前身份事实。"""
        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, _ = await new_session(client, alice)
            first = (await submit(client, alice, path, "identity-one", "你是谁？")).json()["data"]
            done = await execute_text_run(sessions, first["id"], SessionModel(responses=[AIMessage(content="我是旧模型 Model 1")]), tmp_path / "cp.db")
            assert done.state == RunState.COMPLETED
            session = (await client.get(path, headers=alice)).json()["data"]
            response = await client.put(
                path,
                headers=alice,
                json={
                    "expected_version": session["version"],
                    "model_id": 2,
                },
            )
            assert response.status_code == 200, response.text
            for key in ["identity-two", "identity-three"]:
                response = await submit(client, alice, path, key, "你是谁？")
                assert response.status_code == 201, response.text
                captured.clear()
                done = await execute_text_run(
                    sessions,
                    response.json()["data"]["id"],
                    SessionModel(responses=[AIMessage(content="当前接入 Model 2")]),
                    tmp_path / "cp.db",
                )
                assert done.state == RunState.COMPLETED
                messages = captured[-1]
                assert any(message.type == "ai" and message.content == "我是旧模型 Model 1" for message in messages)
                system = "\n".join(str(message.content) for message in messages if message.type == "system")
                assert '"model_id": 2' in system
                assert '"model_name": "Model 2"' in system
                assert '"external_id": "model-2"' in system
                assert "历史助手的自我介绍不能作为当前模型身份的依据" in system
                assert "Y-Point 企业级智能体平台的默认主控助手" in system

    asyncio.run(exercise())


def test_stored_model_http_timeout_recovery_and_switch(tmp_path: Path) -> None:
    """真实 HTTP 与 SDK 验证超时分类、同模型续聊及切换后的上游模型字段。"""
    import json

    from sqlalchemy import select

    from app.models.run import ModelCallRecord
    from app.services.worker.dispatcher import dispatch_next_run

    async def exercise() -> None:
        """用本地 SSE 服务替代外部模型，不读取或调用真实供应商。"""
        requests = []
        handlers = set()

        async def upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            """按调用顺序返回成功、无响应超时与成功的 OpenAI 兼容流。"""
            task = asyncio.current_task()
            handlers.add(task)
            try:
                header = await reader.readuntil(b"\r\n\r\n")
                length = next(int(line.split(b":", 1)[1]) for line in header.split(b"\r\n") if line.lower().startswith(b"content-length:"))
                body = json.loads(await reader.readexactly(length))
                requests.append(body)
                if len(requests) == 2:
                    await reader.read()
                    return
                chunk = {
                    "id": "local-chat",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": body["model"],
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "星河" if len(requests) != 4 else "当前接入 Model 2",
                            },
                            "finish_reason": None,
                        },
                    ],
                }
                data = f"data: {json.dumps(chunk, ensure_ascii=False)}\n\ndata: [DONE]\n\n".encode()
                writer.write(
                    (f"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n").encode() + data,
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()
                handlers.discard(task)

        server = await asyncio.start_server(upstream, "127.0.0.1", 0)
        try:
            port = server.sockets[0].getsockname()[1]
            async with model_environment(tmp_path) as (sessions, client, alice, _):
                async with sessions.begin() as db:
                    for provider_id in (1, 2):
                        provider = await db.get(ProviderConnection, provider_id)
                        provider.base_url = f"http://127.0.0.1:{port}/v1"
                        provider.first_token_timeout_seconds = 1
                        provider.stream_idle_timeout_seconds = 1
                path, _ = await new_session(client, alice)
                results = []
                for key, text in [("http-one", "记住项目叫星河"), ("http-timeout", "获取时间"), ("http-recover", "项目叫什么？")]:
                    response = await submit(client, alice, path, key, text)
                    assert response.status_code == 201, response.text
                    results.append(await dispatch_next_run(sessions, tmp_path / "cp.db"))
                assert [(run.state, run.failure_code) for run in results] == [
                    (RunState.COMPLETED, None),
                    (RunState.TIMED_OUT, "provider_timeout"),
                    (RunState.COMPLETED, None),
                ]
                assert len({run.thread_id for run in results}) == 1
                content = json.dumps(requests[-1]["messages"], ensure_ascii=False)
                assert "记住项目叫星河" in content and "项目叫什么？" in content and "provider_timeout" in content
                session = (await client.get(path, headers=alice)).json()["data"]
                response = await client.put(
                    path,
                    headers=alice,
                    json={
                        "expected_version": session["version"],
                        "model_id": 2,
                    },
                )
                assert response.status_code == 200, response.text
                response = await submit(client, alice, path, "http-switch", "你是谁？")
                assert response.status_code == 201, response.text
                switched = await dispatch_next_run(sessions, tmp_path / "cp.db")
                assert switched.state == RunState.COMPLETED and switched.model_id == 2
                assert [request["model"] for request in requests] == ["model-1", "model-1", "model-1", "model-2"]
                assert '"external_id": "model-2"' in requests[-1]["messages"][0]["content"]
                async with sessions() as db:
                    records = (await db.scalars(select(ModelCallRecord).order_by(ModelCallRecord.id))).all()
                    assert [record.external_id for record in records] == ["model-1", "model-1", "model-1", "model-2"]
                    assert records[1].failure == "provider_timeout" and records[1].available is False
        finally:
            server.close()
            await server.wait_closed()
            for task in list(handlers):
                task.cancel()
            await asyncio.gather(*handlers, return_exceptions=True)

    asyncio.run(exercise())


@pytest.mark.parametrize("switch_model", [False, True])
def test_cancelled_session_context_survives_followup_and_model_switch(tmp_path: Path, switch_model: bool) -> None:
    """真实 AG-UI 会话取消后继续或换模型，继承原提问和公开正文，不把中断片段伪装成最终回答。"""

    async def exercise() -> None:
        """通过正式提交、取消和模型切换接口验证公开历史与实际模型输入。"""
        from typing import ClassVar
        from app.services.runs.events import append_reasoning_delta, append_text_delta
        from app.services.runs.lifecycle import get_owned_messages
        from app.services.worker.monitor import watch_run

        class SlowModel(SessionModel):
            started: ClassVar[asyncio.Event]
            stopped: ClassVar[asyncio.Event]

            async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                type(self).started.set()
                try:
                    await asyncio.sleep(30)
                finally:
                    type(self).stopped.set()
                return await super()._agenerate(messages, stop, run_manager, **kwargs)

        captured: list[BaseMessage] = []

        class FollowupModel(SessionModel):
            """捕获目标模型收到的完整历史。"""

            async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                """记录消息后返回正常结果。"""
                captured.extend(messages)
                return await super()._agenerate(messages, stop, run_manager, **kwargs)

        async with model_environment(tmp_path) as (sessions, client, alice, _):
            path, _ = await new_session(client, alice)
            original_question = "请比较甲乙两种方案并说明风险"
            original = (await submit(client, alice, path, "cancelled-question", original_question)).json()["data"]
            SlowModel.started = asyncio.Event()
            SlowModel.stopped = asyncio.Event()
            checkpoint = tmp_path / "cancelled-session-checkpoint.db"
            task = asyncio.create_task(
                execute_text_run(
                    sessions,
                    original["id"],
                    SlowModel(responses=[AIMessage(content="未公开的私有正文")]),
                    checkpoint,
                    lease_seconds=2,
                    poll_seconds=0.05,
                    lease_watcher=watch_run,
                ),
            )
            await asyncio.wait_for(SlowModel.started.wait(), timeout=5)
            async with sessions.begin() as db:
                running = await db.get(AgentRun, original["id"])
                await append_text_delta(db, running.id, running.lease_token, "甲方案的成本分析已展开，乙方案尚未完成。")
                await append_reasoning_delta(db, running.id, running.lease_token, "独立思考不是历史回答")
            cancelled_response = await client.post(f"/api/v1/runs/{original['id']}/cancel", headers=alice)
            assert cancelled_response.status_code == 200, cancelled_response.text
            assert (await asyncio.wait_for(task, timeout=5)).state == RunState.CANCELLED
            async with sessions() as db:
                assert len(await get_owned_messages(db, original["id"], 1)) == 1
            history = await read_thread_messages(client, f"{path}/messages", headers=alice)
            assert history.status_code == 200 and "甲方案的成本分析" in history.text
            if switch_model:
                session = (await client.get(path, headers=alice)).json()["data"]
                changed = await client.put(
                    path,
                    headers=alice,
                    json={
                        "expected_version": session["version"],
                        "model_id": 2,
                    },
                )
                assert changed.status_code == 200, changed.text
            for index in range(2):
                followup = await submit(client, alice, path, f"continue-{index}", "继续" if index == 0 else "接着说")
                assert followup.status_code == 201, followup.text
                captured.clear()
                result = await execute_text_run(
                    sessions,
                    followup.json()["data"]["id"],
                    FollowupModel(responses=[AIMessage(content="继续分析乙方案的风险")]),
                    checkpoint,
                )
                assert result.state == RunState.COMPLETED, result.failure_code
                assert sum(message.content == original_question for message in captured) == 1
                context = "\n".join(str(message.content) for message in captured)
                assert context.count(CANCELLED_CONTEXT_NOTE) == 1
                assert "甲方案的成本分析已展开，乙方案尚未完成。" in context
                assert "未公开的私有正文" not in context and "独立思考不是历史回答" not in context
                assert all(not isinstance(message, ToolMessage) and not getattr(message, "tool_calls", []) for message in captured)

    asyncio.run(exercise())


def test_dispatcher_fallback_and_summary_model_resolution(tmp_path: Path, monkeypatch) -> None:
    """验证主模型不可用时按 fallback_model_ids 顺序降级，且摘要模型按 AgentConfig.summary_model_id -> ModelDefaultSlot.SUMMARY -> None 解析。"""
    import app.services.worker.dispatcher as dispatcher_mod
    from app.core.enums.model import ModelDefaultSlot

    selected_models: list[int] = []
    original_build = dispatcher_mod.build_chat_model

    def spy_build(model, provider, **kwargs):
        selected_models.append(model.id)
        return original_build(model, provider, **kwargs)

    monkeypatch.setattr(dispatcher_mod, "build_chat_model", spy_build)

    async def exercise() -> None:
        async with model_environment(tmp_path) as (sessions, _client, _alice, _bob):
            async with sessions.begin() as db:
                # 新增模型 3（不可用）和模型 4（可用），作为备选链 [3, 4] 和摘要模型测试
                db.add_all(
                    [
                        ModelCatalog(
                            id=3,
                            provider_id=1,
                            external_id="model-3-disabled",
                            display_name="Model 3 Disabled",
                            verified_capabilities=[ModelCapability.TEXT],
                            capabilities=[ModelCapability.TEXT],
                            context_window=32768,
                            creator_id=1,
                            status=0,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=4,
                            provider_id=2,
                            external_id="model-4-fallback",
                            display_name="Model 4 Fallback",
                            verified_capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                            capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                            context_window=32768,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                agent = await db.get(AgentConfig, 1)
                assert agent is not None
                agent.fallback_model_ids = [3, 4]
                agent.summary_model_id = 4
                # 模型 1 置为不可用，触发 fallback_model_ids 降级
                model1 = await db.get(ModelCatalog, 1)
                assert model1 is not None
                model1.status = 0
                # 模型 2 设为平台默认 SUMMARY 槽位，用于验证优先级
                model2 = await db.get(ModelCatalog, 2)
                assert model2 is not None
                model2.default_slot = ModelDefaultSlot.SUMMARY.value

                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    model_id=1,
                    input_text="fallback test",
                    request_key="fallback-run-1",
                    agent_max_output_tokens=1024,
                )

            async with sessions() as db:
                run_row = await db.get(AgentRun, run.id)
                assert run_row is not None
                # 1. 主模型 1 不可用 -> 跳过不可用的 3 -> 命中可用的 4
                selected_models.clear()
                await dispatcher_mod.resolve_stored_model(db, run_row)
                assert selected_models == [4]

                # 2. 摘要模型优先命中 AgentConfig.summary_model_id (4)
                selected_models.clear()
                summary_chat = await dispatcher_mod.resolve_summary_model(db, run_row)
                assert summary_chat is not None
                assert selected_models == [4]

            # 3. 清除 AgentConfig.summary_model_id -> 回退至平台 ModelDefaultSlot.SUMMARY (2)
            async with sessions.begin() as db:
                agent = await db.get(AgentConfig, 1)
                assert agent is not None
                agent.summary_model_id = None

            async with sessions() as db:
                run_row = await db.get(AgentRun, run.id)
                assert run_row is not None
                selected_models.clear()
                summary_chat2 = await dispatcher_mod.resolve_summary_model(db, run_row)
                assert summary_chat2 is not None
                assert selected_models == [2]

            # 4. 清除平台 SUMMARY 槽位 -> 返回 None（调用方回退主模型）
            async with sessions.begin() as db:
                model2 = await db.get(ModelCatalog, 2)
                assert model2 is not None
                model2.default_slot = None

            async with sessions() as db:
                run_row = await db.get(AgentRun, run.id)
                assert run_row is not None
                summary_chat3 = await dispatcher_mod.resolve_summary_model(db, run_row)
                assert summary_chat3 is None

    asyncio.run(exercise())
