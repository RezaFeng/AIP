# -*- coding: utf-8 -*-
"""验证私有 Agent 配置 CRUD、修订版本、所有权隔离与迁移。"""

import asyncio
import httpx
import os
import pytest
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any
from sqlalchemy import event, inspect, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import get_config
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig, AgentRevision
from app.models.auth import Admin, AuditEvent
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from tests.support.ag_ui import submit_agent_run
from tests.support.paths import REPO_ROOT


"""验证私有 Agent 配置接口、所有权和迁移。"""






def test_agent_config_migration(tmp_path: Path) -> None:
    """独立 SQLite 库验证新表迁移、回退及无外键结构。"""
    database = tmp_path / "agent-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT
    for args in (("upgrade", "head"), ("downgrade", "-1"), ("upgrade", "head"), ("check",)):
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def inspect_table() -> None:
        """确认迁移后的列和 ORM 声明一致。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:

                def inspect_schema(sync_connection) -> None:
                    """读取同步 SQLAlchemy Inspector 的表结构。"""
                    schema = inspect(sync_connection)
                    assert {column.name for column in AgentConfig.__table__.columns} == {column["name"] for column in schema.get_columns("yp_agent_config")}
                    assert schema.get_foreign_keys("yp_agent_config") == []
                    assert "yp_agent_grant" not in set(schema.get_table_names())
                    assert schema.get_foreign_keys("yp_agent_revision") == []
                    assert {column.name for column in AgentRevision.__table__.columns} == {column["name"] for column in schema.get_columns("yp_agent_revision")}

                await connection.run_sync(inspect_schema)
        finally:
            await engine.dispose()

    asyncio.run(inspect_table())


def test_agent_limits_backfill(tmp_path: Path) -> None:
    """已有 Agent 升级到 033 后保留配置并获得默认超时。"""
    database = tmp_path / "agent-limits-backfill.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "032"], cwd=root, env=env, check=True, capture_output=True, text=True)
    with sqlite3.connect(database) as connection:
        connection.execute(
            """INSERT INTO yp_agent_config (
                id, owner_id, name, system_prompt, default_model_id, temperature, max_output_tokens,
                enabled, version, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (1, 9, "旧配置", "保留系统指令", 3, 0.7, 1024, 1, 4, "2026-10-26 12:00:00", "2026-10-26 12:00:00", 1, 1, 0, 1),
        )
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], cwd=root, env=env, check=True, capture_output=True, text=True)
    with sqlite3.connect(database) as connection:
        row = connection.execute(
            """SELECT name, version, model_timeout_seconds, tool_timeout_seconds,
                max_model_calls, max_tool_calls, max_total_tokens
                FROM yp_agent_config WHERE id = 1""",
        ).fetchone()
    assert row == ("旧配置", 4, 120, 120, None, None, None)


def test_private_agent_crud(tmp_path: Path) -> None:
    """验证 Agent CRUD、模型门槛、用户隔离、版本保护和审计。"""

    async def exercise() -> None:
        """在独立业务库通过真实 HTTP 路由运行操作链。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'agents.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="agent-alice", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        Admin(id=2, username="agent-bob", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        Admin(id=3, username="agent-admin", password=hash_password("StrongPassword123"), role="admin", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="agent-provider",
                            name_key="agent-provider",
                            kind="openai_compatible",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="verified",
                            display_name="Verified",
                            capabilities=["text"],
                            verified_capabilities=["text"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=2,
                            provider_id=1,
                            external_id="unverified",
                            display_name="Unverified",
                            capabilities=["text"],
                            verified_capabilities=[],
                            capabilities_verified=False,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ],
                )

            async def test_session():
                """将接口会话切换到隔离数据库。"""
                async with sessions() as db:
                    yield db

            app.dependency_overrides[get_db_session] = test_session
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                    async def login(username: str) -> dict[str, str]:
                        """取得测试用户的 Bearer 请求头。"""
                        response = await client.post(
                            "/api/v1/auth/login",
                            json={
                                "identifier": username,
                                "password": "StrongPassword123",
                            },
                        )
                        assert response.status_code == 200, response.text
                        return {
                            "Authorization": f"Bearer {response.json()['data']['access_token']}",
                        }

                    alice, bob = await login("agent-alice"), await login("agent-bob")
                    admin = await login("agent-admin")
                    payload = {
                        "name": " 需求助手 ",
                        "default_model_id": 1,
                        "system_prompt": "只回答需求问题",
                        "temperature": "0.70",
                        "model_timeout_seconds": 60,
                        "tool_timeout_seconds": 30,
                        "max_model_calls": 3,
                        "max_tool_calls": 5,
                        "max_total_tokens": 10000,
                    }
                    assert (await client.post("/api/v1/agents", json=payload)).status_code == 401
                    invalid = await client.post(
                        "/api/v1/agents",
                        headers=alice,
                        json={
                            **payload,
                            "default_model_id": 2,
                        },
                    )
                    assert invalid.status_code == 409
                    too_large = await client.post(
                        "/api/v1/agents",
                        headers=alice,
                        json={
                            **payload,
                            "max_output_tokens": 9000,
                        },
                    )
                    assert too_large.status_code == 409
                    crowded = await client.post(
                        "/api/v1/agents",
                        headers=alice,
                        json={
                            **payload,
                            "max_output_tokens": 7500,
                        },
                    )
                    assert crowded.status_code == 409
                    for field, invalid_value in (
                        ("model_timeout_seconds", get_config().AGENT_MAX_MODEL_TIMEOUT_SECONDS + 1),
                        ("tool_timeout_seconds", 0),
                        ("max_model_calls", 2001),
                        ("max_tool_calls", 0),
                        ("max_total_tokens", 0),
                    ):
                        rejected = await client.post(
                            "/api/v1/agents",
                            headers=alice,
                            json={
                                **payload,
                                field: invalid_value,
                            },
                        )
                        assert rejected.status_code == 400, rejected.text
                    created = await client.post("/api/v1/agents", headers=alice, json=payload)
                    assert created.status_code == 201, created.text
                    agent = created.json()["data"]
                    assert agent["name"] == "需求助手" and agent["version"] == 1
                    assert agent["temperature"] == "0.70" and agent["enabled"] is True
                    assert agent["model_timeout_seconds"] == 60 and agent["tool_timeout_seconds"] == 30
                    assert agent["max_model_calls"] == 3 and agent["max_tool_calls"] == 5
                    assert agent["max_total_tokens"] == 10000
                    agent_id = agent["id"]
                    assert (
                        await client.put(
                            "/api/v1/models/1",
                            headers=admin,
                            json={
                                "status": 0,
                            },
                        )
                    ).status_code == 409
                    assert (await client.delete("/api/v1/models/1", headers=admin)).status_code == 409
                    assert (
                        await client.put(
                            "/api/v1/providers/1",
                            headers=admin,
                            json={
                                "status": 0,
                            },
                        )
                    ).status_code == 409
                    assert (
                        await client.put(
                            "/api/v1/models/1",
                            headers=admin,
                            json={
                                "external_id": "replacement",
                            },
                        )
                    ).status_code == 409
                    assert (
                        await client.put(
                            "/api/v1/providers/1",
                            headers=admin,
                            json={
                                "base_url": "http://localhost:11435/v1",
                            },
                        )
                    ).status_code == 200
                    assert (
                        await client.put(
                            "/api/v1/models/1",
                            headers=admin,
                            json={
                                "display_name": "Renamed",
                            },
                        )
                    ).status_code == 200
                    assert (await client.get(f"/api/v1/agents/{agent_id}", headers=bob)).status_code == 404
                    assert (
                        await client.put(
                            f"/api/v1/agents/{agent_id}",
                            headers=bob,
                            json={
                                "expected_version": 1,
                                "name": "steal",
                            },
                        )
                    ).status_code == 404
                    assert (await client.delete(f"/api/v1/agents/{agent_id}", headers=bob)).status_code == 404
                    assert (await client.get("/api/v1/agents", headers=bob)).json()["data"]["total"] == 0
                    listed = (await client.get("/api/v1/agents?page=1&page_size=1", headers=alice)).json()["data"]
                    assert listed["total"] == 1 and listed["items"][0]["id"] == agent_id
                    updated = await client.put(
                        f"/api/v1/agents/{agent_id}",
                        headers=alice,
                        json={
                            "expected_version": 1,
                            "description": "新版描述",
                            "enabled": False,
                            "max_model_calls": None,
                            "max_total_tokens": None,
                        },
                    )
                    assert updated.status_code == 200, updated.text
                    assert updated.json()["data"]["version"] == 2
                    assert updated.json()["data"]["max_model_calls"] is None
                    assert updated.json()["data"]["max_total_tokens"] is None
                    assert (
                        await client.put(
                            f"/api/v1/agents/{agent_id}",
                            headers=alice,
                            json={
                                "expected_version": 2,
                                "tool_timeout_seconds": None,
                            },
                        )
                    ).status_code == 400
                    assert (
                        await client.put(
                            f"/api/v1/agents/{agent_id}",
                            headers=alice,
                            json={
                                "expected_version": 1,
                                "name": "覆盖新版",
                            },
                        )
                    ).status_code == 409
                    assert (
                        await client.put(
                            f"/api/v1/agents/{agent_id}",
                            headers=alice,
                            json={
                                "expected_version": 2,
                                "default_model_id": 2,
                            },
                        )
                    ).status_code == 409
                    assert (
                        await client.put(
                            f"/api/v1/agents/{agent_id}",
                            headers=alice,
                            json={
                                "expected_version": 2,
                                "max_output_tokens": 9000,
                            },
                        )
                    ).status_code == 409
                    assert (await client.delete(f"/api/v1/agents/{agent_id}", headers=alice)).status_code == 200
                    assert (
                        await client.put(
                            "/api/v1/models/1",
                            headers=admin,
                            json={
                                "status": 0,
                            },
                        )
                    ).status_code == 200
                    assert (await client.delete("/api/v1/models/1", headers=admin)).status_code == 200
                    assert (await client.get(f"/api/v1/agents/{agent_id}", headers=alice)).status_code == 404
                    assert (await client.get("/api/v1/agents", headers=alice)).json()["data"]["total"] == 0
            finally:
                app.dependency_overrides.pop(get_db_session, None)
            async with sessions() as db:
                saved = await db.get(AgentConfig, agent_id)
                assert saved is not None and saved.is_deleted == 1 and saved.version == 3
                actions = (await db.scalars(select(AuditEvent.action).where(AuditEvent.target_id == agent_id))).all()
                assert {"agent.created", "agent.updated", "agent.deleted"} <= set(actions)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_agent_share_targets_and_owner_only_isolation(tmp_path: Path) -> None:
    """验证 /share-targets 查询与严格创建者隔离（非所有者对详情/编辑/删除/修订/绑定/引用一律 404）。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'owner-isolation.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=user_id, username=name, password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0)
                        for user_id, name in ((1, "iso-owner"), (2, "iso-other"))
                    ],
                )
                db.add(
                    ProviderConnection(
                        id=1,
                        name="iso-provider",
                        name_key="iso-provider",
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
                        external_id="verified",
                        display_name="Verified",
                        capabilities=["text", "tools"],
                        verified_capabilities=["text", "tools"],
                        capabilities_verified=True,
                        context_window=8192,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                async def login(name: str) -> dict[str, str]:
                    response = await client.post(
                        "/api/v1/auth/login",
                        json={"identifier": name, "password": "StrongPassword123"},
                    )
                    assert response.status_code == 200, response.text
                    return {"Authorization": f"Bearer {response.json()['data']['access_token']}"}

                owner, other = await login("iso-owner"), await login("iso-other")
                assert (await client.get("/api/v1/agents/share-targets", params={"query": "iso"})).status_code == 401
                targets = await client.get("/api/v1/agents/share-targets", headers=owner, params={"query": "iso-oth"})
                assert targets.status_code == 200
                assert targets.json()["data"] == [{"user_id": 2, "username": "iso-other"}]
                self_targets = await client.get("/api/v1/agents/share-targets", headers=other, params={"query": "iso-oth"})
                assert self_targets.json()["data"] == []

                created = await client.post(
                    "/api/v1/agents",
                    headers=owner,
                    json={"name": "Private Agent", "default_model_id": 1, "system_prompt": "owner-only-secret"},
                )
                assert created.status_code == 201, created.text
                agent_id = created.json()["data"]["id"]
                base = f"/api/v1/agents/{agent_id}"

                # 非所有者对智能体全部管理与运行接口严格隔离返回 404
                assert (await client.get(base, headers=other)).status_code == 404
                assert (await client.put(base, headers=other, json={"expected_version": 1, "name": "steal"})).status_code == 404
                assert (await client.delete(base, headers=other)).status_code == 404
                assert (await client.get(f"{base}/revisions", headers=other)).status_code == 404
                assert (await client.get(f"{base}/revisions/1", headers=other)).status_code == 404
                assert (
                    await client.post(f"{base}/revisions/publish", headers=other, json={"expected_version": 1})
                ).status_code == 404
                assert (
                    await client.post(f"{base}/revisions/1/rollback", headers=other, json={"expected_version": 1})
                ).status_code == 404
                assert (await client.get(f"{base}/bindings/health", headers=other)).status_code == 404
                assert (
                    await client.post(f"{base}/bindings/upgrade", headers=other, json={"expected_version": 1})
                ).status_code == 404
                assert agent_id not in [item["id"] for item in (await client.get("/api/v1/sessions/agents", headers=other)).json()["data"]]

                other_session = await client.post("/api/v1/sessions", headers=other, json={"title": "other"})
                assert other_session.status_code == 201
                other_session_id = other_session.json()["data"]["id"]
                assert (
                    await submit_agent_run(
                        client,
                        f"/api/v1/sessions/{other_session_id}/runs",
                        headers=other,
                        json={"input_text": "unauthorized mention", "mentioned_agent_ids": [agent_id]},
                    )
                ).status_code == 404
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_list_agents_zero_n_plus_one(tmp_path: Path) -> None:
    """分页查询 >= 5 个智能体时 SQL 查询数保持常数级（<= 8 条），验证零 N+1。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'zero-n1.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="n1-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="p1",
                            name_key="p1",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="m1",
                            display_name="M1",
                            capabilities=["text"],
                            verified_capabilities=["text"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "n1-owner", "password": "StrongPassword123"})
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}
                for i in range(6):
                    resp = await client.post(
                        "/api/v1/agents",
                        headers=headers,
                        json={"name": f"Agent-{i}", "default_model_id": 1, "system_prompt": f"prompt-{i}"},
                    )
                    assert resp.status_code == 201, resp.text

                sql_statements: list[str] = []

                def _count_sql(_conn, _cursor, statement, _parameters, _context, _executemany):
                    sql_statements.append(statement)

                event.listen(engine.sync_engine, "before_cursor_execute", _count_sql)
                try:
                    listed = await client.get("/api/v1/agents?page=1&page_size=20", headers=headers)
                    assert listed.status_code == 200
                    assert listed.json()["data"]["total"] == 6
                finally:
                    event.remove(engine.sync_engine, "before_cursor_execute", _count_sql)

                assert len(sql_statements) <= 8, f"Expected <= 8 SQL queries (zero N+1), got {len(sql_statements)}"
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_agent_revision_draft_publish_diff_and_rollback(tmp_path: Path) -> None:
    """验证草稿保存、正式发布、全配置结构化 Diff 与 O(1) 全配置回滚。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'revisions.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="rev-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="p1",
                            name_key="p1",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="m1",
                            display_name="M1",
                            capabilities=["text", "tools"],
                            verified_capabilities=["text", "tools"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "rev-owner", "password": "StrongPassword123"})
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}

                created = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={
                        "name": "修订测试助手",
                        "description": "初版描述",
                        "default_model_id": 1,
                        "system_prompt": "第一版系统指令",
                        "temperature": "0.50",
                    },
                )
                assert created.status_code == 201
                agent = created.json()["data"]
                agent_id = agent["id"]
                assert agent["prompt_version"] == 1 and agent["published_revision"] == 1

                # 1. 保存草稿（publish_immediately=False）：prompt_version=2 但 published_revision 仍为 1
                draft = await client.put(
                    f"/api/v1/agents/{agent_id}",
                    headers=headers,
                    json={
                        "expected_version": 1,
                        "description": "二版草稿描述",
                        "system_prompt": "第二版系统指令",
                        "temperature": "0.90",
                        "publish_immediately": False,
                        "change_note": "保存草稿",
                    },
                )
                assert draft.status_code == 200, draft.text
                draft_data = draft.json()["data"]
                assert draft_data["prompt_version"] == 2
                assert draft_data["published_revision"] == 1

                # 2. 正式发布草稿（规格与 v2 一致，直接推进 published_revision=2 而不生成重复修订行）
                published = await client.post(
                    f"/api/v1/agents/{agent_id}/revisions/publish",
                    headers=headers,
                    json={"expected_version": draft_data["version"], "change_note": "正式发布 v2"},
                )
                assert published.status_code == 200, published.text
                pub_data = published.json()["data"]
                assert pub_data["published_revision"] == pub_data["prompt_version"] == 2

                # 再次发布相同规格应保持幂等不增殖
                published_again = await client.post(
                    f"/api/v1/agents/{agent_id}/revisions/publish",
                    headers=headers,
                    json={"expected_version": pub_data["version"], "change_note": "重复发布"},
                )
                assert published_again.status_code == 200, published_again.text
                assert published_again.json()["data"]["published_revision"] == 2

                # 3. 查修订列表与带基准的详情 Diff
                revs = (await client.get(f"/api/v1/agents/{agent_id}/revisions", headers=headers)).json()["data"]
                assert revs["total"] == 2 and revs["published_revision"] == 2
                detail = (await client.get(f"/api/v1/agents/{agent_id}/revisions/2?base=1", headers=headers)).json()["data"]
                assert "-第一版系统指令\n+第二版系统指令" in detail["prompt_diff"]
                changed_fields = {item["field"] for item in detail["field_changes"]}
                assert {"description", "temperature"} <= changed_fields

                # 4. O(1) 全配置回滚至 v1 -> 生成 v3 并恢复全部字段
                rolled = await client.post(
                    f"/api/v1/agents/{agent_id}/revisions/1/rollback",
                    headers=headers,
                    json={"expected_version": published_again.json()["data"]["version"], "change_note": "回滚至 v1"},
                )
                assert rolled.status_code == 200, rolled.text
                rolled_data = rolled.json()["data"]
                assert rolled_data["system_prompt"] == "第一版系统指令"
                assert rolled_data["description"] == "初版描述"
                assert rolled_data["temperature"] == "0.50"
                assert rolled_data["published_revision"] == rolled_data["prompt_version"] == 3
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_agent_bindings_health_and_upgrade(tmp_path: Path) -> None:
    """验证过期 Skill/Tool 绑定健康检查（bindings/health）与一键升级（bindings/upgrade）。"""
    from app.models.skill import Skill, SkillVersion
    from app.models.tool import UserTool, UserToolVersion

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'bindings.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="bind-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="p1",
                            name_key="p1",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="m1",
                            display_name="M1",
                            capabilities=["text", "tools"],
                            verified_capabilities=["text", "tools"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        Skill(
                            id=10,
                            owner_id=1,
                            name="finance-skill",
                            description="财务核对",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                        ),
                        SkillVersion(
                            id=101,
                            skill_id=10,
                            version=1,
                            description="v1",
                            content_hash="a" * 64,
                            package_artifact_id=str(uuid4()),
                            manifest=[],
                        ),
                        UserTool(
                            id=20,
                            owner_id=1,
                            name="calc_tax",
                            display_name="税费计算",
                            description="计算税费",
                            kind="script",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                        ),
                        UserToolVersion(
                            id=201,
                            tool_id=20,
                            version=1,
                            content_hash="b" * 64,
                            input_schema={"type": "object", "properties": {}},
                            effect="read",
                            requires_approval=False,
                            verified=True,
                            script_language="python",
                            source_code="def run(args): return {}",
                        ),
                    ]
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "bind-owner", "password": "StrongPassword123"})
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}
                created = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={
                        "name": "依赖升级测试",
                        "default_model_id": 1,
                        "system_prompt": "p",
                        "skill_ids": [10],
                        "tool_ids": [20],
                    },
                )
                assert created.status_code == 201, created.text
                agent = created.json()["data"]
                agent_id = agent["id"]

                # 初始无过期绑定
                health0 = (await client.get(f"/api/v1/agents/{agent_id}/bindings/health", headers=headers)).json()["data"]
                assert health0["outdated_count"] == 0

                # 升级 Skill 与 Tool 至 v2
                async with sessions.begin() as db:
                    s = await db.get(Skill, 10)
                    t = await db.get(UserTool, 20)
                    assert s is not None and t is not None
                    s.current_version = 2
                    t.current_version = 2
                    db.add_all(
                        [
                            SkillVersion(
                                id=102,
                                skill_id=10,
                                version=2,
                                description="v2",
                                content_hash="c" * 64,
                                package_artifact_id=str(uuid4()),
                                manifest=[],
                            ),
                            UserToolVersion(
                                id=202,
                                tool_id=20,
                                version=2,
                                content_hash="d" * 64,
                                input_schema={"type": "object", "properties": {}},
                                effect="read",
                                requires_approval=False,
                                verified=True,
                                script_language="python",
                                source_code="def run(args): return {'v': 2}",
                            ),
                        ]
                    )

                health1 = (await client.get(f"/api/v1/agents/{agent_id}/bindings/health", headers=headers)).json()["data"]
                assert health1["outdated_count"] == 2
                assert {item["resource_type"] for item in health1["items"]} == {"skill", "tool"}

                upgraded = await client.post(
                    f"/api/v1/agents/{agent_id}/bindings/upgrade",
                    headers=headers,
                    json={"expected_version": agent["version"], "upgrade_skills": True, "upgrade_tools": True, "publish": True},
                )
                assert upgraded.status_code == 200, upgraded.text
                upgraded_data = upgraded.json()["data"]
                assert upgraded_data["upgraded_skills"] == 1
                assert upgraded_data["upgraded_tools"] == 1
                assert upgraded_data["agent"]["published_revision"] == 2

                health2 = (await client.get(f"/api/v1/agents/{agent_id}/bindings/health", headers=headers)).json()["data"]
                assert health2["outdated_count"] == 0
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_delete_agent_cancels_owner_active_runs_and_preserves_owner_history(tmp_path: Path) -> None:
    """删除智能体取消所有者的活动运行；删除后不可调用，仅所有者仍可读历史。"""
    from app.models.run import AgentRun
    from app.services.agents.access import can_invoke_agent, can_read_agent_history
    from app.services.runs.lifecycle import create_run

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'delete-cascade.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="del-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        Admin(id=2, username="del-other", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="p1",
                            name_key="p1",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="m1",
                            display_name="M1",
                            capabilities=["text"],
                            verified_capabilities=["text"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                owner_login = await client.post("/api/v1/auth/login", json={"identifier": "del-owner", "password": "StrongPassword123"})
                owner_headers = {"Authorization": f"Bearer {owner_login.json()['data']['access_token']}"}
                created = (
                    await client.post(
                        "/api/v1/agents",
                        headers=owner_headers,
                        json={"name": "待删智能体", "default_model_id": 1, "system_prompt": "p"},
                    )
                ).json()["data"]
                agent_id = created["id"]

                async with sessions.begin() as db:
                    owner_run = await create_run(
                        db,
                        1,
                        agent_id=agent_id,
                        model_id=1,
                        input_text="owner active",
                        request_key="del-owner-run",
                    )
                    owner_run_id = owner_run.id

                assert (await client.delete(f"/api/v1/agents/{agent_id}", headers=owner_headers)).status_code == 200

                async with sessions() as db:
                    assert (await db.get(AgentRun, owner_run_id)).state == "cancelled"
                    assert await can_invoke_agent(db, agent_id, 1) is False
                    assert await can_invoke_agent(db, agent_id, 2) is False
                    assert await can_read_agent_history(db, agent_id, 1) is True
                    assert await can_read_agent_history(db, agent_id, 2) is False
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_rollback_revalidates_deleted_or_disabled_dependencies(tmp_path: Path) -> None:
    """回滚历史版本时若目标模型、Skill、Tool 或 MCP 连接已停用/删除，应拒绝提交并返回 409。"""
    from app.models.mcp import McpConnection
    from app.models.skill import Skill, SkillVersion
    from app.models.tool import UserTool, UserToolVersion

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rollback-validate.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="rb-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="p1",
                            name_key="p1",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="m1",
                            display_name="M1",
                            capabilities=["text", "tools"],
                            verified_capabilities=["text", "tools"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=2,
                            provider_id=1,
                            external_id="m2",
                            display_name="M2",
                            capabilities=["text", "tools"],
                            verified_capabilities=["text", "tools"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        Skill(id=1, owner_id=1, name="rb-skill", description="s", visibility="private", enabled=True, current_version=1, is_deleted=0, status=1),
                        SkillVersion(skill_id=1, version=1, description="s", content_hash="h" * 64, package_artifact_id="art-1", manifest=[], allowed_tools=[], has_scripts=False, frontmatter_meta={}, file_count=1, total_bytes=10, is_deleted=0, status=1),
                        UserTool(id=1, owner_id=1, name="rb_tool", display_name="RBT", description="t", kind="script", visibility="private", enabled=True, current_version=1, is_deleted=0, status=1),
                        UserToolVersion(tool_id=1, version=1, content_hash="c" * 64, input_schema={"type": "object", "properties": {}}, effect="read", recovery_policy="safe", requires_approval=False, verified=True, requirements=[], environment_state="not_required", environment_image="py:3", script_language="python", source_code="print(1)", is_deleted=0, status=1),
                        McpConnection(id=1, owner_id=1, name="mcp1", config={"transport": "streamable_http", "url": "https://mcp.example/v1"}, enabled=True, is_deleted=0, status=1),
                    ]
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                token = (await client.post("/api/v1/auth/login", json={"identifier": "rb-owner", "password": "StrongPassword123"})).json()["data"]["access_token"]
                headers = {"Authorization": f"Bearer {token}"}

                created = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={
                        "name": "回滚校验助手",
                        "default_model_id": 2,
                        "system_prompt": "v1",
                        "skill_ids": [1],
                        "tool_ids": [1],
                        "mcp_connections": [{"connection_id": 1, "selection_mode": "all"}],
                    },
                )
                assert created.status_code == 201, created.text
                v1 = created.json()["data"]
                aid = v1["id"]

                v2 = (
                    await client.put(
                        f"/api/v1/agents/{aid}",
                        headers=headers,
                        json={
                            "expected_version": v1["version"],
                            "default_model_id": 1,
                            "system_prompt": "v2",
                            "skill_ids": [],
                            "tool_ids": [],
                            "mcp_connections": [],
                        },
                    )
                ).json()["data"]

                # 1. Skill 停用 -> 回滚 v1 被拒绝 (409)
                async with sessions.begin() as db:
                    s = await db.get(Skill, 1)
                    s.enabled = False
                assert (await client.post(f"/api/v1/agents/{aid}/revisions/1/rollback", headers=headers, json={"expected_version": v2["version"]})).status_code == 409

                # 恢复 Skill，停用 Tool -> 仍被拒绝 (409)
                async with sessions.begin() as db:
                    (await db.get(Skill, 1)).enabled = True
                    (await db.get(UserTool, 1)).enabled = False
                assert (await client.post(f"/api/v1/agents/{aid}/revisions/1/rollback", headers=headers, json={"expected_version": v2["version"]})).status_code == 409

                # 恢复 Tool，停用 MCP 连接 -> 仍被拒绝 (409)
                async with sessions.begin() as db:
                    (await db.get(UserTool, 1)).enabled = True
                    (await db.get(McpConnection, 1)).enabled = False
                assert (await client.post(f"/api/v1/agents/{aid}/revisions/1/rollback", headers=headers, json={"expected_version": v2["version"]})).status_code == 409

                # 恢复 MCP 连接，删除默认模型 m2 -> 仍被拒绝 (409)
                async with sessions.begin() as db:
                    (await db.get(McpConnection, 1)).enabled = True
                    (await db.get(ModelCatalog, 2)).is_deleted = 1
                assert (await client.post(f"/api/v1/agents/{aid}/revisions/1/rollback", headers=headers, json={"expected_version": v2["version"]})).status_code == 409

                # 全部依赖有效 -> 回滚成功 (200)
                async with sessions.begin() as db:
                    (await db.get(ModelCatalog, 2)).is_deleted = 0
                ok = await client.post(f"/api/v1/agents/{aid}/revisions/1/rollback", headers=headers, json={"expected_version": v2["version"]})
                assert ok.status_code == 200, ok.text
                assert ok.json()["data"]["default_model_id"] == 2
                assert ok.json()["data"]["skill_ids"] == [1]
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


def test_prompt_evaluation_renders_variables_and_loads_endpoints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """run_prompt_evaluation 应通过 load_model_endpoints 解析物理节点并使用 render_agent_prompt 渲染模板变量。"""
    from langchain_core.messages import AIMessage as LCAIMessage
    from app.services.agents import prompt_history as prompt_history_service

    captured: list[tuple[list[Any], list[Any] | None]] = []

    class FakeModel:
        async def ainvoke(self, messages):
            return LCAIMessage(content="ok")

    def fake_build_chat_model(model, provider, **kwargs):
        endpoints_arg = list(kwargs.get("endpoints") or ())

        class _Wrapper(FakeModel):
            async def ainvoke(self, messages):
                captured.append((endpoints_arg, list(messages)))
                return LCAIMessage(content="ok")

        return _Wrapper()

    monkeypatch.setattr(prompt_history_service, "build_chat_model", fake_build_chat_model)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'prompt-eval-vars.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def test_session():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="eval-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(id=1, name="p1", name_key="p1", kind="ollama", base_url="http://localhost:11434/v1", creator_id=1, status=1, is_deleted=0),
                        ModelCatalog(id=1, provider_id=1, external_id="m1", display_name="M1", capabilities=["text"], verified_capabilities=["text"], capabilities_verified=True, context_window=8192, creator_id=1, status=1, is_deleted=0),
                    ]
                )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                token = (await client.post("/api/v1/auth/login", json={"identifier": "eval-owner", "password": "StrongPassword123"})).json()["data"]["access_token"]
                headers = {"Authorization": f"Bearer {token}"}
                created = (
                    await client.post(
                        "/api/v1/agents",
                        headers=headers,
                        json={
                            "name": "变量评测助手",
                            "default_model_id": 1,
                            "system_prompt": "你好 {{user_name}} 我是 {{agent_name}} v1",
                            "prompt_variables": ["user_name", "agent_name"],
                        },
                    )
                ).json()["data"]
                aid = created["id"]
                await client.put(
                    f"/api/v1/agents/{aid}",
                    headers=headers,
                    json={
                        "expected_version": created["version"],
                        "system_prompt": "你好 {{user_name}} 我是 {{agent_name}} v2",
                    },
                )
                resp = await client.post(
                    f"/api/v1/agents/{aid}/prompts/evaluations",
                    headers=headers,
                    json={"base": 1, "candidate": 2, "samples": [{"question": "hi"}]},
                )
                assert resp.status_code == 201, resp.text
                endpoints, messages = captured[0]
                assert len(endpoints) == 1
                assert "你好 eval-owner 我是 变量评测助手" in str(messages[0].content)
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())
