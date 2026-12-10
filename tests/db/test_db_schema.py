# -*- coding: utf-8 -*-
"""验证数据库全量迁移结构、缺失迁移检查与版本往返。"""

import asyncio
import json
import httpx
import os
import pytest
import sqlite3
import subprocess
import sys
from datetime import timedelta
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from pathlib import Path
from sqlalchemy import inspect, select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.services.artifacts import store as artifact_store
from app.core.config import get_config
from app.core.password import hash_password
from app.db.session import check_mapped_schema, get_db_session
from app.main import app
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.harness.graph import open_async_checkpointer
from app.services.runs.events import replay_events
from app.services.runs.lifecycle import (
    RunConflictError,
    acknowledge_cancel,
    claim_run,
    complete_run,
    create_run,
    get_owned_messages,
    heartbeat_run,
    request_cancel,
)
from app.services.worker.dispatcher import dispatch_next_run
from tests.support.ag_ui import submit_agent_run
from tests.support.paths import REPO_ROOT


"""验证数据库迁移结构与启动时的缺失迁移检查。"""






def test_startup_rejects_missing_artifact_column(tmp_path) -> None:
    """验证启动结构检查拒绝缺少产物字段的旧数据库。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：验证启动结构检查拒绝缺少产物字段的旧数据库。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'old-schema.db'}")
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
                await connection.execute(text("ALTER TABLE yp_artifact DROP COLUMN tool_result"))
                with pytest.raises(RuntimeError, match="yp_artifact.tool_result"):
                    await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_active_thread_migration_backfills_only_unfinished_runs(tmp_path: Path) -> None:
    """旧数据升级后只占用未终态线程，降级重升也保留这一规则。"""
    database = tmp_path / "active-thread-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        """在隔离测试环境执行指定 Alembic 迁移命令。"""
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def inspect_rows() -> None:
        """检查迁移后的活动线程占用记录与模型结构。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                rows = (await connection.execute(text("SELECT state, active_thread_id FROM yp_agent_run ORDER BY id"))).all()
                assert rows == [("queued", "shared-thread"), ("completed", None)]
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    migrate("upgrade", "027")

    async def seed() -> None:
        """准备隔离测试数据：旧数据升级后只占用未终态线程，降级重升也保留这一规则。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.begin() as connection:
                for run_id, state in (("a", "queued"), ("b", "completed")):
                    await connection.execute(
                        text(
                            "INSERT INTO yp_agent_run "
                            "(id, owner_id, thread_id, state, version, event_seq, "
                            "create_time, update_time, create_timestamp, update_timestamp) "
                            "VALUES (:id, 1, 'shared-thread', :state, 0, 1, "
                            "'2026-01-01 00:00:00', '2026-01-01 00:00:00', 1, 1)",
                        ),
                        {
                            "id": run_id,
                            "state": state,
                        },
                    )
        finally:
            await engine.dispose()

    asyncio.run(seed())
    migrate("upgrade", "028")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT state, active_thread_id FROM yp_agent_run ORDER BY id").fetchall() == [
            ("queued", "shared-thread"),
            ("completed", None),
        ]
    migrate("downgrade", "027")
    migrate("upgrade", "head")
    migrate("check")
    asyncio.run(inspect_rows())


async def _assert_tool_slot_processes(url: URL) -> None:
    """在同一隔离库让独立进程竞争名额，验证数据库方言下不会超卖。"""
    script = """
import asyncio, os
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from app.core.enums.tool import ToolLeaseKind
from app.services.tools.execution import acquire_tool_slot, ToolCapacityError
async def exercise():
    '''在独立进程中争抢数据库工具名额并报告结果。'''
    engine = create_async_engine(os.environ["YPOINT_SLOT_TEST_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            await acquire_tool_slot(db, 1, "same-run", ToolLeaseKind.CALL, 10)
        print("CLAIMED", flush=True)
    except ToolCapacityError:
        print("REJECTED", flush=True)
    finally:
        await engine.dispose()
asyncio.run(exercise())
"""
    env = {
        **os.environ,
        "YPOINT_SLOT_TEST_URL": url.render_as_string(hide_password=False),
        "TOOL_CALL_GLOBAL_LIMIT": "1",
        "TOOL_CALL_USER_LIMIT": "1",
        "TOOL_CALL_RUN_LIMIT": "1",
    }
    processes = [subprocess.Popen([sys.executable, "-c", script], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(2)]
    results = [await asyncio.to_thread(process.communicate, timeout=30) for process in processes]
    assert all(process.returncode == 0 for process in processes), "独立进程并发验收失败"
    assert sorted(output.strip().splitlines()[-1] for output, _ in results) == ["CLAIMED", "REJECTED"]


async def _exercise_isolated_migrations(
    backend: str,
    base_url: URL,
    admin_database: str | None,
    database_env_key: str,
    private_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """在隔离数据库验证迁移往返、运行争抢及 HTTP 与 worker 基础流程。"""
    name = f"yp_m3_schema_{uuid4().hex[:12]}"
    quote = "`" if backend == "mysql" else '"'
    identifier = f"{quote}{name}{quote}"
    create_sql = f"CREATE DATABASE {identifier}"
    if backend == "mysql":
        create_sql += " CHARACTER SET utf8mb4"
    admin_engine = create_async_engine(base_url.set(database=admin_database), isolation_level="AUTOCOMMIT")
    created = False
    try:
        async with admin_engine.connect() as connection:
            await connection.execute(text(create_sql))
        created = True
        env = os.environ.copy()
        env.update(
            {
                "DB_BACKEND": backend,
                database_env_key: name,
            },
        )
        root = REPO_ROOT
        for args in (("upgrade", "head"), ("downgrade", "-1"), ("upgrade", "head"), ("check",)):
            result = subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, capture_output=True, text=True)
            assert result.returncode == 0, result.stderr
        engine = create_async_engine(base_url.set(database=name))
        try:
            async with engine.connect() as connection:

                def verify(sync_connection) -> None:
                    """核对持久化结果：在隔离数据库验证迁移往返、运行争抢及 HTTP 与 worker 基础流程。"""
                    schema = inspect(sync_connection)
                    assert {"alembic_version", *Base.metadata.tables} <= set(schema.get_table_names())
                    for table in Base.metadata.sorted_tables:
                        columns = {column["name"]: column for column in schema.get_columns(table.name)}
                        assert {column.name for column in table.columns} == set(columns)
                        for column in table.columns:
                            if column.comment == "主键 ID":
                                assert columns[column.name]["comment"] == "主键 ID"
                                if backend == "mysql":
                                    assert columns[column.name]["autoincrement"] is True
                        assert not schema.get_foreign_keys(table.name)

                await connection.run_sync(verify)
                assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == "049"
                await connection.run_sync(check_mapped_schema)
            await _assert_tool_slot_processes(engine.url)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            artifact_id = str(uuid4())
            async with sessions.begin() as db:
                owner = Admin(username=f"m3-{uuid4().hex}", password=hash_password("StrongPassword123"), role="user")
                other = Admin(username=f"m3-{uuid4().hex}", password=hash_password("StrongPassword123"), role="user")
                db.add_all([owner, other])
                await db.flush()
                provider = ProviderConnection(
                    name="m3-test",
                    name_key="m3-test",
                    kind="openai_compatible",
                    base_url="http://localhost:11434/v1",
                    auth_type="none",
                    connect_timeout_seconds=5,
                    first_token_timeout_seconds=30,
                    stream_idle_timeout_seconds=30,
                    creator_id=owner.id,
                    status=1,
                    is_deleted=0,
                )
                db.add(provider)
                await db.flush()
                model = ModelCatalog(
                    provider_id=provider.id,
                    external_id="m3-test",
                    display_name="M3 test",
                    capabilities=["text"],
                    verified_capabilities=[],
                    capabilities_verified=False,
                    is_default=False,
                    creator_id=owner.id,
                    status=1,
                    is_deleted=0,
                )
                db.add(model)
                await db.flush()
                db.add(
                    Artifact(
                        id=artifact_id,
                        owner_id=owner.id,
                        filename="sample.txt",
                        media_type="text/plain",
                        byte_size=3,
                        sha256="0" * 64,
                        storage_key=uuid4().hex,
                        source="upload",
                        state="ready",
                        status=1,
                        is_deleted=0,
                    ),
                )
            async with sessions() as db:
                artifact = await db.scalar(select(Artifact).where(Artifact.id == artifact_id))
                assert artifact is not None and artifact.owner_id == owner.id
                assert artifact.filename == "sample.txt" and artifact.byte_size == 3
            async with sessions.begin() as db:
                run = await create_run(db, owner.id, request_key="m3-db-claim", input_text="test")

            async def try_claim() -> str:
                """在独立数据库事务中尝试领取同一运行。"""
                async with sessions.begin() as db:
                    try:
                        await claim_run(db, run.id)
                        return "claimed"
                    except RunConflictError:
                        return "conflict"

            assert sorted(await asyncio.gather(try_claim(), try_claim())) == ["claimed", "conflict"]
            async with sessions.begin() as db:
                claimed = await db.get(AgentRun, run.id)
                assert claimed is not None and claimed.state == "running" and claimed.lease_token
                assert claimed.lease_expires_at is not None and claimed.lease_expires_at.tzinfo is None
                remaining = claimed.lease_expires_at - shanghai_now(naive=True)
                assert timedelta(seconds=0) < remaining <= timedelta(seconds=32)
                lease_token = claimed.lease_token
            async with sessions.begin() as db:
                renewed = await heartbeat_run(db, run.id, lease_token)
                assert renewed.state == "running" and renewed.lease_expires_at > shanghai_now(naive=True)
            async with sessions.begin() as db:
                completed = await complete_run(db, run.id, lease_token, final_text="done")
                assert completed.state == "completed"
            async with sessions() as db:
                assert [event.sequence for event in await replay_events(db, run.id, owner.id)] == [1, 2, 3]
                assert [message.content for message in await get_owned_messages(db, run.id, owner.id)] == ["test", "done"]
            async with sessions.begin() as db:
                queued_cancel = await create_run(db, owner.id, request_key="m3-db-queued-cancel", input_text="cancel queued")
            async with sessions.begin() as db:
                assert (await request_cancel(db, queued_cancel.id, owner.id)).state == "cancelled"
            async with sessions.begin() as db:
                running_cancel = await create_run(db, owner.id, request_key="m3-db-running-cancel", input_text="cancel running")
            async with sessions.begin() as db:
                active = await claim_run(db, running_cancel.id)
                cancel_lease = active.lease_token
            async with sessions.begin() as db:
                assert (await request_cancel(db, running_cancel.id, owner.id)).state == "cancel_requested"
            async with sessions.begin() as db:
                assert (await acknowledge_cancel(db, running_cancel.id, cancel_lease)).state == "cancelled"

            async def test_session():
                """为 HTTP 测试注入隔离数据库会话。"""
                async with sessions() as db:
                    yield db

            class StaticModel(FakeMessagesListChatModel):
                def bind_tools(self, tools, *, tool_choice=None, **kwargs):
                    """兼容运行时工具绑定接口，并返回当前假模型。"""
                    return self

            async def resolve_model(db, run):
                """返回隔离测试使用的假模型，避免调用真实供应商。"""
                return StaticModel(responses=[AIMessage(content="database reply")])

            artifact_root = private_root / "artifacts"
            artifact_root.mkdir(mode=0o700)
            with monkeypatch.context() as patcher:
                patcher.setattr(artifact_store, "artifact_root", lambda *_args, **_kwargs: artifact_root)
                app.dependency_overrides[get_db_session] = test_session
                try:
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                        async def login(username: str) -> dict[str, str]:
                            """通过正式登录接口获取测试用户的访问令牌。"""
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

                        owned = await login(owner.username)
                        outsider = await login(other.username)
                        uploaded = await client.post(
                            "/api/v1/artifacts/uploads",
                            headers=owned,
                            files={
                                "files": ("sample.txt", b"isolated database", "text/plain"),
                            },
                        )
                        assert uploaded.status_code == 201, uploaded.text
                        file_id = uploaded.json()["data"][0]["id"]
                        assert (await client.get(f"/api/v1/artifacts/{file_id}", headers=outsider)).status_code == 404
                        downloaded = await client.get(f"/api/v1/artifacts/{file_id}/download", headers=owned)
                        assert downloaded.status_code == 200 and downloaded.content == b"isolated database"
                        agent_response = await client.post(
                            "/api/v1/agents",
                            headers=owned,
                            json={"name": "数据库协议验证", "default_model_id": model.id, "system_prompt": ""},
                        )
                        assert agent_response.status_code == 201, agent_response.text
                        agent_id = agent_response.json()["data"]["id"]
                        session_response = await client.post(f"/api/v1/agents/{agent_id}/sessions", headers=owned, json={"title": "数据库协议验证"})
                        session_id = session_response.json()["data"]["id"]
                        submit_path = f"/api/v1/agents/{agent_id}/sessions/{session_id}/runs"
                        created = await submit_agent_run(client,
                            submit_path,
                            headers=owned,
                            json={
                                "model_id": model.id,
                                "input_text": "database question",
                                "request_key": "http-run",
                            },
                        )
                        assert created.status_code == 201, created.text
                        run_id = created.json()["data"]["id"]
                        duplicate = await submit_agent_run(client,
                            submit_path,
                            headers=owned,
                            json={
                                "model_id": model.id,
                                "input_text": "database question",
                                "request_key": "http-run",
                            },
                        )
                        assert duplicate.status_code == 201 and duplicate.json()["data"]["id"] == run_id
                        assert (await client.get(f"/api/v1/runs/{run_id}", headers=outsider)).status_code == 404
                        checkpoint_path = private_root / "checkpoints.sqlite"
                        async with open_async_checkpointer(checkpoint_path) as checkpointer:
                            await checkpointer.setup()
                        result = await dispatch_next_run(sessions, checkpoint_path, resolve_model=resolve_model, lease_seconds=2, poll_seconds=0.1)
                        assert result is not None and result.id == run_id and result.state == "completed"
                        messages = await client.get(f"/api/v1/runs/{run_id}/messages", headers=owned)
                        assert messages.status_code == 200, messages.text
                        assert [item["content"] for item in messages.json()["data"]] == ["database question", "database reply"]
                        events = await client.get(f"/api/v1/runs/{run_id}/ag-ui/snapshot", headers=owned)
                        assert events.status_code == 200, events.text
                        protocol = [frame["event"] for frame in events.json()["data"]["events"]]
                        assert protocol[0]["type"] == "RUN_STARTED"
                        assert protocol[-1]["type"] == "RUN_FINISHED"
                        assert (await client.get(f"/api/v1/runs/{run_id}/ag-ui/snapshot", headers=outsider)).status_code == 404
                        removed = await client.delete(f"/api/v1/artifacts/{file_id}", headers=owned)
                        assert removed.status_code == 200, removed.text
                        assert (await client.get(f"/api/v1/artifacts/{file_id}/download", headers=owned)).status_code == 404
                finally:
                    app.dependency_overrides.pop(get_db_session, None)
        finally:
            await engine.dispose()
    finally:
        if created:
            async with admin_engine.connect() as connection:
                await connection.execute(text(f"DROP DATABASE {identifier}"))
        await admin_engine.dispose()


@pytest.mark.skipif(os.environ.get("YPOINT_TEST_MYSQL_M3") != "1", reason="需显式启用隔离 MySQL 迁移验收")
def test_mysql_m3_migrations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """在独立 MySQL 库验证迁移、并发领取及基础 HTTP/worker 链路。"""
    asyncio.run(_exercise_isolated_migrations("mysql", make_url(get_config().mysql_async_url), None, "MYSQL_DATABASE", tmp_path, monkeypatch))


@pytest.mark.skipif(os.environ.get("YPOINT_TEST_POSTGRES_M3") != "1", reason="需显式启用隔离 PostgreSQL 迁移验收")
def test_postgres_m3_migrations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """在独立 PostgreSQL 库验证迁移、并发领取及基础 HTTP/worker 链路。"""
    asyncio.run(_exercise_isolated_migrations("postgres", make_url(get_config().pg_async_url), "postgres", "POSTGRESQL_DATABASE", tmp_path, monkeypatch))


def test_multi_template_migration_preserves_legacy_and_guards_downgrade(tmp_path: Path) -> None:
    """历史文件名回填不改资源引用，多模板降级必须拒绝静默丢数据。"""
    database = tmp_path / "multi-template-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str, check: bool = True):
        """在临时数据库执行迁移，并捕获可预期的降级拒绝。"""
        return subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=root,
            env=env,
            check=check,
            capture_output=True,
            text=True,
        )

    migrate("upgrade", "044")
    with sqlite3.connect(database) as connection:
        connection.execute(
            "INSERT INTO yp_artifact "
            "(id, owner_id, filename, media_type, byte_size, sha256, storage_key, source, state, "
            "create_time, update_time, create_timestamp, update_timestamp) "
            "VALUES ('legacy', 1, '报告模板.DOCX', 'application/octet-stream', 1, 'hash', 'legacy', 'skill_resource', 'ready', "
            "'2026-11-05', '2026-11-05', 1, 1)",
        )
        connection.execute(
            "INSERT INTO yp_skill_template "
            "(skill_id, skill_version, artifact_id, fields_schema, create_time, update_time, create_timestamp, update_timestamp) "
            "VALUES (1, 2, 'legacy', '{}', '2026-11-05', '2026-11-05', 1, 1)",
        )
    migrate("upgrade", "045")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT template_key, artifact_id FROM yp_skill_template").fetchall() == [("报告模板.docx", "legacy")]
        connection.execute(
            "INSERT INTO yp_skill_template "
            "(skill_id, skill_version, template_key, artifact_id, fields_schema, "
            "create_time, update_time, create_timestamp, update_timestamp) "
            "VALUES (1, 2, 'other.docx', 'other', '{}', '2026-11-05', '2026-11-05', 1, 1)",
        )
    rejected = migrate("downgrade", "044", check=False)
    assert rejected.returncode != 0 and "不能无损降级" in rejected.stderr
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT count(*) FROM yp_skill_template").fetchone()[0] == 2
        assert connection.execute("SELECT version_num FROM alembic_version").fetchone()[0] == "045"
        connection.execute("DELETE FROM yp_skill_template WHERE template_key = 'other.docx'")
    migrate("downgrade", "044")
    migrate("upgrade", "045")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT template_key, artifact_id FROM yp_skill_template").fetchall() == [("报告模板.docx", "legacy")]


def test_skill_package_migration_guards_downgrade(tmp_path: Path) -> None:
    """新增包关联可检查一致性，存在草稿时不能降级丢弃用户文件索引。"""
    database = tmp_path / "skill-package-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str, check: bool = True):
        """只在隔离数据库上运行迁移命令。"""
        return subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=check, capture_output=True, text=True)

    migrate("upgrade", "046")
    with sqlite3.connect(database) as connection:
        connection.execute(
            "INSERT INTO yp_skill_draft "
            "(skill_id,revision,base_version,files,settings,create_time,update_time,create_timestamp,update_timestamp) "
            "VALUES (1,1,0,'{}','{}','2026-11-06','2026-11-06',1,1)",
        )
    rejected = migrate("downgrade", "045", check=False)
    assert rejected.returncode != 0 and "不能无损降级" in rejected.stderr
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT count(*) FROM yp_skill_draft").fetchone()[0] == 1
        assert connection.execute("SELECT version_num FROM alembic_version").fetchone()[0] == "046"
        connection.execute("DELETE FROM yp_skill_draft")
    migrate("downgrade", "045")
    migrate("upgrade", "head")
    migrate("check")


def test_alembic_ignores_only_independently_managed_checkpoint_tables(tmp_path: Path) -> None:
    """同库检查点表不应生成删除迁移，意外业务表和正常结构漂移仍必须被发现。"""
    database = tmp_path / "migration-scope.sqlite"
    environment = os.environ.copy()
    environment.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*arguments: str) -> subprocess.CompletedProcess:
        """在全新临时业务库执行真实 Alembic 命令并保留检查退出码。"""
        return subprocess.run(
            [sys.executable, "-m", "alembic", *arguments],
            cwd=root,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )

    assert migrate("upgrade", "098").returncode == 0
    assert migrate("downgrade", "054").returncode == 0
    upgraded = migrate("upgrade", "head")
    assert upgraded.returncode == 0, upgraded.stderr
    with sqlite3.connect(database) as connection:
        for table in ("checkpoint_migrations", "checkpoints", "checkpoint_blobs", "checkpoint_writes"):
            connection.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY)")
    clean = migrate("check")
    assert clean.returncode == 0, clean.stderr
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE yp_deployment_unexpected (id INTEGER PRIMARY KEY)")
    drift = migrate("check")
    assert drift.returncode != 0
    assert "yp_deployment_unexpected" in drift.stdout + drift.stderr
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM checkpoints").fetchone()[0] == 0


def test_drop_cost_budget_and_pricing_migration_roundtrip(tmp_path: Path) -> None:
    """验证 097 迁移可干净移除全部金额与定价列并支持无损降级重升。"""
    database = tmp_path / "cost-drop-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        """在隔离测试环境执行指定 Alembic 迁移命令。"""
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "096")
    migrate("upgrade", "097")

    async def verify_head_schema() -> None:
        """检查 097 结构与当前 ORM 完全一致。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    with sqlite3.connect(database) as connection:
        model_columns = {row[1] for row in connection.execute("PRAGMA table_info(yp_model_catalog)")}
        assert not ({"input_price", "output_price", "price_currency"} & model_columns)
        run_columns = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_run)")}
        assert not ({"max_estimated_cost", "estimated_cost", "cost_input_price", "cost_output_price", "cost_currency"} & run_columns)
    migrate("downgrade", "096")
    with sqlite3.connect(database) as connection:
        model_columns = {row[1] for row in connection.execute("PRAGMA table_info(yp_model_catalog)")}
        assert {"input_price", "output_price", "price_currency"} <= model_columns
        run_columns = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_run)")}
        assert {"max_estimated_cost", "estimated_cost", "cost_input_price", "cost_output_price", "cost_currency"} <= run_columns
    migrate("upgrade", "head")
    asyncio.run(verify_head_schema())


def test_skill_immutable_package_migration_104_roundtrip(tmp_path: Path) -> None:
    """验证 104 迁移干净移除在线草稿/脚本/文件明细表与 UserTool.skill_id，并支持可逆降级重升。"""
    database = tmp_path / "skill-104-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "103")
    migrate("upgrade", "104")

    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not ({"yp_skill_draft", "yp_skill_script", "yp_skill_version_file"} & tables)
        sv_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_skill_version)")}
        assert {"package_artifact_id", "allowed_tools", "has_scripts", "frontmatter_meta", "file_count", "total_bytes"} <= sv_cols
        assert "files" not in sv_cols
        tool_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_user_tool)")}
        assert "skill_id" not in tool_cols

    migrate("downgrade", "103")
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"yp_skill_draft", "yp_skill_script", "yp_skill_version_file"} <= tables
        sv_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_skill_version)")}
        assert "files" in sv_cols
        tool_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_user_tool)")}
        assert "skill_id" in tool_cols

    migrate("upgrade", "head")
    migrate("check")


def test_skill_migration_105_roundtrip(tmp_path: Path) -> None:
    """验证 105 迁移补齐 SkillVersion.description 回填与 RunSkill.activated 持久化激活列并可逆回滚。"""
    database = tmp_path / "skill-105-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "104")
    with sqlite3.connect(database) as connection:
        ts = "2026-12-09 00:00:00"
        audit_cols = "is_deleted, status, create_time, update_time, create_timestamp, update_timestamp"
        audit_vals = (0, 1, ts, ts, 1796745600, 1796745600)
        connection.execute(
            f"INSERT INTO yp_admin (id, username, password, role, is_tourist, token_version, {audit_cols}) "
            "VALUES (1, 'u1', 'x', 'user', 0, 0, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            f"INSERT INTO yp_skill (id, owner_id, name, description, visibility, enabled, current_version, {audit_cols}) "
            "VALUES (10, 1, 'demo-skill', '历史简介', 'private', 1, 1, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            "INSERT INTO yp_skill_version "
            "(id, skill_id, version, content_hash, package_artifact_id, manifest, allowed_tools, has_scripts, "
            f"frontmatter_meta, file_count, total_bytes, {audit_cols}) "
            "VALUES (100, 10, 1, 'abc', 'art-100', '[]', '[]', 0, '{}', 1, 10, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.commit()

    migrate("upgrade", "105")
    with sqlite3.connect(database) as connection:
        sv_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_skill_version)")}
        assert "description" in sv_cols
        desc = connection.execute("SELECT description FROM yp_skill_version WHERE id = 100").fetchone()[0]
        assert desc == "历史简介"
        rs_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_run_skill)")}
        assert "activated" in rs_cols

    migrate("downgrade", "104")
    with sqlite3.connect(database) as connection:
        sv_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_skill_version)")}
        assert "description" not in sv_cols
        rs_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_run_skill)")}
        assert "activated" not in rs_cols

    migrate("upgrade", "head")
    migrate("check")


def test_provider_gateway_migration_110_roundtrip(tmp_path: Path) -> None:
    """验证 110 迁移完成内网多模态推理网关表结构升级、历史回填及可逆降级重升。"""
    database = tmp_path / "provider-gateway-110-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "109")
    with sqlite3.connect(database) as connection:
        ts = "2026-12-10 00:00:00"
        audit_cols = "is_deleted, status, create_time, update_time, create_timestamp, update_timestamp"
        audit_vals = (0, 1, ts, ts, 1796832000, 1796832000)
        connection.execute(
            f"INSERT INTO yp_provider_connection "
            f"(id, name, name_key, kind, base_url, has_api_key, has_custom_headers, timeout_seconds, creator_id, {audit_cols}) "
            "VALUES (10, 'legacy-ollama', 'legacy-ollama', 'ollama', 'http://127.0.0.1:11434/v1', 0, 0, 15, 1, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            f"INSERT INTO yp_provider_connection "
            f"(id, name, name_key, kind, base_url, has_api_key, has_custom_headers, timeout_seconds, creator_id, {audit_cols}) "
            "VALUES (11, 'legacy-vllm', 'legacy-vllm', 'vllm', 'http://10.0.0.8:8000/v1', 1, 0, 90, 1, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            f"INSERT INTO yp_model_catalog "
            f"(id, provider_id, external_id, display_name, capabilities, verified_capabilities, capabilities_verified, "
            f"is_default, default_slot, creator_id, {audit_cols}) "
            "VALUES (100, 10, 'qwen3-32b', 'Qwen3 32B', '[\"text\",\"reasoning_summary\"]', "
            "'[\"text\",\"reasoning_summary\"]', 1, 1, 'global', 1, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.commit()

    migrate("upgrade", "110")
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_provider_retry_cooldown" not in tables
        assert "yp_model_endpoint" in tables

        provider_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_provider_connection)")}
        assert {
            "auth_type",
            "auth_config",
            "connect_timeout_seconds",
            "first_token_timeout_seconds",
            "stream_idle_timeout_seconds",
            "verify_ssl",
            "ca_bundle_path",
            "max_concurrency",
        } <= provider_cols
        assert not ({"api_version", "region", "timeout_seconds"} & provider_cols)

        p10 = connection.execute(
            "SELECT kind, auth_type, first_token_timeout_seconds FROM yp_provider_connection WHERE id = 10"
        ).fetchone()
        assert p10 == ("openai_compatible", "none", 30)
        p11 = connection.execute(
            "SELECT kind, auth_type, first_token_timeout_seconds FROM yp_provider_connection WHERE id = 11"
        ).fetchone()
        assert p11 == ("vllm", "bearer", 90)

        model_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_model_catalog)")}
        assert {
            "model_kind",
            "model_family",
            "max_output_tokens",
            "embedding_dimensions",
            "dialect_config",
        } <= model_cols

        m100 = connection.execute(
            "SELECT default_slot, capabilities, verified_capabilities, capabilities_verified, model_kind, model_family "
            "FROM yp_model_catalog WHERE id = 100"
        ).fetchone()
        assert m100[0] == "chat_default"
        assert json.loads(m100[1]) == ["text"]
        assert json.loads(m100[2]) == ["text"]
        assert bool(m100[3]) is True
        assert (m100[4], m100[5]) == ("chat", "general")

        endpoints = connection.execute(
            "SELECT model_id, provider_id, external_id, weight, priority, enabled, remark FROM yp_model_endpoint"
        ).fetchall()
        assert endpoints == [(100, 10, "qwen3-32b", 100, 0, 1, "主节点")]

        call_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_model_call_record)")}
        assert {"endpoint_id", "ttft_ms", "cached_input_tokens", "reasoning_tokens"} <= call_cols

    migrate("downgrade", "109")
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_provider_retry_cooldown" in tables
        assert "yp_model_endpoint" not in tables
        provider_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_provider_connection)")}
        assert {"api_version", "region", "timeout_seconds"} <= provider_cols
        slot = connection.execute("SELECT default_slot FROM yp_model_catalog WHERE id = 100").fetchone()[0]
        assert slot == "global"

    migrate("upgrade", "head")
    migrate("check")

    async def verify_head_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_head_schema())


def test_agent_revisions_migration_111_roundtrip(tmp_path: Path) -> None:
    """验证 111 迁移完成 yp_agent_revision 无损迁入、移除 yp_agent_share / yp_prompt_version、扩展 yp_agent_config 及可逆降级重升。"""
    database = tmp_path / "agent-revisions-111-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "110")
    with sqlite3.connect(database) as connection:
        ts = "2026-12-10 00:00:00"
        audit_cols = "is_deleted, status, create_time, update_time, create_timestamp, update_timestamp"
        audit_vals = (0, 1, ts, ts, 1796832000, 1796832000)
        connection.execute(
            f"INSERT INTO yp_agent_config "
            f"(id, owner_id, name, description, system_prompt, prompt_version, welcome_message, default_model_id, "
            f"temperature, max_output_tokens, thinking_mode, model_timeout_seconds, tool_timeout_seconds, "
            f"max_model_calls, max_tool_calls, max_total_tokens, enabled, is_system_default, builtin_capabilities, "
            f"version, {audit_cols}) "
            "VALUES (10, 1, '历史助手', '历史描述', '你是历史助手 v2', 2, '你好', 100, "
            "0.70, 2048, 'auto', 60, 30, 8, 12, 32000, 1, 0, '[\"code_execution\"]', "
            "2, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            f"INSERT INTO yp_agent_config "
            f"(id, owner_id, name, description, system_prompt, prompt_version, welcome_message, default_model_id, "
            f"temperature, max_output_tokens, thinking_mode, model_timeout_seconds, tool_timeout_seconds, "
            f"max_model_calls, max_tool_calls, max_total_tokens, enabled, is_system_default, builtin_capabilities, "
            f"version, {audit_cols}) "
            "VALUES (11, 1, '无历史版本助手', NULL, '基线指令', 1, NULL, NULL, "
            "1.00, NULL, 'auto', NULL, 60, NULL, NULL, NULL, 1, 0, '[]', "
            "1, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            f"INSERT INTO yp_agent_share (id, agent_id, user_id, {audit_cols}) "
            "VALUES (1, 10, 2, ?, ?, ?, ?, ?, ?)",
            audit_vals,
        )
        connection.execute(
            "INSERT INTO yp_prompt_version (agent_id, version, content, digest, editor_id, saved_at) "
            "VALUES (10, 1, '你是历史助手 v1', 'digest-v1', 1, '2026-12-09 10:00:00')"
        )
        connection.execute(
            "INSERT INTO yp_prompt_version (agent_id, version, content, digest, editor_id, saved_at) "
            "VALUES (10, 2, '你是历史助手 v2', 'digest-v2', 1, '2026-12-10 10:00:00')"
        )
        connection.commit()

    migrate("upgrade", "111")
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_agent_revision" in tables
        assert not ({"yp_agent_share", "yp_prompt_version", "yp_agent_grant"} & tables)

        agent_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_config)")}
        expected_new_cols = {
            "category",
            "tags",
            "published_revision",
            "summary_model_id",
            "fallback_model_ids",
            "delegation_card",
            "prompt_variables",
        }
        assert expected_new_cols <= agent_cols
        assert not ({"visibility", "forked_from_agent_id"} & agent_cols)

        pub_revs = connection.execute(
            "SELECT id, published_revision FROM yp_agent_config WHERE id IN (10, 11) ORDER BY id"
        ).fetchall()
        assert pub_revs == [(10, 2), (11, 1)]

        revs = connection.execute(
            "SELECT agent_id, revision, spec, spec_hash, prompt_content, prompt_digest "
            "FROM yp_agent_revision WHERE agent_id IN (10, 11) ORDER BY agent_id, revision"
        ).fetchall()
        assert len(revs) == 3
        assert (revs[0][0], revs[0][1], revs[0][4], revs[0][5]) == (10, 1, "你是历史助手 v1", "digest-v1")
        assert (revs[1][0], revs[1][1], revs[1][4], revs[1][5]) == (10, 2, "你是历史助手 v2", "digest-v2")
        assert (revs[2][0], revs[2][1], revs[2][4]) == (11, 1, "基线指令")
        for _aid, _rev, raw_spec, spec_hash, prompt_content, prompt_digest in revs:
            parsed_spec = json.loads(raw_spec)
            assert parsed_spec["system_prompt"] == prompt_content
            assert len(spec_hash) == 64
            assert prompt_digest

    migrate("downgrade", "110")
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"yp_agent_share", "yp_prompt_version"} <= tables
        assert not ({"yp_agent_grant", "yp_agent_revision"} & tables)

        pvs = connection.execute(
            "SELECT agent_id, version, content, digest FROM yp_prompt_version WHERE agent_id IN (10, 11) ORDER BY agent_id, version"
        ).fetchall()
        assert pvs[:2] == [
            (10, 1, "你是历史助手 v1", "digest-v1"),
            (10, 2, "你是历史助手 v2", "digest-v2"),
        ]
        assert pvs[2][:3] == (11, 1, "基线指令")

        agent_cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_config)")}
        assert not (expected_new_cols & agent_cols)

    migrate("upgrade", "head")
    migrate("check")

    async def verify_head_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_head_schema())


def test_artifacts_migration_113_roundtrip(tmp_path: Path) -> None:
    """113 迁移补齐产物复合索引与独立配额锁表、去重读取审计、清理废弃 source_artifact_id 并支持可逆降级。"""
    database = tmp_path / "artifacts-113.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)})

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=REPO_ROOT, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "112")
    with sqlite3.connect(database) as conn:
        conn.execute(
            "INSERT INTO yp_run_artifact_read (run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r1', 1, 'a1', '2026-12-10 00:00:00', '2026-12-10 00:00:00', 1, 1, 0, 1)"
        )
        conn.execute(
            "INSERT INTO yp_run_artifact_read (run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r1', 1, 'a1', '2026-12-10 00:00:01', '2026-12-10 00:00:01', 2, 2, 0, 1)"
        )
        conn.commit()

    migrate("upgrade", "113")
    with sqlite3.connect(database) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_artifact_owner_lock" in tables
        art_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_artifact)")}
        assert "source_artifact_id" not in art_cols
        art_indexes = {row[1] for row in conn.execute("PRAGMA index_list(yp_artifact)")}
        assert {
            "ix_yp_artifact_state_expires",
            "ix_yp_artifact_owner_quota",
            "ix_yp_artifact_owner_sha256",
            "ix_yp_artifact_owner_filename",
        } <= art_indexes
        read_count = conn.execute("SELECT COUNT(*) FROM yp_run_artifact_read WHERE run_id='r1' AND source_artifact_id='a1'").fetchone()[0]
        assert read_count == 1

    migrate("downgrade", "112")
    with sqlite3.connect(database) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_artifact_owner_lock" not in tables
        art_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_artifact)")}
        assert "source_artifact_id" in art_cols

    migrate("upgrade", "head")
    migrate("check")

    async def verify_head_schema_113() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_head_schema_113())


def test_multi_agent_orchestration_migration_114_roundtrip(tmp_path: Path) -> None:
    """验证 114 迁移在 yp_agent_run 上添加 workspace_mode 与 pending_steering_messages 及可逆降级重升。"""
    database = tmp_path / "orchestration-114-migration.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "113")
    with sqlite3.connect(database) as connection:
        ts = "2026-12-10 12:00:00"
        connection.execute(
            "INSERT INTO yp_agent_run (id, owner_id, thread_id, agent_builtin_capabilities, state, version, "
            "tool_timeout_seconds, require_mcp_approval, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r-113', 1, 't-113', '[]', 'queued', 0, 60, 0, ?, ?, 1, 1, 0, 1)",
            (ts, ts),
        )
        connection.commit()

    migrate("upgrade", "114")
    with sqlite3.connect(database) as connection:
        cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_run)")}
        assert {"workspace_mode", "pending_steering_messages"} <= cols
        row = connection.execute(
            "SELECT workspace_mode, pending_steering_messages FROM yp_agent_run WHERE id = 'r-113'"
        ).fetchone()
        assert row is not None
        assert row[0] == "shared"
        assert json.loads(row[1]) == []

    migrate("downgrade", "113")
    with sqlite3.connect(database) as connection:
        cols = {row[1] for row in connection.execute("PRAGMA table_info(yp_agent_run)")}
        assert not ({"workspace_mode", "pending_steering_messages"} & cols)
        assert connection.execute("SELECT state FROM yp_agent_run WHERE id = 'r-113'").fetchone() == ("queued",)

    migrate("upgrade", "head")
    migrate("check")

    async def verify_head_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_head_schema())
