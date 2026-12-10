# -*- coding: utf-8 -*-
"""验证私有文件上传校验、隔离下载、同会话生成产物复用与误读反馈。"""

import app.services.artifacts.codecs as artifact_codecs
import app.services.artifacts.context as message_attachments
import app.services.artifacts.store as artifact_store
import app.services.sandbox.sessions as sandbox_sessions_module
import app.services.tools.builtin.session_files as session_files
import app.services.tools.builtin.session_files as session_files_module
import asyncio
import hashlib
import httpx
import io
import json
import os
import pytest
import time
from datetime import timedelta
from decimal import Decimal
from fastapi import UploadFile
from io import BytesIO
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from pathlib import Path
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from zipfile import ZipFile
from app.api.v2 import artifacts as artifact_api
from app.api.v2 import runs as run_api
from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability, ProviderKind
from app.core.enums.run import RunEventType, RunState
from app.core.middleware import ArtifactUploadLimitMiddleware
from app.core.password import hash_password
from app.core.settings import ArtifactStorageSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.artifact import Artifact, ArtifactSource
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunArtifactRead
from app.models.session import AgentSession
from app.services.artifacts.codecs import ArtifactValidationError
from app.services.artifacts.context import load_message_artifacts, load_read_source_artifact_ids
from app.services.artifacts.store import prune_artifacts, stage_generated_artifact
from app.services.harness.engine import execute_text_run
from app.services.runs.events import replay_events
from app.services.runs.lifecycle import claim_run, complete_run, create_run, get_owned_messages
from app.services.tools.assembly import make_worker_tool_resolver
from tests.support.artifacts import (
    StaticCodeSandbox,
    build_docx_bytes,
    build_pdf_bytes,
    build_xlsx_bytes,
    save_test_upload as save_upload,
)


# ── test_artifacts ──

def office_bytes(kind: str) -> bytes:
    """构造只含必需结构的测试 Office 容器。"""
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("word/document.xml" if kind == "docx" else "xl/workbook.xml", "<root/>")
    return buffer.getvalue()


async def exercise_artifacts(database: Path, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """经真实 HTTP 路由验证批量上传与跨用户隔离。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add_all(
            [
                Admin(username="file-alice", mail="file-alice@example.com", password=hash_password("StrongPassword123"), role="user"),
                Admin(username="file-bob", mail="file-bob@example.com", password=hash_password("StrongPassword123"), role="user"),
            ],
        )

    async def test_session():
        """让 HTTP 测试使用隔离业务库。"""
        async with sessions() as db:
            yield db

    monkeypatch.setattr(artifact_store, "artifact_root", lambda *_args, **_kwargs: root)
    root.mkdir(mode=0o700)
    app.dependency_overrides[get_db_session] = test_session
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

            async def login(username: str) -> dict[str, str]:
                """返回指定用户的 Bearer 请求头。"""
                response = await client.post(
                    "/api/v2/auth/tokens",
                    json={
                        "identifier": username,
                        "password": "StrongPassword123",
                    },
                )
                assert response.status_code == 201, response.text
                return {
                    "Authorization": f"Bearer {response.json()['access_token']}",
                }

            alice = await login("file-alice")
            bob = await login("file-bob")
            payload = [
                ("files", ("notes.txt", "第一份记录".encode(), "text/plain")),
                ("files", ("report.docx", office_bytes("docx"), "application/octet-stream")),
                ("files", ("table.xlsx", office_bytes("xlsx"), "application/octet-stream")),
            ]
            assert (await client.post("/api/v2/artifacts", files=payload)).status_code == 401
            created = await client.post("/api/v2/artifacts", headers=alice, files=payload)
            assert created.status_code == 201, created.text
            artifacts = created.json()
            assert len(artifacts) == 3 and all("storage_key" not in item and "owner_id" not in item for item in artifacts)
            with monkeypatch.context() as patcher:
                config = get_config()
                patcher.setattr(config, "ARTIFACT_UPLOAD_MAX_BYTES", 20 * 1024 * 1024)
                patcher.setattr(config, "ARTIFACT_RETENTION_DAYS", 30)
                patcher.setattr(config, "ARTIFACT_REQUIRE_MALWARE_SCAN", False)
                patcher.setattr(config, "ARTIFACT_OWNER_MAX_FILES", 3)
                patcher.setattr(config, "ARTIFACT_OWNER_MAX_BYTES", 1024 * 1024)
                quota_rejected = await client.post(
                    "/api/v2/artifacts",
                    headers=alice,
                    files={
                        "files": ("over-quota.txt", b"new file", "text/plain"),
                    },
                )
                assert quota_rejected.status_code == 400
                async with sessions() as db:
                    stored = (await db.scalars(select(Artifact))).all()
                    assert {path.name for path in root.iterdir()} == {item.storage_key for item in stored}
            for item, (_, (_, content, _)) in zip(artifacts, payload, strict=True):
                artifact_id = item["id"]
                assert (await client.get(f"/api/v2/artifacts/{artifact_id}", headers=bob)).status_code == 404
                assert (await client.get(f"/api/v2/artifacts/{artifact_id}/content", headers=bob)).status_code == 404
                assert (await client.get(f"/api/v2/artifacts/{artifact_id}", headers=alice)).status_code == 200
                downloaded = await client.get(f"/api/v2/artifacts/{artifact_id}/content", headers=alice)
                assert downloaded.status_code == 200 and downloaded.content == content
                assert downloaded.headers["x-content-type-options"] == "nosniff"
            invalid = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files=[("files", ("valid.txt", b"safe", "text/plain")), ("files", ("fake.pdf", b"not a pdf", "application/pdf"))],
            )
            assert invalid.status_code == 400
            with monkeypatch.context() as patcher:
                attempted = []
                original_delete = artifact_store.delete_blob

                async def flaky_delete(storage_root: Path, key: str, **kwargs) -> None:
                    """模拟首个文件清理失败，后续文件仍可继续清理。"""
                    attempted.append(key)
                    if len(attempted) == 1:
                        raise OSError("object store unavailable")
                    await original_delete(storage_root, key, **kwargs)

                patcher.setattr(artifact_store, "delete_blob", flaky_delete)
                rolled_back = await client.post(
                    "/api/v2/artifacts",
                    headers=alice,
                    files=[
                        ("files", ("first.txt", b"first", "text/plain")),
                        ("files", ("second.txt", b"second", "text/plain")),
                        ("files", ("fake.pdf", b"not a pdf", "application/pdf")),
                    ],
                )
                assert rolled_back.status_code == 400
                assert len(attempted) == 2
                async with sessions() as db:
                    stored = (await db.scalars(select(Artifact))).all()
                    assert {path.name for path in root.iterdir()} == {item.storage_key for item in stored}
            disguised = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files={
                    "files": ("fake.docx", office_bytes("xlsx"), "application/octet-stream"),
                },
            )
            assert disguised.status_code == 400
            binary_text = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files={
                    "files": ("binary.txt", b"text\x00binary", "text/plain"),
                },
            )
            assert binary_text.status_code == 400
            truncated_pdf = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files={
                    "files": ("truncated.pdf", b"%PDF-1.7\nmissing trailer", "application/pdf"),
                },
            )
            assert truncated_pdf.status_code == 400
            duplicate_office = BytesIO()
            with ZipFile(duplicate_office, "w") as archive:
                archive.writestr("[Content_Types].xml", "<Types/>")
                archive.writestr("word/document.xml", "<root/>")
                archive.writestr("word/document.xml", "<root/>")
            duplicated = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files={
                    "files": ("duplicate.docx", duplicate_office.getvalue(), "application/octet-stream"),
                },
            )
            assert duplicated.status_code == 400
            too_many = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files=[("files", (f"{index}.txt", b"ok", "text/plain")) for index in range(6)],
            )
            assert too_many.status_code == 400
            oversized = await client.post(
                "/api/v2/artifacts",
                headers=alice,
                files={
                    "files": ("large.txt", b"a" * (20 * 1024 * 1024 + 1), "text/plain"),
                },
            )
            assert oversized.status_code in {400, 413}
            rejected_early = await client.post(
                "/api/v2/artifacts",
                headers={
                    **alice,
                    "Content-Length": str(102 * 1024 * 1024),
                },
                content=b"small",
            )
            assert rejected_early.status_code == 413
            first_id = artifacts[0]["id"]
            assert (await client.post(f"/api/v2/artifacts/{first_id}/delete", headers=bob)).status_code == 404
            assert (await client.post(f"/api/v2/artifacts/{first_id}/delete", headers=alice)).status_code == 204
            assert (await client.get(f"/api/v2/artifacts/{first_id}/content", headers=alice)).status_code == 404
            async with sessions() as db:
                rows = (await db.scalars(select(Artifact))).all()
                assert len(rows) == 3
                assert {item.storage_key for item in rows if item.state == "ready"} == {path.name for path in root.iterdir()}

            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="制作汇总")
                claimed = await claim_run(db, run.id)
            generated = await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "summary.txt", b"summary", root)
            repeated = await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "summary.txt", b"summary", root)
            assert repeated.id == generated.id and generated.source == "generated"
            with pytest.raises(ArtifactValidationError):
                await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "summary.txt", b"changed", root)
            async with sessions.begin() as db:
                await complete_run(db, run.id, claimed.lease_token, checkpoint_id="complete", final_text="汇总完成")
            async with sessions() as db:
                events = await replay_events(db, run.id, 1)
                assert [(event.event_type, event.artifact_id) for event in events if event.artifact_id] == [("artifact_published", generated.id)]
            listed = await client.get(f"/api/v2/runs/{run.id}/artifacts", headers=alice)
            assert listed.status_code == 200 and [item["id"] for item in listed.json()] == [generated.id]
            assert (await client.get(f"/api/v2/runs/{run.id}/artifacts", headers=bob)).status_code == 404

            paged = await client.get("/api/v2/artifacts", headers=alice, params={"run_id": run.id})
            assert paged.status_code == 200 and [item["id"] for item in paged.json()["items"]] == [generated.id]

            async with sessions.begin() as db:
                stored = await db.get(Artifact, generated.id)
                stored.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            assert (await client.get(f"/api/v2/artifacts/{generated.id}/content", headers=alice)).status_code == 404
            orphan = root / ("a" * 32)
            orphan.write_bytes(b"orphan")
            os.utime(orphan, (time.time() - 7200, time.time() - 7200))
            fresh = root / ("b" * 32)
            fresh.write_bytes(b"fresh")
            expired_count, orphan_count = await prune_artifacts(sessions, root)
            assert expired_count == 1 and orphan_count == 1
            assert not orphan.exists() and fresh.exists() and not (root / generated.storage_key).exists()
            assert (await client.get(f"/api/v2/runs/{run.id}/artifacts", headers=alice)).json() == []
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


def test_artifact_upload_and_download(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """执行隔离的文件接口回归。"""
    import asyncio

    asyncio.run(exercise_artifacts(tmp_path / "artifacts.db", tmp_path / "private", monkeypatch))


def test_local_orphan_scan_passes_referenced_batches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """前几个旧文件仍被引用时，有限删除批量也能找到后面的孤儿。"""
    import asyncio

    async def exercise() -> None:
        """在隔离环境执行异步场景：前几个旧文件仍被引用时，有限删除批量也能找到后面的孤儿。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'orphans.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "private"
        root.mkdir(mode=0o700)
        keys = [str(index) * 32 for index in range(1, 4)]
        referenced = [root / key for key in keys[:2]]
        orphan = root / keys[2]
        unrelated = root / "notes.tmp"
        temporary = root / ("." + "4" * 32 + ".tmp")
        paths = [referenced[0], unrelated, referenced[1], orphan, temporary]
        for path in paths:
            path.write_bytes(b"old")
            os.utime(path, (time.time() - 7200, time.time() - 7200))
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                for index, key in enumerate(keys[:2], start=1):
                    db.add(
                        Artifact(
                            id=f"00000000-0000-4000-8000-{index:012d}",
                            owner_id=1,
                            filename=f"{index}.txt",
                            media_type="text/plain",
                            byte_size=3,
                            sha256="0" * 64,
                            storage_key=key,
                            source="upload",
                            state="ready",
                            status=1,
                            is_deleted=0,
                        ),
                    )

            original_iterdir = Path.iterdir

            def ordered_iterdir(path: Path):
                """固定目录扫描顺序以复现已引用文件阻塞孤儿清理的边界。"""
                return iter(paths) if path == root else original_iterdir(path)

            with monkeypatch.context() as patcher:
                patcher.setattr(Path, "iterdir", ordered_iterdir)
                assert await prune_artifacts(sessions, root, limit=1) == (0, 1)
                assert not orphan.exists() and all(path.exists() for path in referenced)
                assert unrelated.exists() and temporary.exists()
                assert await prune_artifacts(sessions, root, limit=1) == (0, 1)
                assert not temporary.exists() and unrelated.exists()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.skipif(os.environ.get("YPOINT_TEST_MYSQL_M3") != "1", reason="需显式启用隔离 MySQL 配额验收")
@pytest.mark.parametrize("max_files,max_bytes", [(1, 1024), (10, 3)])
def test_mysql_concurrent_artifact_quota(monkeypatch: pytest.MonkeyPatch, max_files: int, max_bytes: int) -> None:
    """两个事务争抢最后一个文件或字节名额时，只允许一个提交。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：两个事务争抢最后一个文件或字节名额时，只允许一个提交。"""
        name = f"yp_m3_quota_{uuid4().hex[:12]}"
        base_url = make_url(get_config().mysql_async_url)
        admin_engine = create_async_engine(base_url.set(database=None), isolation_level="AUTOCOMMIT")
        engine = None
        created = False
        try:
            async with admin_engine.connect() as db:
                await db.execute(text(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4"))
            created = True
            engine = create_async_engine(base_url.set(database=name))
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with engine.begin() as db:
                await db.run_sync(lambda connection: Base.metadata.create_all(connection, tables=[Admin.__table__, Artifact.__table__]))
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="quota-owner", password="not-used", role="user", status=1, is_deleted=0))
            quota_settings = ArtifactStorageSettings(owner_max_files=max_files, owner_max_bytes=max_bytes)
            first_ready = asyncio.Event()
            second_ready = asyncio.Event()
            release_first = asyncio.Event()

            async def upload(index: int) -> None:
                """在独立事务内上传测试文件以验证并发配额。"""
                async with sessions.begin() as db:
                    if index == 2:
                        second_ready.set()
                    await artifact_store.enforce_owner_quota(db, 1, add_count=1, add_bytes=3, settings=quota_settings)
                    if index == 1:
                        first_ready.set()
                        await release_first.wait()
                    db.add(
                        Artifact(
                            id=str(uuid4()),
                            owner_id=1,
                            filename=f"{index}.txt",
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

            first = asyncio.create_task(upload(1))
            await asyncio.wait_for(first_ready.wait(), timeout=5)
            second = asyncio.create_task(upload(2))
            await asyncio.wait_for(second_ready.wait(), timeout=5)
            try:
                await asyncio.sleep(0.1)
                assert not second.done()
            finally:
                release_first.set()
            await asyncio.wait_for(first, timeout=5)
            with pytest.raises(ArtifactValidationError, match="配额"):
                await asyncio.wait_for(second, timeout=5)
            async with sessions() as db:
                assert len((await db.scalars(select(Artifact))).all()) == 1
        finally:
            if engine is not None:
                await engine.dispose()
            if created:
                async with admin_engine.connect() as db:
                    await db.execute(text(f"DROP DATABASE `{name}`"))
            await admin_engine.dispose()

    asyncio.run(exercise())


def test_publication_cleanup_failure_preserves_validation_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """远端清理失败不能覆盖产物发布失败，且临时文件仍需清除。"""
    import asyncio

    async def exercise() -> None:
        """在隔离环境执行异步场景：远端清理失败不能覆盖产物发布失败，且临时文件仍需清除。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'publication.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "private"
        root.mkdir(mode=0o700)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="publication-owner", password="not-used", role="user", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="publish")
                claimed = await claim_run(db, run.id)

            attempts = []

            async def fake_commit(_root: Path, temp_path: Path, key: str, **_kwargs) -> Path:
                """模拟成功写入远端对象以触发后续事务失败路径。"""
                attempts.append(("store", key))
                temp_path.unlink(missing_ok=True)
                return _root / key

            async def failed_delete(_root: Path, key: str, **_kwargs) -> None:
                """模拟删除对象故障，验证清理继续执行并保留原始异常。"""
                attempts.append(("delete", key))
                raise OSError("object store unavailable")

            monkeypatch.setattr(artifact_store, "using_s3", lambda *_args, **_kwargs: True)
            monkeypatch.setattr(artifact_store, "commit_temp_blob", fake_commit)
            monkeypatch.setattr(artifact_store, "delete_blob", failed_delete)
            invalid_settings = ArtifactStorageSettings(require_malware_scan=False, owner_max_files=0)
            with pytest.raises(ArtifactValidationError, match="配额"):
                await stage_generated_artifact(
                    sessions,
                    run.id,
                    1,
                    claimed.lease_token,
                    "answer.txt",
                    b"answer",
                    root,
                    settings=invalid_settings,
                )
            assert [kind for kind, _ in attempts] == ["store", "delete"]
            assert attempts[0][1] == attempts[1][1]
            assert not list(root.iterdir())
            async with sessions() as db:
                assert (await db.scalars(select(Artifact))).all() == []
        finally:
            await engine.dispose()

    asyncio.run(exercise())


async def exercise_stream_limit() -> None:
    """验证无 Content-Length 的分块请求仍受总量限制。"""
    chunks = iter(
        [
            {
                "type": "http.request",
                "body": b"abc",
                "more_body": True,
            },
            {
                "type": "http.request",
                "body": b"def",
                "more_body": False,
            },
        ],
    )
    sent = []

    async def receive() -> dict:
        """逐块提供模拟上传请求。"""
        return next(chunks)

    async def send(message: dict) -> None:
        """记录中间件返回的 ASGI 响应。"""
        sent.append(message)

    async def downstream(scope, limited_receive, send_response) -> None:
        """模拟在路由解析前读取全部请求体。"""
        await limited_receive()
        await limited_receive()

    middleware = ArtifactUploadLimitMiddleware(downstream, max_bytes=5)
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/v2/artifacts",
        "headers": [],
    }
    await middleware(scope, receive, send)
    assert sent[0]["type"] == "http.response.start" and sent[0]["status"] == 413


def test_chunked_upload_limit() -> None:
    """运行接收层超限回归。"""
    import asyncio

    asyncio.run(exercise_stream_limit())


def test_malware_scan_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """启用扫描后，扫描器不可用或报告感染都不能接受文件。"""
    import asyncio

    async def exercise() -> None:
        """在隔离环境执行异步场景：启用扫描后，扫描器不可用或报告感染都不能接受文件。"""
        path = tmp_path / "scan.txt"
        path.write_bytes(b"safe")
        scan_settings = ArtifactStorageSettings(require_malware_scan=True)
        monkeypatch.setattr(artifact_codecs, "_scan_with_clamd_sync", lambda _p: None)
        monkeypatch.setattr(artifact_codecs.shutil, "which", lambda name: None)
        with pytest.raises(ArtifactValidationError, match="扫描器不可用"):
            await artifact_codecs.scan_file(path, settings=scan_settings)

        class FakeProcess:
            async def wait(self) -> int:
                """模拟扫描进程退出并返回发现恶意内容的状态码。"""
                return 1

        async def fake_scan(*args, **kwargs):
            """模拟文件扫描阶段的失败以验证上传回滚。"""
            return FakeProcess()

        monkeypatch.setattr(artifact_codecs.shutil, "which", lambda name: "/usr/bin/clamscan")
        monkeypatch.setattr(artifact_codecs.asyncio, "create_subprocess_exec", fake_scan)
        with pytest.raises(ArtifactValidationError, match="恶意内容"):
            await artifact_codecs.scan_file(path, settings=scan_settings)

    asyncio.run(exercise())


# ── test_generated_artifact_reuse ──

def test_generated_artifacts_are_read_on_demand_with_session_scope(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证旧产物按需读取、会话隔离和读取来源持久化。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：验证旧产物按需读取、会话隔离和读取来源持久化。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reuse.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "artifacts"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(sandbox_sessions_module, "artifact_root", lambda _settings=None: root)
        monkeypatch.setattr(session_files_module, "artifact_root", lambda _settings=None: root)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            first_session = AgentSession(id="a" * 36, owner_id=1, agent_id=1, thread_id="a" * 35 + "1", title="续编辑", archived=False, version=1)
            other_session = AgentSession(id="b" * 36, owner_id=1, agent_id=1, thread_id="b" * 35 + "1", title="其他会话", archived=False, version=1)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="reuse-owner", password="unused", role="user", status=1, is_deleted=0))
                db.add(
                    AgentConfig(
                        id=1,
                        owner_id=1,
                        name="Reusable",
                        system_prompt="续编辑助手",
                        default_model_id=1,
                        temperature=Decimal("1"),
                        max_output_tokens=512,
                        enabled=True,
                        version=1,
                        is_deleted=0,
                        status=1,
                    ),
                )
                db.add(
                    ProviderConnection(
                        id=1,
                        name="reuse",
                        name_key="reuse",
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
                        display_name="Reuse model",
                        verified_capabilities=["text", "tools"],
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelEndpoint(
                        model_id=1,
                        provider_id=1,
                        external_id="reuse-model",
                        weight=100,
                        priority=0,
                        enabled=True,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add_all([first_session, other_session])
                await db.flush()
                snapshot = dict(
                    agent_config_version=1,
                    agent_system_prompt="续编辑助手",
                    agent_temperature=Decimal("1.00"),
                    agent_max_output_tokens=512,
                    model_id=1,
                )
                prior = await create_run(db, 1, agent_id=1, session_id=first_session.id, thread_id=first_session.thread_id, input_text="生成文件", **snapshot)
                other = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id=other_session.id,
                    thread_id=other_session.thread_id,
                    input_text="其他会话文件",
                    **snapshot,
                )
                for run in (prior, other):
                    claimed = await claim_run(db, run.id)
                    await complete_run(db, run.id, claimed.lease_token, final_text="已生成")

                files = [
                    (prior, "notes.md", "text/markdown", b"# First\nReusable notes"),
                    (prior, "page.html", "text/html", b"<p>Visible</p><script>hidden</script>"),
                    (prior, "report.pdf", "application/pdf", build_pdf_bytes("# PDF\nReuse PDF")),
                    (
                        prior,
                        "draft.docx",
                        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                        build_docx_bytes("# DOCX\nReuse DOCX"),
                    ),
                    (
                        prior,
                        "data.xlsx",
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        build_xlsx_bytes([("Results", [["Name", "Value"], ["Reuse XLSX", 1]])]),
                    ),
                    (other, "private.txt", "text/plain", b"Other session secret"),
                ]
                artifact_ids = {}
                for index, (run, filename, media_type, content) in enumerate(files, start=1):
                    key = f"{index:032x}"
                    artifact = Artifact(
                        id=f"{index:08d}-0000-4000-8000-000000000000",
                        owner_id=1,
                        run_id=run.id,
                        filename=filename,
                        media_type=media_type,
                        byte_size=len(content),
                        sha256=hashlib.sha256(content).hexdigest(),
                        storage_key=key,
                        source="generated",
                        state="ready",
                        is_deleted=0,
                        status=1,
                    )
                    db.add(artifact)
                    (root / key).write_bytes(content)
                    artifact_ids[filename] = artifact.id
                current = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id=first_session.id,
                    thread_id=first_session.thread_id,
                    input_text="修改先前的文件",
                    **snapshot,
                )
                await claim_run(db, current.id)

            sandbox = StaticCodeSandbox([{"merged.txt": "合并后的内容".encode("utf-8")}])
            async with sessions() as db:
                resolved = await make_worker_tool_resolver(sessions, sandbox_manager=sandbox.manager())(db, current)
                tools, approvals = resolved.tools, resolved.interrupt_on
            assert approvals == {}
            by_name = {item.name: item for item in tools}
            listed = json.loads(await by_name["list_session_files"].ainvoke({}))
            assert {item["filename"] for item in listed} == {"notes.md", "page.html", "report.pdf", "draft.docx", "data.xlsx"}
            expected = {
                "notes.md": "Reusable notes",
                "page.html": "Visible",
                "report.pdf": "Reuse PDF",
                "draft.docx": "Reuse DOCX",
                "data.xlsx": "Reuse XLSX",
            }
            for filename, term in expected.items():
                result = json.loads(
                    await by_name["read_session_file"].ainvoke(
                        {
                            "artifact_id": artifact_ids[filename],
                        },
                    ),
                )
                assert result["artifact_id"] == artifact_ids[filename]
                assert term in result["content"]
                if filename == "page.html":
                    assert "hidden" not in result["content"]
            rejected = json.loads(
                await by_name["read_session_file"].ainvoke(
                    {
                        "artifact_id": artifact_ids["private.txt"],
                    },
                ),
            )
            assert rejected["error"] == "generated_artifact_unavailable"
            assert "content" not in rejected and "private.txt" not in json.dumps(rejected)
            await by_name["read_session_file"].ainvoke(
                {
                    "artifact_id": artifact_ids["notes.md"],
                },
            )
            generated_result = json.loads(
                await by_name["execute_python"].ainvoke(
                    {
                        "code": "open('/workspace/merged.txt', 'w').write('合并后的内容')",
                    },
                ),
            )
            assert "merged.txt" in generated_result["workspace_changed_files"]
            generated = json.loads(
                await by_name["publish_workspace_file"].ainvoke({"path": "merged.txt"})
            )
            source_ids = [artifact_ids[filename] for filename in expected]
            async with sessions() as db:
                assert await load_read_source_artifact_ids(db, 1, [generated["artifact_id"]]) == {
                    generated["artifact_id"]: source_ids,
                }
                assert await load_read_source_artifact_ids(db, 2, [generated["artifact_id"]]) == {}
                links = (await db.scalars(select(ArtifactSource).where(ArtifactSource.target_artifact_id == generated["artifact_id"]))).all()
                assert [link.position for link in links] == list(range(len(source_ids)))
            async with sessions.begin() as db:
                deleted = await db.get(Artifact, artifact_ids["notes.md"])
                deleted.state = "deleted"
                expired = await db.get(Artifact, artifact_ids["page.html"])
                expired.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            (root / f"{3:032x}").write_bytes(b"changed")
            for filename in ("notes.md", "page.html"):
                rejected = json.loads(
                    await by_name["read_session_file"].ainvoke(
                        {
                            "artifact_id": artifact_ids[filename],
                        },
                    ),
                )
                assert rejected["error"] == "generated_artifact_unavailable" and "content" not in rejected
            with pytest.raises(ValueError, match="文件不可读取"):
                await by_name["read_session_file"].ainvoke(
                    {
                        "artifact_id": artifact_ids["report.pdf"],
                    },
                )
            listed_after = json.loads(await by_name["list_session_files"].ainvoke({}))
            assert {item["filename"] for item in listed_after} == {"merged.txt", "report.pdf", "draft.docx", "data.xlsx"}
            async with sessions.begin() as db:
                active = await db.get(AgentRun, current.id)
                await complete_run(db, current.id, active.lease_token, final_text="合并文件已生成")
            async with sessions() as db:
                assert await load_read_source_artifact_ids(db, 1, [generated["artifact_id"]]) == {
                    generated["artifact_id"]: source_ids,
                }
                messages = await get_owned_messages(db, current.id, 1)
                rendered = await load_message_artifacts(db, 1, [messages[-1]])
                assert rendered[messages[-1].id][0]["read_source_artifact_ids"] == source_ids
                actor = await db.get(Admin, 1)
                detail = (await artifact_api.get_artifact_route(generated["artifact_id"], actor=actor, db=db)).model_dump(mode="json")
                listed = [item.model_dump(mode="json") for item in await run_api.list_run_artifacts_route(current.id, actor=actor, db=db)]
                assert detail["read_source_artifact_ids"] == source_ids
                assert listed[0]["read_source_artifact_ids"] == source_ids
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_artifact_read_feedback ──

class AttachmentReaderModel(FakeMessagesListChatModel):
    """检查附件正文已进入上下文，且错误不会泄漏其他文件的信息。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """保留假模型响应，用正式工具解析与图流程验证附件读取纠正。"""
        return self

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        """核对上传正文和脱敏错误反馈后返回下一条预设模型响应。"""
        assert any(message.type == "human" and "UPLOAD-REFERENCE-CONTENT" in str(message.content) for message in messages)
        failures = [message for message in messages if isinstance(message, ToolMessage) and message.status == "error"]
        if failures:
            feedback = json.loads(failures[-1].content)
            assert feedback["error"] == "generated_artifact_unavailable"
            assert feedback["retryable"] is True
            assert "参考文件内容" in feedback["message"] and "list_session_files" in feedback["message"]
            assert "UPLOAD-REFERENCE-CONTENT" not in failures[-1].content
        return await super()._agenerate(messages, stop=stop, run_manager=run_manager, **kwargs)


def test_uploaded_attachment_wrong_reader_can_recover(tmp_path: Path, monkeypatch) -> None:
    """真实附件装载、worker、工具错误事件及图流程可完成恢复，不扩大生成产物读取权限。"""

    async def exercise():
        """在隔离数据库与真实 worker 图中验证上传附件误读后的恢复及来源隔离。"""
        root = tmp_path / "artifacts"
        root.mkdir(mode=0o700)
        for module in (message_attachments, session_files):
            monkeypatch.setattr(module, "artifact_root", lambda _settings=None: root)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reader.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="attachment-reader", password="unused", role=UserRole.USER))
                db.add(AgentConfig(id=1, owner_id=1, name="附件审核", default_model_id=1))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="test",
                        name_key="test",
                        kind=ProviderKind.OPENAI_COMPATIBLE,
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        display_name="Test",
                        verified_capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelEndpoint(
                        model_id=1,
                        provider_id=1,
                        external_id="test",
                        weight=100,
                        priority=0,
                        enabled=True,
                        status=1,
                        is_deleted=0,
                    ),
                )
                session = AgentSession(id="reader-session", owner_id=1, agent_id=1, thread_id="reader-thread", title="审核")
                db.add(session)
                artifact, _ = await save_upload(UploadFile(file=io.BytesIO(b"UPLOAD-REFERENCE-CONTENT"), filename="plan.txt"), 1, root)
                db.add(artifact)
                await db.flush()
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    model_id=1,
                    session_id=session.id,
                    thread_id=session.thread_id,
                    agent_config_version=1,
                    agent_system_prompt="审核上传文件",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=512,
                    input_text="请审核附件",
                    max_model_calls=2,
                    max_tool_calls=1,
                )
                message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=message_id,
                        artifact_id=artifact.id,
                        position=0,
                        filename=artifact.filename,
                        media_type=artifact.media_type,
                        byte_size=artifact.byte_size,
                        included_in_context=True,
                    ),
                )
            model = AttachmentReaderModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "read_session_file",
                                "args": {
                                    "artifact_id": "nonexistent-session-file-id",
                                },
                                "id": "wrong-reader",
                            },
                        ],
                    ),
                    AIMessage(content="已使用消息中的上传附件完成审核"),
                ],
            )
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                tmp_path / "checkpoint.db",
                resolve_tools=make_worker_tool_resolver(sessions),
                lease_seconds=10,
                poll_seconds=1,
            )
            assert result.state == RunState.COMPLETED, result.failure_code
            assert result.model_call_count == 2 and result.tool_call_count == 1
            async with sessions() as db:
                assert list(await db.scalars(select(RunArtifactRead).where(RunArtifactRead.run_id == run.id))) == []
                events = list(await db.scalars(select(AgentRunEvent.event_type).where(AgentRunEvent.run_id == run.id)))
                assert events.count(RunEventType.TOOL_FAILED) == 1 and events.count(RunEventType.TOOL_COMPLETED) == 0
        finally:
            await engine.dispose()

    asyncio.run(exercise())
