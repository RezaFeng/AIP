# -*- coding: utf-8 -*-
"""验证 artifacts 域重构后的极致性能、功能扩展、命名空间隔离、安全与迁移契约。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import time
from uuid import uuid4

import httpx
from openpyxl import Workbook
from PIL import Image
from pydantic_ai.messages import BinaryContent
import pytest
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.ops import migrate_local_artifacts_to_s3
from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.core.settings import ArtifactStorageSettings
from app.db.session import get_db_session
from app.main import app
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.tool import SandboxLease
import app.services.artifacts.blob as blob_module
import app.services.artifacts.derived as derived_module
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    clear_s3_client_cache,
    storage_path,
    write_bytes_blob,
)
from app.services.artifacts.codecs import (
    DOCX_MEDIA_TYPE,
    XLSX_MEDIA_TYPE,
    ArtifactValidationError,
    extract_document,
    extract_document_async,
    normalize_image_for_vision,
    register_document_ocr_hook,
    render_pdf_pages_to_png,
)
from app.services.artifacts.context import (
    build_attachment_context,
    check_context_files,
    load_model_attachment_context,
    load_model_image_context,
)
from app.services.artifacts.derived import clear_derived_l1_cache, get_or_extract_document
from app.services.artifacts.store import (
    ArtifactConflictError,
    ArtifactQuotaExceededError,
    _lock_owner_quota,
    delete_owned_artifact,
    enforce_owner_quota,
    precheck_owner_quota,
    prune_artifacts,
    stage_generated_artifact,
)
from app.services.runs.lifecycle import claim_run, create_run
from tests.support.artifacts import MemoryS3, build_docx_bytes, save_test_upload


def _build_multipage_pdf(pages: int) -> bytes:
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    for idx in range(1, pages + 1):
        pdf.drawString(60, 760, f"Page {idx} contract clause content")
        pdf.showPage()
    pdf.save()
    return buf.getvalue()


def _build_blank_pdf() -> bytes:
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    pdf.showPage()
    pdf.save()
    return buf.getvalue()


def test_s3_client_pooling_and_streaming_range_etag_and_tamper_detection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 S3 客户端进程级池化复用、Range/206、ETag/304 以及下载与预览的 SHA-256 防篡改。"""

    async def exercise() -> None:
        clear_s3_client_cache()
        clear_derived_l1_cache()
        fake = MemoryS3()
        client_creations = 0

        def make_client(*args, **kwargs):
            nonlocal client_creations
            client_creations += 1
            return fake

        monkeypatch.setattr(blob_module.boto3, "client", make_client)
        root = tmp_path / "private"
        root.mkdir(mode=0o700)
        cfg = get_config()
        monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
        monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "s3")
        monkeypatch.setattr(cfg, "ARTIFACT_S3_BUCKET", "private-test")
        monkeypatch.setattr(cfg, "ARTIFACT_S3_PREFIX", "y-point/artifacts/")
        monkeypatch.setattr(cfg, "ARTIFACT_S3_ACCESS_KEY_ID", "test")
        monkeypatch.setattr(cfg, "ARTIFACT_S3_SECRET_ACCESS_KEY", "secret")

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 's3-pool.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def db_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = db_override
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="alice", password=hash_password("Pass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v2/auth/tokens", json={"identifier": "alice", "password": "Pass123!"})
                assert login.status_code == 201, login.text
                headers = {"Authorization": f"Bearer {login.json()['access_token']}"}
                payload = b"0123456789abcdef-streaming-body"
                uploaded = await client.post("/api/v2/artifacts", headers=headers, files=[("files", ("stream.txt", payload, "text/plain"))])
                assert uploaded.status_code == 201, uploaded.text
                item = uploaded.json()[0]
                art_id = item["id"]
                etag = f'"{item["sha256"]}"'

                # 全量流式下载 + ETag
                full = await client.get(f"/api/v2/artifacts/{art_id}/content", headers=headers)
                assert full.status_code == 200
                assert full.content == payload
                assert full.headers["etag"] == etag
                assert full.headers["accept-ranges"] == "bytes"

                # ETag / If-None-Match -> 304 Not Modified
                not_mod = await client.get(f"/api/v2/artifacts/{art_id}/content", headers={**headers, "If-None-Match": etag})
                assert not_mod.status_code == 304
                assert not_mod.content == b""

                # Range -> 206 Partial Content
                partial = await client.get(f"/api/v2/artifacts/{art_id}/content", headers={**headers, "Range": "bytes=0-9"})
                assert partial.status_code == 206
                assert partial.content == b"0123456789"
                assert partial.headers["content-range"] == f"bytes 0-9/{len(payload)}"

                # v2 /slices O(1) 分段切片读取 + 摘要校验 + 越界保护
                page1 = await client.get(
                    f"/api/v2/artifacts/{art_id}/slices",
                    headers=headers,
                    params={"offset": 0, "limit": 10, "expected_sha256": item["sha256"]},
                )
                assert page1.status_code == 200, page1.text
                p1_body = page1.json()
                assert p1_body["text_fragment"] == "0123456789"
                assert p1_body["next_offset"] == 10
                assert p1_body["complete"] is False

                page2 = await client.get(
                    f"/api/v2/artifacts/{art_id}/slices",
                    headers=headers,
                    params={"offset": 10, "limit": 100},
                )
                assert page2.status_code == 200, page2.text
                assert page2.json()["text_fragment"] == "abcdef-streaming-body"
                assert page2.json()["complete"] is True
                assert page2.json()["next_offset"] is None

                bad_sha = await client.get(
                    f"/api/v2/artifacts/{art_id}/slices",
                    headers=headers,
                    params={"expected_sha256": "0" * 64},
                )
                assert bad_sha.status_code == 409

                bad_off = await client.get(
                    f"/api/v2/artifacts/{art_id}/slices",
                    headers=headers,
                    params={"offset": 9999},
                )
                assert bad_off.status_code == 400

                # 多次读写后 S3 client 仅构造 1 次（池化复用生效）
                assert client_creations == 1

                # 篡改 S3 对象后，下载与切片均检测 SHA-256 不一致并拒绝
                async with sessions() as db:
                    stored = await db.get(Artifact, art_id)
                    assert stored is not None
                    fake.objects[f"y-point/artifacts/{stored.storage_key}"] = b"X" * len(payload)
                assert (await client.get(f"/api/v2/artifacts/{art_id}/content", headers=headers)).status_code == 404
                assert (await client.get(f"/api/v2/artifacts/{art_id}/slices", headers=headers)).status_code == 409
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            clear_s3_client_cache()
            await engine.dispose()

    asyncio.run(exercise())


def test_derived_l1_l2_cache_avoids_reparsing_and_detects_same_length_tamper(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证跨进程 L1/L2 派生缓存避免重复解析 DOCX，且对同长度覆写篡改 100% 检出。"""

    async def exercise() -> None:
        clear_derived_l1_cache()
        root = tmp_path / "artifacts"
        root.mkdir(mode=0o700)
        settings = ArtifactStorageSettings(storage_dir=str(root))
        docx_bytes = build_docx_bytes("# 架构设计\n缓存复用验证正文")
        key = uuid4().hex
        await write_bytes_blob(root, key, docx_bytes, settings=settings)
        sha = hashlib.sha256(docx_bytes).hexdigest()

        parse_calls = 0
        original_extract = derived_module.extract_document_async

        async def counted_extract(*args, **kwargs):
            nonlocal parse_calls
            parse_calls += 1
            return await original_extract(*args, **kwargs)

        monkeypatch.setattr(derived_module, "extract_document_async", counted_extract)

        # 第一次解析：写入 L1 + L2 CAS
        doc1 = await get_or_extract_document(
            root,
            key,
            expected_sha256=sha,
            expected_size=len(docx_bytes),
            media_type=DOCX_MEDIA_TYPE,
            max_bytes=1024 * 1024,
            settings=settings,
        )
        assert "缓存复用验证正文" in doc1.text and parse_calls == 1

        # 第二次命中 L1：不重解析
        doc2 = await get_or_extract_document(
            root,
            key,
            expected_sha256=sha,
            expected_size=len(docx_bytes),
            media_type=DOCX_MEDIA_TYPE,
            max_bytes=1024 * 1024,
            settings=settings,
        )
        assert doc2.text == doc1.text and parse_calls == 1

        # 清空 L1 模拟独立 Worker 进程：命中 L2 CAS，依然不重解析！
        clear_derived_l1_cache()
        doc3 = await get_or_extract_document(
            root,
            key,
            expected_sha256=sha,
            expected_size=len(docx_bytes),
            media_type=DOCX_MEDIA_TYPE,
            max_bytes=1024 * 1024,
            settings=settings,
        )
        assert doc3.text == doc1.text and parse_calls == 1

        # 用完全相同长度的字节覆写本地文件：即使 L1/L2 均热，仍立即检测出完整性破坏
        tampered = b"!" * len(docx_bytes)
        storage_path(root, key).write_bytes(tampered)
        with pytest.raises(blob_module.BlobIntegrityError):
            await get_or_extract_document(
                root,
                key,
                expected_sha256=sha,
                expected_size=len(docx_bytes),
                media_type=DOCX_MEDIA_TYPE,
                max_bytes=1024 * 1024,
                settings=settings,
            )

    asyncio.run(exercise())


def test_progressive_disclosure_new_formats_vision_resize_and_ocr_hook(tmp_path: Path) -> None:
    """验证 >50 页 PDF 渐进披露、空格式膨胀 XLSX 免疫、新格式上传与预览、高清图动态缩放与 OCR 钩子。"""

    async def exercise() -> None:
        # 1. >50 页 PDF 不再硬拒绝
        pdf60 = _build_multipage_pdf(60)
        doc_pdf = extract_document(pdf60, "application/pdf", max_bytes=2 * 1024 * 1024)
        assert doc_pdf.metadata["total_pages"] == 60
        assert "Page 60" in doc_pdf.text and len(doc_pdf.sections) == 60

        # 2. XLSX 带空行/大表不再因元数据维度误杀
        wb = Workbook()
        ws = wb.active
        ws.title = "财务"
        ws.append(["科目", "金额"])
        ws.append(["营收", 1000])
        buf = io.BytesIO()
        wb.save(buf)
        doc_xlsx = extract_document(buf.getvalue(), XLSX_MEDIA_TYPE, max_bytes=1024 * 1024)
        assert "财务" in doc_xlsx.outline and "营收\t1000" in doc_xlsx.text

        # 3. 扫描件（空白文本）PDF 触发可插拔 OCR 钩子
        ocr_called = False

        async def fake_ocr(raw: bytes, media_type: str) -> str | None:
            nonlocal ocr_called
            ocr_called = True
            assert media_type == "application/pdf" and raw.startswith(b"%PDF-")
            return "OCR 识别出的合同关键条款"

        register_document_ocr_hook(fake_ocr)
        try:
            ocr_doc = await extract_document_async(_build_blank_pdf(), "application/pdf", max_bytes=1024 * 1024)
            assert ocr_called and "OCR 识别出的合同关键条款" in ocr_doc.text and ocr_doc.metadata["ocr_fallback"] is True
        finally:
            register_document_ocr_hook(None)

        # 4. 新格式上传（csv/json/yaml/webp）与代码预览（py/tsv）
        root = tmp_path / "uploads"
        root.mkdir(mode=0o700)
        settings = ArtifactStorageSettings(storage_dir=str(root))
        csv_art, _ = await save_test_upload(b"a,b\n1,2\n", 1, root, filename="data.csv", settings=settings)
        json_art, _ = await save_test_upload(b'{"k": 1}', 1, root, filename="cfg.json", settings=settings)
        yaml_art, _ = await save_test_upload(b"env: prod\n", 1, root, filename="cfg.yaml", settings=settings)
        assert (csv_art.media_type, json_art.media_type, yaml_art.media_type) == ("text/csv", "application/json", "application/yaml")

        webp_buf = io.BytesIO()
        Image.new("RGB", (3000, 1500), color=(20, 120, 220)).save(webp_buf, format="WEBP")
        webp_art, _ = await save_test_upload(webp_buf.getvalue(), 1, root, filename="hd.webp", settings=settings)
        assert webp_art.media_type == "image/webp"

        # 高清图动态缩略至 <=2048px 且转标准视觉格式
        out_media, clean_bytes = normalize_image_for_vision(webp_buf.getvalue(), "image/webp")
        assert out_media == "image/jpeg"
        with Image.open(io.BytesIO(clean_bytes)) as resized:
            assert max(resized.width, resized.height) <= 2048

    asyncio.run(exercise())


def test_gc_protects_active_pending_and_sandbox_namespace_and_active_delete_guard(tmp_path: Path) -> None:
    """验证活跃 RUNNING 任务的 PENDING 产物超 1h 不被 GC 误删、sandbox_snapshots 独立 GC 与生产删除在用保护。"""

    async def exercise() -> None:
        root = tmp_path / "gc-root"
        root.mkdir(mode=0o700)
        settings = ArtifactStorageSettings(storage_dir=str(root))
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'gc.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="owner", password="x", role=UserRole.USER, status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="long running")
                claimed = await claim_run(db, run.id)
                up_art, _ = await save_test_upload(b"in-use upload", 1, root, filename="inuse.txt", settings=settings)
                db.add(up_art)
                await db.flush()
                # 关联到正在 RUNNING 的 run
                from app.services.artifacts.context import save_run_attachments

                await save_run_attachments(db, run.id, [up_art], {up_art.id})

            # 1. 生产删除接口拦截正在 RUNNING 使用的上传附件
            async with sessions() as db:
                with pytest.raises(ArtifactConflictError, match="未结束运行"):
                    await delete_owned_artifact(db, up_art.id, 1, settings=settings)

            # 2. 暂存 PENDING 产物，并将 expires_at 与文件 mtime 均拨到 2 小时前（模拟长审批中断）
            staged = await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "draft.txt", b"important draft", root, settings=settings)
            old_ts = time.time() - 7200
            os.utime(storage_path(root, staged.storage_key), (old_ts, old_ts))
            async with sessions.begin() as db:
                row = await db.get(Artifact, staged.id)
                assert row is not None
                row.expires_at = shanghai_now(naive=True) - timedelta(hours=2)

            # 3. 写入两条 sandbox_snapshots 命名空间文件：一条被 SandboxLease 引用，一条是孤儿
            live_snap = uuid4().hex
            orphan_snap = uuid4().hex
            await write_bytes_blob(root, live_snap, b"tar-live", namespace=SANDBOX_BLOB_NAMESPACE, settings=settings)
            await write_bytes_blob(root, orphan_snap, b"tar-orphan", namespace=SANDBOX_BLOB_NAMESPACE, settings=settings)
            os.utime(storage_path(root, live_snap, namespace=SANDBOX_BLOB_NAMESPACE), (old_ts, old_ts))
            os.utime(storage_path(root, orphan_snap, namespace=SANDBOX_BLOB_NAMESPACE), (old_ts, old_ts))
            async with sessions.begin() as db:
                db.add(
                    SandboxLease(
                        scope_key="u1:session:s1",
                        owner_id=1,
                        session_id="s1",
                        provider="local_bwrap",
                        state="hibernated",
                        snapshot_storage_key=live_snap,
                    )
                )

            expired_n, orphan_n = await prune_artifacts(sessions, root, settings=settings)
            assert expired_n == 0 and orphan_n == 1
            # 活跃 RUNNING 的 PENDING 文件必须完整保留！
            assert storage_path(root, staged.storage_key).is_file()
            # 被 SandboxLease 引用的快照保留，孤儿快照被清理！
            assert storage_path(root, live_snap, namespace=SANDBOX_BLOB_NAMESPACE).is_file()
            assert not storage_path(root, orphan_snap, namespace=SANDBOX_BLOB_NAMESPACE).exists()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_quota_precheck_advisory_lock_and_concurrent_migration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证无 yp_artifact_owner_lock 表时通过 PG 事务级咨询锁（SQLite 无锁串行）与预检强制执行配额，以及并发 S3 迁移。"""
    assert "yp_artifact_owner_lock" not in Base.metadata.tables
    assert "yp_artifact_source" not in Base.metadata.tables
    assert "yp_run_artifact_read" not in Base.metadata.tables

    async def exercise() -> None:
        clear_s3_client_cache()
        clear_derived_l1_cache()
        root = tmp_path / "q-root"
        root.mkdir(mode=0o700)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'q.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="quota-user", password="x", role=UserRole.USER, status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="quota-check")
                claimed = await claim_run(db, run.id)

            # PostgreSQL 方言下 enforce_owner_quota 先执行 pg_advisory_xact_lock 再统计用量（零 yp_artifact_owner_lock 锁表）
            call_order: list[str] = []
            executed_sql: list[tuple[str, dict]] = []

            class _PgDialect:
                name = "postgresql"

            class _PgBind:
                dialect = _PgDialect()

            class _FakePgSession:
                def get_bind(self):
                    return _PgBind()

                async def scalar(self, _stmt):
                    return 42

                async def execute(self, stmt, params=None):
                    sql = str(stmt)
                    if "pg_advisory_xact_lock" in sql:
                        call_order.append("advisory_lock")
                        executed_sql.append((sql, dict(params or {})))
                        return None
                    call_order.append("usage_query")

                    class _Res:
                        def one(self):
                            return (1, 100)

                    return _Res()

            await _lock_owner_quota(_FakePgSession(), 42)  # type: ignore[arg-type]
            assert len(executed_sql) == 1
            assert "pg_advisory_xact_lock" in executed_sql[0][0]
            assert "artifact_quota:" in executed_sql[0][0]
            assert executed_sql[0][1] == {"owner_id": "42"}

            call_order.clear()
            await enforce_owner_quota(
                _FakePgSession(),  # type: ignore[arg-type]
                42,
                add_count=1,
                add_bytes=10,
                settings=ArtifactStorageSettings(owner_max_files=2, owner_max_bytes=1024),
            )
            assert call_order == ["advisory_lock", "usage_query"]

            fake = MemoryS3()
            monkeypatch.setattr(blob_module.boto3, "client", lambda *args, **kwargs: fake)
            s3_settings = ArtifactStorageSettings(
                storage_dir=str(root),
                storage_backend="s3",
                s3_bucket="private-test",
                s3_prefix="y-point/artifacts/",
                s3_access_key_id="test",
                s3_secret_access_key="secret",
                owner_max_files=2,
                owner_max_bytes=10 * 1024 * 1024,
            )
            big_json = json.dumps({"items": [f"row-{i:04d}" for i in range(400)]}).encode("utf-8")
            snap = await stage_generated_artifact(
                sessions,
                run.id,
                1,
                claimed.lease_token,
                "report.json",
                big_json,
                root,
                settings=s3_settings,
            )
            # 无 yp_artifact_owner_lock 仍严格拦截超配额请求
            async with sessions() as db:
                with pytest.raises(ArtifactQuotaExceededError):
                    await precheck_owner_quota(db, 1, add_count=2, add_bytes=0, settings=s3_settings)
                with pytest.raises(ArtifactQuotaExceededError):
                    await enforce_owner_quota(db, 1, add_count=2, add_bytes=0, settings=s3_settings)

            # 第 2 份达上限可成功，第 3 份立即被 enforce_owner_quota 拦截
            second = await stage_generated_artifact(
                sessions, run.id, 1, claimed.lease_token, "extra-a.txt", b"aaa", root, settings=s3_settings
            )
            with pytest.raises(ArtifactQuotaExceededError):
                await stage_generated_artifact(
                    sessions, run.id, 1, claimed.lease_token, "extra-b.txt", b"bbb", root, settings=s3_settings
                )
            async with sessions.begin() as db:
                extra_row = await db.get(Artifact, second.id)
                assert extra_row is not None
                extra_row.state = ArtifactState.DELETED

            # 并发迁移测试（4 个本地文件并发迁至 S3）
            local_root = tmp_path / "mig-local"
            local_root.mkdir(mode=0o700)
            mig_s3 = MemoryS3()
            monkeypatch.setattr(blob_module.boto3, "client", lambda *args, **kwargs: mig_s3)
            mig_settings = ArtifactStorageSettings(
                storage_dir=str(local_root),
                storage_backend="s3",
                s3_bucket="private-test",
                s3_prefix="y-point/artifacts/",
                s3_access_key_id="test",
                s3_secret_access_key="secret",
            )
            async with sessions.begin() as db:
                # 删掉前一条 S3-only 记录以免影响本地迁移测试
                old = await db.get(Artifact, snap.id)
                assert old is not None
                old.state = ArtifactState.DELETED
                for idx in range(4):
                    data = f"mig-payload-{idx}".encode()
                    k = uuid4().hex
                    (local_root / k).write_bytes(data)
                    db.add(
                        Artifact(
                            id=str(uuid4()),
                            owner_id=1,
                            filename=f"m{idx}.txt",
                            media_type="text/plain",
                            byte_size=len(data),
                            sha256=hashlib.sha256(data).hexdigest(),
                            storage_key=k,
                            source=ArtifactOrigin.UPLOAD,
                            state=ArtifactState.READY,
                            status=1,
                            is_deleted=0,
                        )
                    )
            uploaded, verified = await migrate_local_artifacts_to_s3(sessions, local_root, batch_size=10, concurrency=4, settings=mig_settings)
            assert (uploaded, verified) == (4, 0)
            uploaded2, verified2 = await migrate_local_artifacts_to_s3(sessions, local_root, batch_size=10, concurrency=4, settings=mig_settings)
            assert (uploaded2, verified2) == (0, 4)
        finally:
            clear_s3_client_cache()
            await engine.dispose()

    asyncio.run(exercise())


def _build_image_only_pdf() -> bytes:
    import pymupdf

    img_buf = io.BytesIO()
    Image.new("RGB", (240, 120), color=(240, 240, 240)).save(img_buf, format="JPEG")
    doc = pymupdf.open()
    page = doc.new_page(width=400, height=300)
    page.insert_image(pymupdf.Rect(20, 20, 380, 280), stream=img_buf.getvalue())
    out = doc.tobytes()
    doc.close()
    return out


def _build_hybrid_pdf() -> bytes:
    import pymupdf

    img_buf = io.BytesIO()
    Image.new("RGB", (200, 100), color=(180, 200, 220)).save(img_buf, format="JPEG")
    doc = pymupdf.open()
    p1 = doc.new_page(width=400, height=300)
    p1.insert_text((40, 60), "Hybrid page 1 digital text")
    p2 = doc.new_page(width=400, height=300)
    p2.insert_image(pymupdf.Rect(20, 20, 380, 280), stream=img_buf.getvalue())
    out = doc.tobytes()
    doc.close()
    return out


def _build_encrypted_pdf(*, user_pw: str, owner_pw: str) -> bytes:
    import pymupdf

    doc = pymupdf.open()
    page = doc.new_page(width=400, height=300)
    page.insert_text((40, 60), "Unlocked encrypted PDF body")
    out = doc.tobytes(
        encryption=pymupdf.PDF_ENCRYPT_AES_256,
        user_pw=user_pw,
        owner_pw=owner_pw,
    )
    doc.close()
    return out


def test_scanned_pdf_passthrough_ocr_cache_isolation_encrypted_and_manifest(tmp_path: Path) -> None:
    """验证扫描件 PDF 放行交给模型决策、OCR 缓存隔离、加密/损坏 PDF 精准报错、混合页提示与未内联附件清单。"""
    from app.services.artifacts.context import save_run_attachments

    async def exercise() -> None:
        clear_derived_l1_cache()
        root = tmp_path / "pdf-root"
        root.mkdir(mode=0o700)
        settings = ArtifactStorageSettings(storage_dir=str(root))

        # 1. 纯图片扫描件 PDF（无 OCR 钩子）：不报错，返回 has_text_layer=False 元信息且可通过 check_context_files
        scan_bytes = _build_image_only_pdf()
        scan_art, _ = await save_test_upload(scan_bytes, 1, root, filename="scan.pdf", settings=settings)
        scan_doc = await extract_document_async(scan_bytes, "application/pdf", max_bytes=1024 * 1024)
        assert scan_doc.text == ""
        assert scan_doc.metadata["has_text_layer"] is False
        assert "status" not in scan_doc.metadata
        assert scan_doc.metadata["total_pages"] == 1
        assert scan_doc.metadata["embedded_images"] >= 1

        ctx_bytes = await check_context_files([scan_art], {scan_art.id}, supports_vision=False, settings=settings)
        assert ctx_bytes > 0
        ctx_text = await build_attachment_context([scan_art], settings=settings)
        assert ctx_text is not None
        parsed_ctx = json.loads(ctx_text)
        assert parsed_ctx["status"] == "no_text_layer"
        assert parsed_ctx["sandbox_path"] == "/input/scan.pdf"
        assert parsed_ctx["total_pages"] == 1

        # 渲染辅助函数可生成有效 PNG
        rendered = render_pdf_pages_to_png(scan_bytes, dpi=120, max_pages=5)
        assert len(rendered) == 1 and rendered[0][0] == 1 and rendered[0][1].startswith(b"\x89PNG")

        # 2. 先前未开 OCR 写入了 L1/L2 缓存，后续注册 OCR 钩子应立刻命中新缓存键并触发 OCR
        async def fake_ocr(raw: bytes, media_type: str) -> str | None:
            return "后续挂载外部 OCR 识别正文"

        register_document_ocr_hook(fake_ocr)
        try:
            ocr_doc = await get_or_extract_document(
                root,
                scan_art.storage_key,
                expected_sha256=scan_art.sha256,
                expected_size=scan_art.byte_size,
                media_type="application/pdf",
                max_bytes=1024 * 1024,
                settings=settings,
            )
            assert ocr_doc.metadata.get("ocr_fallback") is True
            assert "后续挂载外部 OCR 识别正文" in ocr_doc.text
        finally:
            register_document_ocr_hook(None)

        # 3. 权限保护 PDF（空用户密码）自动解锁读取；打开密码 PDF 精准报错不误报 20 MiB
        owner_only_pdf = _build_encrypted_pdf(user_pw="", owner_pw="owner-secret")
        unlocked_doc = extract_document(owner_only_pdf, "application/pdf", max_bytes=1024 * 1024)
        assert "Unlocked encrypted PDF body" in unlocked_doc.text

        locked_pdf = _build_encrypted_pdf(user_pw="open-secret", owner_pw="owner-secret")
        locked_art, _ = await save_test_upload(locked_pdf, 1, root, filename="locked.pdf", settings=settings)
        with pytest.raises(ArtifactValidationError) as locked_exc:
            await check_context_files([locked_art], {locked_art.id}, supports_vision=False, settings=settings)
        assert "打开密码" in str(locked_exc.value)
        assert "20 MiB" not in str(locked_exc.value)

        # 4. 损坏 PDF 与空白 DOCX 精准透传业务原因，不被吞成通用错误或 20 MiB
        corrupt_pdf = b"%PDF-1.4\nnot-a-valid-xref-stream\n%%EOF"
        corrupt_art, _ = await save_test_upload(corrupt_pdf, 1, root, filename="broken.pdf", settings=settings)
        with pytest.raises(ArtifactValidationError) as corrupt_exc:
            await check_context_files([corrupt_art], {corrupt_art.id}, supports_vision=False, settings=settings)
        assert "损坏" in str(corrupt_exc.value) or "无法解析" in str(corrupt_exc.value)
        assert "20 MiB" not in str(corrupt_exc.value)

        empty_docx_art, _ = await save_test_upload(build_docx_bytes(""), 1, root, filename="empty.docx", settings=settings)
        with pytest.raises(ArtifactValidationError) as empty_docx_exc:
            await check_context_files([empty_docx_art], {empty_docx_art.id}, supports_vision=False, settings=settings)
        assert "文档没有可提取的文本" in str(empty_docx_exc.value)

        # 5. 混合型 PDF（第 1 页文字 + 第 2 页扫描图）提取正文并附带扫描页提示
        hybrid_doc = extract_document(_build_hybrid_pdf(), "application/pdf", max_bytes=1024 * 1024)
        assert "Hybrid page 1 digital text" in hybrid_doc.text
        assert hybrid_doc.metadata["has_text_layer"] is True
        assert hybrid_doc.metadata["no_text_pages"] == [2]
        assert any("1 页未检测到可提取文字层" in w for w in hybrid_doc.warnings)

        # 6. 未勾选「供模型读取」的附件注入精简 /input 清单，不重复包含视觉图片，且同名文件按 safe_input_filename 去重
        img_buf = io.BytesIO()
        Image.new("RGB", (64, 64), color=(10, 20, 30)).save(img_buf, format="PNG")
        img_art, _ = await save_test_upload(img_buf.getvalue(), 1, root, filename="pic.png", settings=settings)
        scan_art_dup, _ = await save_test_upload(scan_bytes, 1, root, filename="scan.pdf", settings=settings)
        csv_art, _ = await save_test_upload(b"k,v\na,1\n", 1, root, filename="table.csv", settings=settings)

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'att-ctx.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
                for art in (scan_art, img_art, scan_art_dup, csv_art):
                    db.add(art)
                await db.flush()
                run = await create_run(db, 1, input_text="分析附件")
                await save_run_attachments(db, run.id, [scan_art, img_art, scan_art_dup, csv_art], {img_art.id, scan_art_dup.id})
            async with sessions() as db:
                loaded = await load_model_attachment_context(db, run.id, 1, settings=settings)
                image_parts = await load_model_image_context(db, run.id, 1, settings=settings)
            assert loaded is not None
            lines = [json.loads(line) for line in loaded.splitlines()]
            assert [entry["filename"] for entry in lines] == ["scan.pdf", "scan.pdf", "table.csv"]
            assert lines[0]["included_in_context"] is False and lines[0]["sandbox_path"] == "/input/scan.pdf"
            assert lines[1]["status"] == "no_text_layer" and lines[1]["sandbox_path"] == "/input/scan_2.pdf"
            assert lines[2]["included_in_context"] is False and lines[2]["sandbox_path"] == "/input/table.csv"
            # 原生多模态 BinaryContent（零旧版 image_url dict）
            assert any(isinstance(p, str) and "pic.png" in p for p in image_parts)
            binaries = [p for p in image_parts if isinstance(p, BinaryContent)]
            assert len(binaries) == 1
            assert binaries[0].media_type in {"image/png", "image/jpeg"}
            assert len(binaries[0].data) > 0
            assert not any(isinstance(p, dict) for p in image_parts)
        finally:
            await engine.dispose()

    asyncio.run(exercise())
