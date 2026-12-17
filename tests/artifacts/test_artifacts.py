# -*- coding: utf-8 -*-
"""私有文件域 v2 测试：S3 预签名直传（init/PUT/complete）、配额限额、列表/详情/下载、Office/PDF 文本抽取、UTF-8 切片与隔离删除。"""

from datetime import timedelta
from pathlib import Path

import pytest

from app.core.config import get_config
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.services.artifacts.store import prune_artifacts
from tests.support.artifacts import (
    build_docx_bytes,
    build_pdf_bytes,
    build_pptx_bytes,
    build_xlsx_bytes,
    presigned_upload_file,
    put_presigned_upload,
)
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import TestUserSpec, v2_test_env

_ARTIFACT_USERS = (
    TestUserSpec(id=1, username="art-u1", role=UserRole.USER),
    TestUserSpec(id=2, username="art-u2", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_artifact_upload_download_slices_isolation_and_delete(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="artifacts-v2.db",
        users=_ARTIFACT_USERS,
    ) as env:
        client = env.client
        h1 = env.auth("art-u1")
        h2 = env.auth("art-u2")
        # 旧 multipart 入口 POST /api/v2/artifacts 已下线，返回 404/405
        legacy_post = await client.post("/api/v2/artifacts", headers=h1, files=[("files", ("notes.txt", b"hi", "text/plain"))])
        assert legacy_post.status_code in {404, 405}

        # 拒绝空文件与非法格式
        bad_empty = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "empty.txt", "byte_size": 0},
        )
        assert bad_empty.status_code == 422
        bad_ext = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "evil.exe", "byte_size": 2},
        )
        assert bad_ext.status_code == 422

        # 通过预签名直传上传文本文件
        payload = "第一段内容。\n" + ("A" * 50)
        art = await presigned_upload_file(client, h1, "notes.txt", payload.encode("utf-8"))
        aid = art["id"]

        # 列表与详情 + 跨用户 404 隔离
        listed = await client.get("/api/v2/artifacts?page=1&page_size=10", headers=h1)
        assert listed.status_code == 200 and listed.json()["total"] == 1
        assert (await client.get(f"/api/v2/artifacts/{aid}", headers=h2)).status_code == 404

        # 下载原始字节流
        dl = await client.get(f"/api/v2/artifacts/{aid}/content", headers=h1)
        assert dl.status_code == 200
        assert dl.content == payload.encode("utf-8")
        assert dl.headers["x-content-type-options"] == "nosniff"
        etag = f'"{art["sha256"]}"'
        assert dl.headers["etag"] == etag
        assert dl.headers["accept-ranges"] == "bytes"

        # ETag / If-None-Match -> 304 Not Modified
        not_mod = await client.get(f"/api/v2/artifacts/{aid}/content", headers={**h1, "If-None-Match": etag})
        assert not_mod.status_code == 304
        assert not_mod.content == b""

        # Range -> 206 Partial Content
        raw_bytes = payload.encode("utf-8")
        partial = await client.get(f"/api/v2/artifacts/{aid}/content", headers={**h1, "Range": "bytes=0-9"})
        assert partial.status_code == 206
        assert partial.content == raw_bytes[:10]
        assert partial.headers["content-range"] == f"bytes 0-9/{len(raw_bytes)}"

        # 通用文本切片分页 + SHA-256 一致性校验 + 越界保护
        s1 = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=0&limit=10&expected_sha256={art['sha256']}", headers=h1)
        assert s1.status_code == 200
        assert s1.json()["text_fragment"] == payload[:10]
        assert s1.json()["next_offset"] == 10
        assert s1.json()["complete"] is False

        s2 = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=10&limit=100", headers=h1)
        assert s2.status_code == 200
        assert s2.json()["text_fragment"] == payload[10:]
        assert s2.json()["complete"] is True
        assert s2.json()["next_offset"] is None

        bad_sha = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=0&expected_sha256={'0' * 64}", headers=h1)
        assert bad_sha.status_code == 409

        bad_off = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=9999", headers=h1)
        assert bad_off.status_code == 400

        # 删除后不可访问
        deleted = await client.post(f"/api/v2/artifacts/{aid}/delete", headers=h1)
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/artifacts/{aid}", headers=h1)).status_code == 404


@pytest.mark.anyio
async def test_artifact_download_and_slices_detect_s3_tamper(tmp_path: Path, fake_s3) -> None:
    """篡改对象存储中的字节后，下载与切片接口均检测 SHA-256 不一致并拒绝。"""
    from app.core.config import get_config
    from app.models.artifact import Artifact

    async with v2_test_env(
        tmp_path,
        db_name="artifacts-tamper.db",
        users=_ARTIFACT_USERS,
    ) as env:
        h1 = env.auth("art-u1")
        payload = b"0123456789abcdef-streaming-body"
        art = await presigned_upload_file(env.client, h1, "stream.txt", payload, s3_client=fake_s3)
        art_id = art["id"]

        cfg = get_config()
        async with env.sessions() as db:
            stored = await db.get(Artifact, art_id)
            assert stored is not None
            fake_s3.overwrite_bytes(cfg.ARTIFACT_S3_BUCKET, f"{cfg.ARTIFACT_S3_PREFIX}{stored.storage_key}", b"X" * len(payload))

        assert (await env.client.get(f"/api/v2/artifacts/{art_id}/content", headers=h1)).status_code == 404
        assert (await env.client.get(f"/api/v2/artifacts/{art_id}/slices", headers=h1)).status_code == 409


@pytest.mark.anyio
async def test_artifact_office_pdf_upload_raw_download_and_extraction(tmp_path: Path):
    """验证 Office/PDF 原始上传、原字节流下载与服务端文本抽取（服务端 HTML 预览已移除）。"""
    from app.services.artifacts.codecs import extract_document

    async with v2_test_env(
        tmp_path,
        db_name="artifacts-v2.db",
        users=_ARTIFACT_USERS,
    ) as env:
        client = env.client
        h1 = env.auth("art-u1")
        files = [
            (
                "report.docx",
                build_docx_bytes("# 标题\n正文段落内容"),
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "正文段落内容",
            ),
            ("doc.pdf", build_pdf_bytes("PDF extract test"), "application/pdf", "PDF extract test"),
            (
                "sheet.xlsx",
                build_xlsx_bytes([("汇总", [["项目", "金额"], ["云资源", 120]])]),
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "云资源",
            ),
            (
                "deck.pptx",
                build_pptx_bytes([{"title": "第一页", "bullets": ["要点 A"], "notes": "备注内容"}]),
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
                "要点 A",
            ),
        ]
        for filename, content, mime, expected_snippet in files:
            art = await presigned_upload_file(client, h1, filename, content, content_type=mime)
            aid = art["id"]
            dl = await client.get(f"/api/v2/artifacts/{aid}/content", headers=h1)
            assert dl.status_code == 200 and dl.content == content
            assert (await client.get(f"/api/v2/artifacts/{aid}/preview", headers=h1)).status_code == 404
            extracted = extract_document(content, mime, max_bytes=1024 * 1024)
            assert expected_snippet in extracted.text


@pytest.mark.anyio
async def test_presigned_upload_lifecycle_limits_abort_gc_and_runtime_limits(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证 S3 预签名两阶段直传闭环、幂等 complete、未上传拦截、图片/文档差异上限、坏魔数清理、过期 PENDING GC 与运行限额。"""
    async with v2_test_env(
        tmp_path,
        db_name="artifacts-presign.db",
        users=_ARTIFACT_USERS,
    ) as env:
        client = env.client
        h1 = env.auth("art-u1")

        # 1) GET /api/v2/platform/runtime-limits 返回最新配额 SSOT
        limits_resp = await client.get("/api/v2/platform/runtime-limits", headers=h1)
        assert limits_resp.status_code == 200, limits_resp.text
        limits_body = limits_resp.json()
        assert limits_body["max_files"] == 20
        assert limits_body["upload_max_bytes"] == 104857600
        assert limits_body["image_upload_max_bytes"] == 20971520

        # 2) init -> 未上传时 complete 报错 -> S3 PUT -> complete 成功 -> 幂等重复 complete
        content = b"presigned upload hello world"
        init_resp = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "hello.txt", "byte_size": len(content), "content_type": "text/plain"},
        )
        assert init_resp.status_code == 201, init_resp.text
        init_body = init_resp.json()
        artifact_id = init_body["artifact_id"]
        assert init_body["method"] == "PUT"
        assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in init_body["upload_url"]
        assert init_body["headers"] == {"Content-Type": "text/plain"}
        assert init_body["max_bytes"] == 104857600
        assert fake_s3.presign_calls

        # 尚未向 S3 PUT 时调用 complete -> 422（且占位保留，允许客户端继续 PUT 后再 complete）
        not_uploaded = await client.post(f"/api/v2/artifacts/uploads/{artifact_id}/complete", headers=h1)
        assert not_uploaded.status_code == 422, not_uploaded.text

        # 客户端直传 S3 后调用 complete -> 200 READY
        put_presigned_upload(init_body["upload_url"], content, s3_client=fake_s3)
        completed_1 = await client.post(f"/api/v2/artifacts/uploads/{artifact_id}/complete", headers=h1)
        assert completed_1.status_code == 200, completed_1.text
        body_1 = completed_1.json()
        assert body_1["id"] == artifact_id
        assert body_1["byte_size"] == len(content)
        assert body_1["media_type"] == "text/plain"

        # 幂等重复 complete -> 200 且内容完全一致
        completed_2 = await client.post(f"/api/v2/artifacts/uploads/{artifact_id}/complete", headers=h1)
        assert completed_2.status_code == 200, completed_2.text
        assert completed_2.json()["id"] == body_1["id"]
        assert completed_2.json()["sha256"] == body_1["sha256"]

        # 3) 图片超 20 MiB 拦截，而普通文档 >20 MiB 且 <=100 MiB 放行，文档 >100 MiB 拦截
        img_over = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "huge.png", "byte_size": 20 * 1024 * 1024 + 1},
        )
        assert img_over.status_code == 413, img_over.text

        doc_mid = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "large-report.txt", "byte_size": 25 * 1024 * 1024},
        )
        assert doc_mid.status_code == 201, doc_mid.text
        assert doc_mid.json()["max_bytes"] == 104857600

        doc_over = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "too-big.txt", "byte_size": 100 * 1024 * 1024 + 1},
        )
        assert doc_over.status_code == 413, doc_over.text

        # 4) 伪造内容/坏魔数 complete 失败 -> 自动标记 DELETED 并删除 S3 对象
        fake_pdf_bytes = b"definitely-not-a-pdf-magic-header"
        bad_init = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "spoofed.pdf", "byte_size": len(fake_pdf_bytes)},
        )
        assert bad_init.status_code == 201, bad_init.text
        bad_id = bad_init.json()["artifact_id"]
        bucket, obj_key = put_presigned_upload(bad_init.json()["upload_url"], fake_pdf_bytes, s3_client=fake_s3)
        assert fake_s3.exists(bucket, obj_key)

        bad_complete = await client.post(f"/api/v2/artifacts/uploads/{bad_id}/complete", headers=h1)
        assert bad_complete.status_code in {415, 422}, bad_complete.text
        assert not fake_s3.exists(bucket, obj_key)
        async with env.sessions() as db:
            bad_row = await db.get(Artifact, bad_id)
            assert bad_row is not None
            assert bad_row.state == ArtifactState.DELETED
            assert bad_row.is_deleted == 1

        # 5) 过期 UPLOAD/PENDING 占位被 prune_artifacts 清理（含 S3 未完成残留对象）
        stale_init = await client.post(
            "/api/v2/artifacts/uploads/init",
            headers=h1,
            json={"filename": "abandoned.txt", "byte_size": 12},
        )
        assert stale_init.status_code == 201, stale_init.text
        stale_id = stale_init.json()["artifact_id"]
        stale_bucket, stale_key = put_presigned_upload(stale_init.json()["upload_url"], b"abandoned...", s3_client=fake_s3)
        assert fake_s3.exists(stale_bucket, stale_key)

        async with env.sessions.begin() as db:
            stale_row = await db.get(Artifact, stale_id)
            assert stale_row is not None
            assert stale_row.state == ArtifactState.PENDING
            stale_row.expires_at = shanghai_now(naive=True) - timedelta(minutes=5)

        pruned_expired, _ = await prune_artifacts(env.sessions, settings=get_config().to_artifact_settings())
        assert pruned_expired >= 1
        assert not fake_s3.exists(stale_bucket, stale_key)
        async with env.sessions() as db:
            stale_after = await db.get(Artifact, stale_id)
            assert stale_after is not None
            assert stale_after.state == ArtifactState.DELETED
            assert stale_after.is_deleted == 1


@pytest.mark.anyio
async def test_denylist_zip_validation_safe_inline_and_non_text_sandbox_context(tmp_path: Path, fake_s3) -> None:
    """验证高危黑名单拦截、ZIP 零解压安全校验、通用格式放行、HTML 防 XSS 强制 attachment，以及压缩包直通沙箱上下文。"""
    import io
    import zipfile
    from uuid import uuid4

    from app.services.artifacts.context import load_model_attachment_context

    def _make_zip(entries: dict[str, bytes]) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for name, content in entries.items():
                zf.writestr(name, content)
        return buf.getvalue()

    async with v2_test_env(
        tmp_path,
        db_name="artifacts-formats.db",
        users=(TestUserSpec(id=1, username="fmt-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        h1 = env.auth("fmt-owner")

        # 1. 高危可执行扩展名在 init 阶段直接拒绝（422）
        for blocked_name in ("virus.exe", "run.bat", "lib.dll", "setup.msi"):
            resp = await client.post(
                "/api/v2/artifacts/uploads/init",
                headers=h1,
                json={"filename": blocked_name, "byte_size": 16},
            )
            assert resp.status_code == 422, f"{blocked_name} should be blocked: {resp.text}"

        # 2. 合法 .zip 上传成功并转 READY
        good_zip = _make_zip({"data/report.csv": b"k,v\na,1\n"})
        zip_art = await presigned_upload_file(client, h1, "bundle.zip", good_zip, content_type="application/zip")
        assert zip_art["state"] == "ready"
        assert zip_art["media_type"] == "application/zip"

        # 3. 损坏 ZIP 与含路径穿越（Zip Slip）的 ZIP 在 complete 阶段拒绝（422）并自动清理 S3 对象
        for bad_name, bad_bytes in (
            ("corrupt.zip", b"not-a-valid-zip"),
            ("slip.zip", _make_zip({"../escape.txt": b"boom"})),
        ):
            init_resp = await client.post(
                "/api/v2/artifacts/uploads/init",
                headers=h1,
                json={"filename": bad_name, "byte_size": len(bad_bytes)},
            )
            assert init_resp.status_code == 201, init_resp.text
            init_data = init_resp.json()
            bucket, key = put_presigned_upload(init_data["upload_url"], bad_bytes)
            comp_resp = await client.post(f"/api/v2/artifacts/uploads/{init_data['artifact_id']}/complete", headers=h1)
            assert comp_resp.status_code == 422, f"{bad_name} should fail complete: {comp_resp.text}"
            assert not fake_s3.exists(bucket, key)

        # 4. 通用办公/代码/数据格式（.xls / .py / .parquet / .html）可正常上传
        for fname, payload in (
            ("legacy.xls", b"\xd0\xcf\x11\xe0legacy-xls"),
            ("script.py", b"print('ok')\n"),
            ("table.parquet", b"PAR1dummy-parquet"),
        ):
            uploaded = await presigned_upload_file(client, h1, fname, payload)
            assert uploaded["state"] == "ready"

        html_art = await presigned_upload_file(client, h1, "page.html", b"<html><script>alert(1)</script></html>")
        assert html_art["state"] == "ready"
        # HTML 即使请求 disposition=inline 也必须强制降级为 attachment（防 XSS）
        dl_html = await client.get(f"/api/v2/artifacts/{html_art['id']}/content?disposition=inline", headers=h1)
        assert dl_html.status_code == 200
        assert dl_html.headers["content-disposition"].startswith("attachment;")
        assert dl_html.headers["x-content-type-options"] == "nosniff"

        # 5. 会话提交携带 .zip 于 artifact_ids 与 context_artifact_ids 不再报 422，并输出 /input/*.zip 沙箱清单
        sess = await client.post("/api/v2/sessions", headers=h1, json={"title": "ZIP 分析"})
        assert sess.status_code == 201
        sid = sess.json()["id"]
        run_resp = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={
                "input_text": "请解压并分析 bundle.zip",
                "artifact_ids": [zip_art["id"]],
                "context_artifact_ids": [zip_art["id"]],
            },
        )
        assert run_resp.status_code == 201, run_resp.text
        run_id = run_resp.json()["id"]
        async with env.sessions() as db:
            ctx_text = await load_model_attachment_context(
                db,
                run_id,
                1,
                settings=get_config().to_artifact_settings(),
                has_code_sandbox=True,
            )
        assert ctx_text is not None
        assert "/input/bundle.zip" in ctx_text
        assert "压缩包或非纯文本格式" in ctx_text
