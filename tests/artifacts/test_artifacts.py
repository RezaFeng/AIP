# -*- coding: utf-8 -*-
"""私有文件域 v2 测试：批量上传校验、列表/详情/下载、Office/PDF 文本抽取、UTF-8 切片与隔离删除。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from tests.support.artifacts import build_docx_bytes, build_pdf_bytes, build_pptx_bytes, build_xlsx_bytes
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
        # 拒绝空文件与非法格式
        bad_empty = await client.post("/api/v2/artifacts", headers=h1, files=[("files", ("empty.txt", b"", "text/plain"))])
        assert bad_empty.status_code == 400
        bad_ext = await client.post("/api/v2/artifacts", headers=h1, files=[("files", ("evil.exe", b"MZ", "application/octet-stream"))])
        assert bad_ext.status_code == 400

        # 上传文本文件
        payload = "第一段内容。\n" + ("A" * 50)
        up = await client.post(
            "/api/v2/artifacts",
            headers=h1,
            files=[("files", ("notes.txt", payload.encode("utf-8"), "text/plain"))],
        )
        assert up.status_code == 201, up.text
        art = up.json()[0]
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
        up = await env.client.post(
            "/api/v2/artifacts",
            headers=h1,
            files=[("files", ("stream.txt", payload, "text/plain"))],
        )
        assert up.status_code == 201, up.text
        art_id = up.json()[0]["id"]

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
            up = await client.post("/api/v2/artifacts", headers=h1, files=[("files", (filename, content, mime))])
            assert up.status_code == 201, f"{filename}: {up.text}"
            aid = up.json()[0]["id"]
            dl = await client.get(f"/api/v2/artifacts/{aid}/content", headers=h1)
            assert dl.status_code == 200 and dl.content == content
            assert (await client.get(f"/api/v2/artifacts/{aid}/preview", headers=h1)).status_code == 404
            extracted = extract_document(content, mime, max_bytes=1024 * 1024)
            assert expected_snippet in extracted.text
