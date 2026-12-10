# -*- coding: utf-8 -*-
"""私有文件域 v2 测试：批量上传校验、列表/详情/下载、多格式安全预览（DOCX/PDF/XLSX/PPTX/CSV）、UTF-8 切片与隔离删除。"""

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from tests.support.artifacts import build_docx_bytes, build_pdf_bytes, build_pptx_bytes, build_xlsx_bytes


@asynccontextmanager
async def _artifacts_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    storage_dir = tmp_path / "artifacts-store"
    storage_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(storage_dir))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'artifacts-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="art-u1", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(Admin(id=2, username="art-u2", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            h1 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'art-u1', 'password': 'StrongPass123!'})).json()['access_token']}"}
            h2 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'art-u2', 'password': 'StrongPass123!'})).json()['access_token']}"}
            yield client, h1, h2
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_artifact_upload_download_slices_isolation_and_delete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async with _artifacts_env(tmp_path, monkeypatch) as (client, h1, h2):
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

        # 通用文本切片分页 + SHA-256 一致性校验
        s1 = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=0&limit=10&expected_sha256={art['sha256']}", headers=h1)
        assert s1.status_code == 200
        assert s1.json()["text_fragment"] == payload[:10]
        assert s1.json()["complete"] is False

        bad_sha = await client.get(f"/api/v2/artifacts/{aid}/slices?offset=0&expected_sha256={'0' * 64}", headers=h1)
        assert bad_sha.status_code == 409

        # 删除后不可访问
        deleted = await client.post(f"/api/v2/artifacts/{aid}/delete", headers=h1)
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/artifacts/{aid}", headers=h1)).status_code == 404


@pytest.mark.anyio
async def test_artifact_office_and_pdf_previews(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async with _artifacts_env(tmp_path, monkeypatch) as (client, h1, _h2):
        files = [
            ("report.docx", build_docx_bytes("# 标题\n正文段落内容"), "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "html"),
            ("doc.pdf", build_pdf_bytes("PDF 正文测试"), "application/pdf", "html"),
            ("sheet.xlsx", build_xlsx_bytes([("汇总", [["项目", "金额"], ["云资源", 120]])]), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "sheets"),
            ("deck.pptx", build_pptx_bytes([{"title": "第一页", "bullets": ["要点 A"], "notes": "备注内容"}]), "application/vnd.openxmlformats-officedocument.presentationml.presentation", "html"),
        ]
        for filename, content, mime, expected_kind in files:
            up = await client.post("/api/v2/artifacts", headers=h1, files=[("files", (filename, content, mime))])
            assert up.status_code == 201, f"{filename}: {up.text}"
            aid = up.json()[0]["id"]
            pv = await client.get(f"/api/v2/artifacts/{aid}/preview", headers=h1)
            assert pv.status_code == 200, f"{filename}: {pv.text}"
            assert pv.json()["kind"] == expected_kind
