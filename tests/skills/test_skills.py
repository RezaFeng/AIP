# -*- coding: utf-8 -*-
"""Skill 不可变包仓库 v2 测试：ZIP 安全校验、导入发布、版本列表/详情、O(1) 回滚、导出/预览、可见性隔离与删除配额回收。"""

from contextlib import asynccontextmanager
import io
from pathlib import Path
import zipfile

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


def _make_skill_zip(name: str, description: str, *, extra_files: dict[str, bytes] | None = None) -> bytes:
    buf = io.BytesIO()
    skill_md = f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n\n{description}\n"
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{name}/SKILL.md", skill_md.encode("utf-8"))
        for rel, data in (extra_files or {}).items():
            zf.writestr(f"{name}/{rel}", data)
    return buf.getvalue()


@asynccontextmanager
async def _skills_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    storage_dir = tmp_path / "skill-artifacts"
    storage_dir.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "skill-sandbox"
    sandbox_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(storage_dir))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
    monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sandbox_dir))

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'skills-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="sk-owner", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(Admin(id=2, username="sk-other", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            h1 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'sk-owner', 'password': 'StrongPass123!'})).json()['access_token']}"}
            h2 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'sk-other', 'password': 'StrongPass123!'})).json()['access_token']}"}
            yield client, h1, h2
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_skill_import_versions_rollback_export_visibility_and_delete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async with _skills_env(tmp_path, monkeypatch) as (client, h1, h2):
        # 入门模板下载
        tpl = await client.get("/api/v2/skills/template", headers=h1)
        assert tpl.status_code == 200 and tpl.headers["content-type"] == "application/zip"

        # 拒绝路径穿越 ZIP
        bad_buf = io.BytesIO()
        with zipfile.ZipFile(bad_buf, "w") as zf:
            zf.writestr("../escape.txt", b"bad")
        bad = await client.post("/api/v2/skills", headers=h1, files={"file": ("bad.zip", bad_buf.getvalue(), "application/zip")})
        assert bad.status_code == 400

        # 导入 v1
        z1 = _make_skill_zip("contract-check", "合同条款核查 v1", extra_files={"references/guide.md": b"# Guide v1"})
        imp = await client.post(
            "/api/v2/skills",
            headers=h1,
            files={"file": ("contract-check.zip", z1, "application/zip")},
            data={"category": "法务", "visibility": "private", "enabled": "true"},
        )
        assert imp.status_code == 201, imp.text
        skill = imp.json()
        sid = skill["id"]
        assert skill["current_version"] == 1
        assert imp.headers["etag"] == '"v1"'

        # 私有 Skill 对其他用户不可见
        assert (await client.get(f"/api/v2/skills/{sid}", headers=h2)).status_code == 404

        # 发布 v2
        z2 = _make_skill_zip("contract-check", "合同条款核查 v2", extra_files={"references/guide.md": b"# Guide v2"})
        pub2 = await client.post(
            f"/api/v2/skills/{sid}/versions",
            headers=h1,
            files={"file": ("contract-check-v2.zip", z2, "application/zip")},
        )
        assert pub2.status_code == 201, pub2.text
        assert pub2.json()["current_version"] == 2

        # 版本分页 + current 别名详情 + 单文件读取/预览 + ZIP 导出
        vers = await client.get(f"/api/v2/skills/{sid}/versions?page=1&page_size=10", headers=h1)
        assert vers.status_code == 200 and vers.json()["total"] == 2

        cur_detail = await client.get(f"/api/v2/skills/{sid}/versions/current", headers=h1)
        assert cur_detail.status_code == 200 and cur_detail.json()["version"] == 2

        file_resp = await client.get(f"/api/v2/skills/{sid}/versions/current/files?path=references/guide.md", headers=h1)
        assert file_resp.status_code == 200 and b"Guide v2" in file_resp.content

        pv_resp = await client.get(f"/api/v2/skills/{sid}/versions/current/files/preview?path=references/guide.md", headers=h1)
        assert pv_resp.status_code == 200 and "Guide v2" in pv_resp.json()["content"]

        arch = await client.get(f"/api/v2/skills/{sid}/versions/1/archive", headers=h1)
        assert arch.status_code == 200 and arch.headers["content-type"] == "application/zip"

        # If-Match 乐观锁更新可见性为 public 并 O(1) 回滚到 v1
        upd = await client.post(
            f"/api/v2/skills/{sid}/update",
            headers={**h1, "If-Match": pub2.headers["etag"]},
            json={"visibility": "public", "current_version": 1},
        )
        assert upd.status_code == 200
        assert upd.json()["current_version"] == 1
        assert upd.json()["visibility"] == "public"

        # 公开后其他用户可读（readonly=True）但不可修改
        other_view = await client.get(f"/api/v2/skills/{sid}", headers=h2)
        assert other_view.status_code == 200 and other_view.json()["readonly"] is True
        assert (await client.post(f"/api/v2/skills/{sid}/delete", headers={**h2, "If-Match": upd.headers["etag"]})).status_code == 404

        # 所有者删除（If-Match）
        deleted = await client.post(f"/api/v2/skills/{sid}/delete", headers={**h1, "If-Match": upd.headers["etag"]})
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/skills/{sid}", headers=h1)).status_code == 404
