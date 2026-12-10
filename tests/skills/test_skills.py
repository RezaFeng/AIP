# -*- coding: utf-8 -*-
"""Skill 不可变包仓库 v2 测试：ZIP 安全校验、导入发布、版本列表/详情、O(1) 回滚、导出/预览、可见性隔离与删除配额回收。"""

import io
from pathlib import Path
import zipfile

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


def _make_skill_zip(name: str, description: str, *, extra_files: dict[str, bytes] | None = None) -> bytes:
    buf = io.BytesIO()
    skill_md = f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n\n{description}\n"
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{name}/SKILL.md", skill_md.encode("utf-8"))
        for rel, data in (extra_files or {}).items():
            zf.writestr(f"{name}/{rel}", data)
    return buf.getvalue()


@pytest.mark.anyio
async def test_skill_import_versions_rollback_export_visibility_and_delete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async with v2_test_env(
        tmp_path,
        db_name="skills-v2.db",
        users=(
            TestUserSpec(id=1, username="sk-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="sk-other", role=UserRole.USER),
        ),
        monkeypatch=monkeypatch,
        local_artifacts=True,
        sandbox_storage=True,
    ) as env:
        client = env.client
        h1 = env.auth("sk-owner")
        h2 = env.auth("sk-other")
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
