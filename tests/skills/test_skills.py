# -*- coding: utf-8 -*-
"""Skill 不可变包仓库 v2 与原生 pydantic_ai_harness.Skills 接入测试。"""

import io
from pathlib import Path
import zipfile

from pydantic_ai.workspaces import WorkspaceReadOnlyError
from pydantic_ai_harness import Skills
import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.skill import RunSkill
from app.services.skills.tool_source import SkillToolSource, _MountedSkillPackagesBackend
from app.services.tools.registry import ToolSourceContext
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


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

        # 版本分页 + current 别名详情 + 单文件读取/下载 + ZIP 导出
        vers = await client.get(f"/api/v2/skills/{sid}/versions?page=1&page_size=10", headers=h1)
        assert vers.status_code == 200 and vers.json()["total"] == 2

        cur_detail = await client.get(f"/api/v2/skills/{sid}/versions/current", headers=h1)
        assert cur_detail.status_code == 200 and cur_detail.json()["version"] == 2

        file_resp = await client.get(f"/api/v2/skills/{sid}/versions/current/files?path=references/guide.md", headers=h1)
        assert file_resp.status_code == 200 and b"Guide v2" in file_resp.content
        assert file_resp.headers["content-disposition"].startswith("inline;")

        dl_resp = await client.get(
            f"/api/v2/skills/{sid}/versions/current/files?path=references/guide.md&download=true",
            headers=h1,
        )
        assert dl_resp.status_code == 200 and dl_resp.headers["content-disposition"].startswith("attachment;")

        # HTML 预览路由已清理下线
        pv_resp = await client.get(f"/api/v2/skills/{sid}/versions/current/files/preview?path=references/guide.md", headers=h1)
        assert pv_resp.status_code == 404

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


@pytest.mark.anyio
async def test_mounted_skill_packages_backend_readonly_and_native_skills_source(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证无沙箱回退后端 _MountedSkillPackagesBackend 只读边界与 SkillToolSource 原生 Skills 组装。"""
    pkg_dir = tmp_path / "pkg-audit"
    (pkg_dir / "references").mkdir(parents=True)
    (pkg_dir / "SKILL.md").write_text("---\nname: audit-skill\ndescription: 审计技能\n---\n\n# Steps\n", encoding="utf-8")
    (pkg_dir / "references" / "guide.md").write_text("guide-content", encoding="utf-8")

    backend = _MountedSkillPackagesBackend({"audit-skill": pkg_dir})
    assert await backend.exists("/") is True
    assert await backend.exists("/audit-skill/SKILL.md") is True
    assert await backend.exists("/audit-skill/../escape.txt") is False
    assert [e.name for e in await backend.list_dir("/")] == ["audit-skill"]
    assert (await backend.read_bytes("/audit-skill/references/guide.md")).decode("utf-8") == "guide-content"
    with pytest.raises(WorkspaceReadOnlyError):
        await backend.write_bytes("/audit-skill/new.txt", b"x")
    with pytest.raises(WorkspaceReadOnlyError):
        await backend.make_dir("/audit-skill/sub")
    with pytest.raises(WorkspaceReadOnlyError):
        await backend.remove("/audit-skill/SKILL.md")

    async with v2_test_env(
        tmp_path,
        db_name="skills-source.db",
        users=(TestUserSpec(id=1, username="sk-run", role=UserRole.USER),),
        monkeypatch=monkeypatch,
        local_artifacts=True,
        sandbox_storage=True,
    ) as env:
        z = _make_skill_zip("audit-skill", "审计技能", extra_files={"references/guide.md": b"ref-body"})
        imp = await env.client.post(
            "/api/v2/skills",
            headers=env.auth("sk-run"),
            files={"file": ("audit-skill.zip", z, "application/zip")},
        )
        assert imp.status_code == 201
        skill_id = imp.json()["id"]

        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            run = AgentRun(id="run-skill-1", owner_id=1, thread_id="t-1", session_id="s-1", model_id=1, state=RunState.RUNNING)
            db.add(run)
            db.add(RunSkill(run_id=run.id, skill_id=skill_id, skill_version=1, activated=False))
            await db.flush()

        source = SkillToolSource()
        app_settings = AppSettings(
            artifact=ArtifactStorageSettings(storage_backend="local", storage_dir=str(tmp_path / "artifacts-store")),
            code_sandbox=CodeSandboxSettings(storage_dir=str(tmp_path / "sandbox-store")),
        )
        async with env.sessions() as db:
            loaded_model = await db.get(ModelCatalog, 1)
            loaded_run = await db.get(AgentRun, "run-skill-1")
            assert loaded_model is not None and loaded_run is not None

            # 有沙箱时直接挂载 /skills 只读目录
            sandbox_ctx = ToolSourceContext(
                sessions=env.sessions,
                model=loaded_model,
                sandbox_manager=object(),  # type: ignore[arg-type]
                settings=app_settings,
            )
            sandbox_caps = await source.capabilities(db, loaded_run, context=sandbox_ctx)
            assert len(sandbox_caps) == 1 and isinstance(sandbox_caps[0], Skills)
            assert sandbox_caps[0].directories == ("/skills",)
            assert sandbox_caps[0].read_files is True

            # 无沙箱时回退至 _MountedSkillPackagesBackend
            no_sandbox_ctx = ToolSourceContext(
                sessions=env.sessions,
                model=loaded_model,
                sandbox_manager=None,
                settings=app_settings,
            )
            fallback_caps = await source.capabilities(db, loaded_run, context=no_sandbox_ctx)
            assert len(fallback_caps) == 1 and isinstance(fallback_caps[0], Skills)
            assert fallback_caps[0].directories == ("/",)
            assert fallback_caps[0].workspace is not None

            specs = await source.specs(db, loaded_run, context=no_sandbox_ctx)
            assert {s.name for s in specs} == {"load_capability", "read_skill_file"}
