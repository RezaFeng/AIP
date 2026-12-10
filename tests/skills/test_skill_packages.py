# -*- coding: utf-8 -*-
"""验证不可变 Skill 包仓库契约、纵深安全校验、单飞只读缓存与独立 /skills 隔离。"""

import app.services.skills.package as skill_package
import app.services.skills.registry as skill_registry
import asyncio
import httpx
import io
import pytest
import stat
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.security import get_current_admin
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, ScriptSandboxSettings
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun
from app.models.skill import RunSkill, Skill, SkillVersion
from app.services.artifacts.store import ArtifactValidationError
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.grep_kernel import normalize_skill_relpath
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.skills.bindings import activate_run_skill, load_sandbox_skill_manifest, resolve_run_skill
from app.services.skills.package import (
    MAX_PACKAGE_BYTES,
    MAX_RESOURCE_BYTES,
    inspect_package_files,
    normalize_package_path,
    pack_package_zip,
    parse_skill_frontmatter,
    unpack_package_zip,
)
from tests.skills._helpers import skill_text
from tests.support.artifacts import build_docx_bytes


def template_bytes(text: str = "模板示例") -> bytes:
    return build_docx_bytes(text)


@asynccontextmanager
async def isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """在隔离数据库与私有存储目录执行真实 HTTP 契约。"""
    root = tmp_path / "resources"
    root.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
    monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sandbox_dir))
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'packages.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add_all([Admin(id=1, username="owner", password="test-only"), Admin(id=2, username="other", password="test-only")])

    async def database():
        async with sessions() as db:
            yield db

    async def actor():
        async with sessions() as db:
            return await db.get(Admin, 1)

    app.dependency_overrides[get_db_session] = database
    app.dependency_overrides[get_current_admin] = actor
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield client, sessions, root, sandbox_dir
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        app.dependency_overrides.pop(get_current_admin, None)
        await engine.dispose()


def test_immutable_publish_version_isolation_and_readonly_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """不可变版本严格隔离：新版发布不影响历史 Run 固定版本，支持文件只读下载/预览、跨用户鉴权与实时撤权。"""

    async def exercise() -> None:
        async with isolated(tmp_path, monkeypatch) as (client, sessions, _root, _sbx):
            raw_docx = template_bytes()
            v1_zip = pack_package_zip(
                {
                    "SKILL.md": skill_text("review-package", "原始指南", "v1 审查资料").encode("utf-8"),
                    "references/policy.md": "原始准则".encode("utf-8"),
                    "assets/templates/report.docx": raw_docx,
                }
            )
            imported = await client.post(
                "/api/v1/skills/import",
                files={"file": ("review-package.zip", v1_zip, "application/zip")},
            )
            assert imported.status_code == 201, imported.text
            skill_id = imported.json()["data"]["id"]
            prefix = f"/api/v1/skills/{skill_id}"

            # 固定历史 Run 到 v1
            async with sessions.begin() as db:
                db.add(RunSkill(run_id="old-run", skill_id=skill_id, skill_version=1))

            # 发布 v2
            v2_zip = pack_package_zip(
                {
                    "SKILL.md": skill_text("review-package", "新版指南", "v2 审查资料").encode("utf-8"),
                    "references/policy.md": "新准则".encode("utf-8"),
                    "assets/templates/report.docx": raw_docx,
                }
            )
            pub_v2 = await client.post(
                prefix + "/versions",
                files={"file": ("review-package-v2.zip", v2_zip, "application/zip")},
            )
            assert pub_v2.status_code == 201, pub_v2.text
            assert pub_v2.json()["data"]["current_version"] == 2

            # 历史 Run 仍固定在 v1
            async with sessions() as db:
                resolved = await resolve_run_skill(db, "old-run", 1, "review-package")
                assert resolved.version == 1

            # v1 O(1) 零重打包导出，字节无损且带规范单根前缀
            repack_calls = 0
            orig_unpack = skill_package.unpack_package_zip
            orig_pack = skill_package.pack_package_zip

            def spy_unpack(*args, **kwargs):
                nonlocal repack_calls
                repack_calls += 1
                return orig_unpack(*args, **kwargs)

            def spy_pack(*args, **kwargs):
                nonlocal repack_calls
                repack_calls += 1
                return orig_pack(*args, **kwargs)

            monkeypatch.setattr(skill_package, "unpack_package_zip", spy_unpack)
            monkeypatch.setattr(skill_package, "pack_package_zip", spy_pack)
            exported_v1 = await client.get(prefix + "/export", params={"version": 1})
            assert exported_v1.status_code == 200, exported_v1.text
            assert repack_calls == 0
            with zipfile.ZipFile(io.BytesIO(exported_v1.content)) as zf:
                assert all(name.startswith("review-package/") for name in zf.namelist())
            unpacked_v1 = unpack_package_zip(exported_v1.content)
            assert unpacked_v1["assets/templates/report.docx"] == raw_docx
            assert unpacked_v1["references/policy.md"].decode("utf-8") == "原始准则"

            # 只读 DOCX 预览接口正常工作
            preview = await client.get(prefix + "/files/preview", params={"path": "assets/templates/report.docx", "version": 1})
            assert preview.status_code == 200, preview.text

            # 设为公开后，非所有者仅能看到当前生效版本 v2，不可访问历史 v1，转私有立即 404
            assert (await client.patch(prefix, json={"visibility": "public"})).status_code == 200

            async def other():
                async with sessions() as db:
                    return await db.get(Admin, 2)

            app.dependency_overrides[get_current_admin] = other
            detail = (await client.get(prefix)).json()["data"]
            assert detail["readonly"] is True
            assert [v["version"] for v in detail["versions"]] == [2]
            assert (await client.get(prefix + "/files", params={"path": "references/policy.md", "version": 1})).status_code == 404
            current_file = await client.get(prefix + "/files", params={"path": "references/policy.md", "version": 2})
            assert current_file.status_code == 200 and current_file.text == "新准则"

            async with sessions.begin() as db:
                (await db.get(Skill, skill_id)).visibility = Visibility.PRIVATE
            assert (await client.get(prefix + "/export", params={"version": 2})).status_code == 404

    asyncio.run(exercise())


def test_quota_failure_rolls_back_artifact_and_skill_atomically(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """配额失败按业务 400 返回且不残留私有 ZIP 文件或半成品数据库记录。"""

    async def exercise() -> None:
        async with isolated(tmp_path, monkeypatch) as (client, sessions, root, _sbx):

            async def quota(*args, **kwargs):
                raise ArtifactValidationError("文件数量或存储容量超过用户配额")

            monkeypatch.setattr(skill_registry, "enforce_owner_quota", quota)
            raw_zip = pack_package_zip({"SKILL.md": skill_text("limited").encode("utf-8")})
            response = await client.post(
                "/api/v1/skills/import",
                files={"file": ("limited.zip", raw_zip, "application/zip")},
            )
            assert response.status_code == 400, response.text
            assert not list(root.iterdir())
            async with sessions() as db:
                assert await db.scalar(select(Skill)) is None
                assert await db.scalar(select(SkillVersion)) is None

    asyncio.run(exercise())


@pytest.mark.parametrize("path", ["../bad", "/tmp/bad", "references/../bad", "a//b", "a\\b", ".secret", "assets/C:bad", "x\x00"])
def test_package_path_rejects_escape(path: str) -> None:
    """逻辑路径拒绝目录逃逸、隐藏段与跨平台歧义。"""
    with pytest.raises(ValueError):
        normalize_package_path(path)


def test_zip_security_guards_forged_headers_and_yaml_anchors() -> None:
    """流式累计真实解压字节数击败伪造 ZipInfo 头，同时拒绝路径穿越、软链接、单文件超限、大小写/目录冲突及 YAML 锚点。"""
    # 0. 路径穿越与目录项逃逸拒绝
    for entry in ("../outside", "/outside", "folder/../outside", "folder\\outside", ".hidden", "../outside/"):
        esc_buf = io.BytesIO()
        with zipfile.ZipFile(esc_buf, "w") as archive:
            archive.writestr("SKILL.md", skill_text("safe"))
            archive.writestr(entry, "" if entry.endswith("/") else "secret")
        with pytest.raises(ValueError):
            unpack_package_zip(esc_buf.getvalue())

    # 1. 伪造压缩包总大小超限与单文件超限（真实读取字节计数拦截）
    bomb_buf = io.BytesIO()
    with zipfile.ZipFile(bomb_buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        for i in range(5):
            archive.writestr(f"assets/chunk_{i}.bin", b"A" * (MAX_PACKAGE_BYTES // 4))
    with pytest.raises(ValueError):
        unpack_package_zip(bomb_buf.getvalue())

    huge_single = io.BytesIO()
    with zipfile.ZipFile(huge_single, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        archive.writestr("assets/huge.txt", "x" * (MAX_RESOURCE_BYTES + 1))
    with pytest.raises(ValueError):
        unpack_package_zip(huge_single.getvalue())

    # 2. 软链接拒绝
    link_buf = io.BytesIO()
    with zipfile.ZipFile(link_buf, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        info = zipfile.ZipInfo("scripts/link.py")
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(info, "/etc/passwd")
    with pytest.raises(ValueError):
        unpack_package_zip(link_buf.getvalue())

    # 3. 大小写碰撞与目录前缀冲突
    with pytest.raises(ValueError):
        inspect_package_files({"SKILL.md": skill_text("safe").encode(), "skill.md": b"x"})
    with pytest.raises(ValueError):
        inspect_package_files({"SKILL.md": skill_text("safe").encode(), "references": b"x", "references/a.md": b"y"})

    # 4. YAML 锚点/别名拒绝
    with pytest.raises(ValueError, match="锚点"):
        parse_skill_frontmatter("---\nname: &a safe\ndescription: *a\n---\nbody\n")


def test_skill_upload_limit_precedes_multipart_parsing() -> None:
    """声明长度与无长度分块超限均在 multipart 解析前返回 413。"""
    from app.core.middleware import ArtifactUploadLimitMiddleware

    async def exercise() -> None:
        for path, limit in (
            ("/api/v1/skills/import", 33),
            ("/api/v1/skills/1/versions", 33),
        ):
            for declared in (True, False):
                events = []
                invoked = False

                async def downstream(scope, receive, send):
                    nonlocal invoked
                    invoked = True
                    await receive()
                    await send({"type": "http.response.start", "status": 200, "headers": []})
                    await send({"type": "http.response.body", "body": b"ok"})

                async def receive():
                    return {"type": "http.request", "body": b"x" * (limit * 1024 * 1024 + 1), "more_body": False}

                async def send(event):
                    events.append(event)

                scope = {
                    "type": "http",
                    "path": path,
                    "method": "POST",
                    "headers": [(b"content-length", str(limit * 1024 * 1024 + 1).encode())] if declared else [],
                }
                await ArtifactUploadLimitMiddleware(downstream)(scope, receive, send)
                assert events[0]["status"] == 413
                assert invoked is not declared

    asyncio.run(exercise())


def test_legacy_draft_and_template_endpoints_removed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """已退役的在线草稿、脚本试运行与模板接口均返回 404/405。"""

    async def exercise() -> None:
        async with isolated(tmp_path, monkeypatch) as (client, _sessions, _root, _sbx):
            assert (await client.post("/api/v1/skills", json={"files": {}})).status_code == 405
            assert (await client.post("/api/v1/skills/packages", json={"name": "legacy"})).status_code in {404, 405}
            assert (await client.put("/api/v1/skills/1/draft", json={"expected_revision": 1})).status_code in {404, 405}
            assert (await client.post("/api/v1/skills/1/draft/publish", json={"expected_revision": 1})).status_code in {404, 405}
            assert (await client.post("/api/v1/skills/1/draft/scripts/test", json={})).status_code in {404, 405}
            assert (await client.get("/api/v1/skills/1/workspace")).status_code == 404
            assert (await client.post("/api/v1/skills/1/templates")).status_code == 404

    asyncio.run(exercise())


def test_content_hash_cache_reuse_and_readonly_skills_mount(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证未激活零水合、激活后单飞去重写入独立只读 /skills/、真实缓存无隐藏文件且与 /workspace 完全隔离。"""
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700)
    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(mode=0o700)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sbx_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
    )

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cache.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password="x"))
            async with sessions() as db:
                raw_zip = pack_package_zip(
                    {
                        "SKILL.md": skill_text("cached-pkg", "指南").encode("utf-8"),
                        "references/a.md": b"alpha",
                        "references/b.md": b"beta",
                        "assets/data.txt": b"payload",
                    }
                )
                skill, _, _ = await skill_registry.import_skill_zip(db, 1, raw_zip, artifact_settings=settings.artifact)
            async with sessions.begin() as db:
                db.add(RunSkill(run_id="r-cache", skill_id=skill.id, skill_version=1, activated=False))
                run_obj = AgentRun(id="r-cache", owner_id=1, session_id="s-cache", thread_id="t-cache", state="running")
                db.add(run_obj)

            zip_fetches = 0
            orig_fetch = skill_registry.read_version_zip_bytes

            async def spy_fetch(*args, **kwargs):
                nonlocal zip_fetches
                zip_fetches += 1
                await asyncio.sleep(0.02)
                return await orig_fetch(*args, **kwargs)

            monkeypatch.setattr(skill_registry, "read_version_zip_bytes", spy_fetch)

            # 1. 未经 load_skill 激活时，L3 沙箱清单为空且零 ZIP 读取
            assert await load_sandbox_skill_manifest(sessions, "r-cache", 1, settings) == []
            backend = LocalBwrapBackend(settings.code_sandbox)
            manager = SandboxSessionManager(backend=backend, settings=settings)
            handle = await manager.acquire_for_run(sessions, run_obj, settings)
            try:
                assert await handle.instance.list_skill_files() == []
                assert zip_fetches == 0

                # 2. 激活后 load_sandbox_skill_manifest 单 SQL 返回全部 4 文件（相对 /skills 根），仍零 ZIP 读取
                async with sessions.begin() as db:
                    await activate_run_skill(db, "r-cache", skill.id, 1)
                specs = await load_sandbox_skill_manifest(sessions, "r-cache", 1, settings)
                assert len(specs) == 4
                assert zip_fetches == 0

                # 3. 并发读取全部 4 个文件：进程内 Singleflight 去重，仅冷拉 1 次 ZIP！
                contents = await asyncio.gather(*(spec.read_bytes() for spec in specs))
                assert zip_fetches == 1
                assert dict(zip([s.rel_path for s in specs], contents, strict=True))["cached-pkg/references/a.md"] == b"alpha"

                # 4. 真实缓存目录 sbx_dir/packages 非空且无任何隐藏点文件
                cache_root = sbx_dir / "packages"
                assert cache_root.exists() and list(cache_root.iterdir())
                hidden = [p for p in cache_root.rglob("*") if any(part.startswith(".") for part in p.relative_to(cache_root).parts)]
                assert hidden == []

                # 5. 通知激活并再次获取句柄，差量水合至独立只读 /skills/，/workspace 及其休眠快照完全干净
                manager.notify_run_skill_activated("r-cache")
                handle = await manager.acquire_for_run(sessions, run_obj, settings)
                skill_entries = await handle.instance.list_skill_files()
                assert {entry.path for entry in skill_entries} == {
                    "cached-pkg/SKILL.md",
                    "cached-pkg/assets/data.txt",
                    "cached-pkg/references/a.md",
                    "cached-pkg/references/b.md",
                }
                assert await handle.instance.read_skill_file("cached-pkg/references/a.md") == b"alpha"
                disk_skill_file = handle.instance.skills_dir / "cached-pkg/references/a.md"
                assert stat.S_IMODE(disk_skill_file.stat().st_mode) == 0o444

                await handle.instance.write_file("notes/user.txt", b"hello user")
                assert [e.path for e in await handle.instance.list_files()] == ["notes/user.txt"]
                tar_bytes = await handle.instance.export_workspace_tar()
                import tarfile

                with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:gz") as tf:
                    names = tf.getnames()
                assert names == ["notes/user.txt"]
            finally:
                await handle.instance.destroy()

            # 6. 工作区写入路径校验器拒绝修改独立只读 /skills/
            from langchain_core.tools import ToolException
            from app.services.tools.builtin.workspace import _resolve_writable_relpath

            with pytest.raises(ToolException, match="只读"):
                _resolve_writable_relpath("/skills/cached-pkg/SKILL.md")
            assert normalize_skill_relpath("/skills/cached-pkg/SKILL.md") == "cached-pkg/SKILL.md"
        finally:
            await engine.dispose()

    asyncio.run(exercise())
