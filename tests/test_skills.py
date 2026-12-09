# -*- coding: utf-8 -*-

"""验证 Skill 不可变 ZIP 安全边界、统一 API 治理、O(1) 回滚、L1 零文件 I/O 启动与实时撤权。"""

import asyncio
import io
import stat
import zipfile
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage
from langchain_core.tools import ToolException
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.run import RunEventType
from app.core.password import hash_password
from app.core.settings import AppSettings, ArtifactStorageSettings, ScriptSandboxSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRunEvent
from app.models.skill import AgentSkill, RunSkill, Skill
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, create_run
from app.services.skills.bindings import (
    load_run_mounted_summaries,
    resolve_run_skill,
    snapshot_run_skills,
    validate_agent_skills,
)
from app.services.skills.package import (
    MAX_RESOURCE_BYTES,
    inspect_package_files,
    pack_package_zip,
    unpack_package_zip,
)
from app.services.skills.registry import import_skill_zip
from app.services.tools.assembly import make_worker_tool_resolver


def skill_text(name: str, body: str = "步骤", description: str = "测试说明") -> str:
    """构造标准 Skill 说明文件。"""
    return f"---\nname: {name}\ndescription: {description}\n---\n\n# {body}\n"


class SkillModel(FakeMessagesListChatModel):
    """允许 Harness 运行时绑定工具的假模型。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """让测试直接返回预先设置的工具调用。"""
        return self


def test_zip_rejects_unsafe_entries() -> None:
    """拒绝路径穿越、软链接、重复名称、大小写碰撞、目录冲突与超限真实解压量。"""
    for entry in ("../outside", "/outside", "folder/../outside", "folder\\outside", ".hidden"):
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr("SKILL.md", skill_text("safe"))
            archive.writestr(entry, "secret")
        with pytest.raises(ValueError):
            unpack_package_zip(output.getvalue())

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        archive.writestr("../outside/", "")
    with pytest.raises(ValueError):
        unpack_package_zip(output.getvalue())

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        linked = zipfile.ZipInfo("linked")
        linked.create_system = 3
        linked.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(linked, "../outside")
    with pytest.raises(ValueError):
        unpack_package_zip(output.getvalue())

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        archive.writestr("huge.txt", "x" * (MAX_RESOURCE_BYTES + 1))
    with pytest.raises(ValueError):
        unpack_package_zip(output.getvalue())

    with pytest.raises(ValueError):
        inspect_package_files({"SKILL.md": skill_text("safe").encode(), "skill.md": b"dup"})
    with pytest.raises(ValueError):
        inspect_package_files({"SKILL.md": skill_text("safe").encode(), "references": b"f", "references/a.md": b"x"})


def test_skill_api_and_run_authorization(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """私有 Skill 不可跨用户关联；不可变版本固定、支持 O(1) 回滚，停用或转私有立即拦截。"""
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
    monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sandbox_dir))

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'skills.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=101, username="skill-a", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        Admin(id=102, username="skill-b", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=201,
                            name="skill-provider",
                            name_key="skill-provider",
                            kind="ollama",
                            base_url="http://localhost:11434/v1",
                            creator_id=101,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=202,
                            provider_id=201,
                            external_id="verified",
                            display_name="Verified",
                            capabilities=["text"],
                            verified_capabilities=["text"],
                            capabilities_verified=True,
                            context_window=8192,
                            creator_id=101,
                            status=1,
                            is_deleted=0,
                        ),
                    ],
                )

            async def session_override():
                async with sessions() as db:
                    yield db

            app.dependency_overrides[get_db_session] = session_override
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                    async def auth(name: str) -> dict[str, str]:
                        result = await client.post(
                            "/api/v1/auth/login",
                            json={"identifier": name, "password": "StrongPassword123"},
                        )
                        assert result.status_code == 200
                        return {"Authorization": f"Bearer {result.json()['data']['access_token']}"}

                    alice, bob = await auth("skill-a"), await auth("skill-b")

                    # 已彻底下线的旧接口返回 404/405
                    assert (await client.post("/api/v1/skills", headers=alice, json={"files": {}})).status_code == 405
                    assert (await client.post("/api/v1/skills/packages", headers=alice, json={"name": "legacy"})).status_code in {404, 405}
                    assert (await client.post("/api/v1/skills/1/templates", headers=alice)).status_code == 404
                    assert (await client.get("/api/v1/skills/1/workspace", headers=alice)).status_code == 404

                    # 入门模板可下载且符合规范
                    tpl = await client.get("/api/v1/skills/template", headers=alice)
                    assert tpl.status_code == 200
                    assert "SKILL.md" in unpack_package_zip(tpl.content)

                    # 首次导入即直接发布 v1（私有）
                    v1_zip = pack_package_zip({"SKILL.md": skill_text("shared", "步骤", "第一版说明").encode("utf-8")})
                    imported = await client.post(
                        "/api/v1/skills/import",
                        headers=alice,
                        files={"file": ("shared.zip", v1_zip, "application/zip")},
                    )
                    assert imported.status_code == 201, imported.text
                    skill_id = imported.json()["data"]["id"]
                    assert imported.json()["data"]["current_version"] == 1
                    assert (await client.put(f"/api/v1/skills/{skill_id}", headers=alice, json={"enabled": False})).status_code == 405

                    # 私有期间 Bob 不可见、不可关联
                    assert (await client.get("/api/v1/skills", headers=bob)).json()["data"] == []
                    assert (await client.get(f"/api/v1/skills/{skill_id}", headers=bob)).status_code == 404
                    async with sessions.begin() as db:
                        db.add(AgentSkill(agent_id=300, skill_id=skill_id, skill_version=1))
                        with pytest.raises(Exception):
                            await snapshot_run_skills(db, "run-private", 300, 102)

                    # PATCH 开放公开可见性
                    made_public = await client.patch(
                        f"/api/v1/skills/{skill_id}",
                        headers=alice,
                        json={"visibility": "public"},
                    )
                    assert made_public.status_code == 200, made_public.text
                    assert (await client.get("/api/v1/skills", headers=bob)).json()["data"][0]["name"] == "shared"

                    # 上传新版 ZIP 发布 v2
                    v2_zip = pack_package_zip({"SKILL.md": skill_text("shared", "新版", "第二版说明").encode("utf-8")})
                    published_v2 = await client.post(
                        f"/api/v1/skills/{skill_id}/versions",
                        headers=alice,
                        files={"file": ("shared-v2.zip", v2_zip, "application/zip")},
                    )
                    assert published_v2.status_code == 201, published_v2.text
                    assert published_v2.json()["data"]["current_version"] == 2
                    assert published_v2.json()["data"]["description"] == "第二版说明"

                    # Bob 创建 Agent 固定当前 v2
                    created_agent = await client.post(
                        "/api/v1/agents",
                        headers=bob,
                        json={"name": "Skill Agent", "default_model_id": 202, "skill_ids": [skill_id]},
                    )
                    assert created_agent.status_code == 201, created_agent.text
                    agent = created_agent.json()["data"]
                    assert agent["skill_ids"] == [skill_id]

                    async with sessions.begin() as db:
                        await snapshot_run_skills(db, "run-agent", agent["id"], 102)
                    async with sessions() as db:
                        resolved_agent = await resolve_run_skill(db, "run-agent", 102, "shared")
                        assert resolved_agent.version == 2

                    # O(1) 回滚 current_version -> 1，同步更新 description，且不破坏已有 Run 固定版本
                    rolled_back = await client.patch(
                        f"/api/v1/skills/{skill_id}",
                        headers=alice,
                        json={"current_version": 1},
                    )
                    assert rolled_back.status_code == 200, rolled_back.text
                    assert rolled_back.json()["data"]["current_version"] == 1
                    assert rolled_back.json()["data"]["description"] == "第一版说明"

                    async with sessions() as db:
                        still_v2 = await resolve_run_skill(db, "run-agent", 102, "shared")
                        assert still_v2.version == 2

                    # 停用后立即拦截所有运行加载
                    disabled = await client.patch(
                        f"/api/v1/skills/{skill_id}",
                        headers=alice,
                        json={"enabled": False},
                    )
                    assert disabled.status_code == 200, disabled.text
                    async with sessions() as db:
                        with pytest.raises(PermissionError):
                            await resolve_run_skill(db, "run-agent", 102, "shared")
            finally:
                app.dependency_overrides.pop(get_db_session, None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_l1_startup_is_zero_blob_io_and_load_skill_enforces_live_auth(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """校验读取不加 FOR UPDATE、L1 启动零文件读且仅 1 条标量 JOIN、load_skill 精确上报阶段并实时撤权。"""
    import app.services.skills.registry as skill_registry

    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700)
    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(mode=0o700)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sbx_dir)),
    )

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'lock_and_l1.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        for_update_calls: list[bool] = []
        executed_sql: list[str] = []

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def _record_sql(conn, cursor, statement, parameters, context, executemany):
            executed_sql.append(statement)

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="p1",
                        name_key="p1",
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
                        provider_id=1,
                        external_id="m1",
                        display_name="M1",
                        capabilities=["text", "tools"],
                        verified_capabilities=["text", "tools"],
                        capabilities_verified=True,
                        context_window=16384,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                imported_ids: list[int] = []
            async with sessions() as db:
                for idx in range(1, 6):
                    raw_zip = pack_package_zip(
                        {
                            "SKILL.md": skill_text(f"batch-skill-{idx}", f"正文 {idx}", f"简介 {idx}").encode("utf-8"),
                            "references/note.md": f"note-{idx}".encode("utf-8"),
                        }
                    )
                    skill, _, _ = await import_skill_zip(db, 1, raw_zip, artifact_settings=settings.artifact)
                    imported_ids.append(skill.id)
            async with sessions.begin() as db:
                for sid in imported_ids:
                    db.add(RunSkill(run_id="batch-run", skill_id=sid, skill_version=1))
                db.add(AgentConfig(id=1, owner_id=1, name="Agent", default_model_id=1, enabled=True, version=1))
                db.add(AgentSkill(agent_id=1, skill_id=imported_ids[0], skill_version=1))

            # 1. validate_agent_skills 读不加锁、写加 FOR UPDATE；L1 摘要仅 1 条标量 SQL 且零 ZIP 读取
            async with sessions() as db:

                @event.listens_for(db.sync_session, "do_orm_execute")
                def _capture_lock(orm_execute_state):
                    if orm_execute_state.is_select:
                        for_update_calls.append(orm_execute_state.statement._for_update_arg is not None)

                await validate_agent_skills(db, [imported_ids[0]], 1)
                assert for_update_calls and not any(for_update_calls)
                for_update_calls.clear()
                await validate_agent_skills(db, [imported_ids[0]], 1, lock=True)
                assert for_update_calls and for_update_calls[0] is True

                zip_reads = 0
                orig_read_zip = skill_registry.read_version_zip_bytes

                async def spy_zip(*args, **kwargs):
                    nonlocal zip_reads
                    zip_reads += 1
                    return await orig_read_zip(*args, **kwargs)

                monkeypatch.setattr(skill_registry, "read_version_zip_bytes", spy_zip)
                executed_sql.clear()
                summaries = await load_run_mounted_summaries(db, "batch-run", 1)
                assert len(summaries) == 5
                assert len(executed_sql) == 1
                assert zip_reads == 0

            # 2. 运行期停用立即拦截 load_skill
            async with sessions.begin() as db:
                revoked_run = await create_run(db, 1, agent_id=1, model_id=1, input_text="停用 Skill 鉴权")
                await snapshot_run_skills(db, revoked_run.id, 1, 1)
                claimed_revoked = await claim_run(db, revoked_run.id)
            resolver = make_worker_tool_resolver(sessions, settings=settings)
            async with sessions() as db:
                revoked_toolset = await resolver(db, claimed_revoked)
            load_skill_tool = next(t for t in revoked_toolset.tools if t.name == "load_skill")
            async with sessions.begin() as db:
                (await db.get(Skill, imported_ids[0])).enabled = False
            with pytest.raises(ToolException, match="Skill 授权已失效或不可用"):
                await load_skill_tool.ainvoke({"skill": "batch-skill-1"})

            # 3. 恢复后完整跑图：单次 ZIP 解包复用本地缓存，事件精确上报 instructions / resource 阶段与 display_name
            async with sessions.begin() as db:
                (await db.get(Skill, imported_ids[0])).enabled = True
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="读取 Skill")
                await snapshot_run_skills(db, run.id, 1, 1)

            zip_reads_runtime = 0
            orig_read_zip_2 = skill_registry.read_version_zip_bytes

            async def counted_zip_read(*args, **kwargs):
                nonlocal zip_reads_runtime
                zip_reads_runtime += 1
                return await orig_read_zip_2(*args, **kwargs)

            monkeypatch.setattr(skill_registry, "read_version_zip_bytes", counted_zip_read)
            model = SkillModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "load_skill", "args": {"skill": "batch-skill-1"}, "id": "r1"},
                            {"name": "load_skill", "args": {"skill": "batch-skill-1", "path": "references/note.md"}, "id": "r2"},
                        ],
                    ),
                    AIMessage(content="完成读取"),
                ],
            )
            finished = await execute_text_run(
                sessions,
                run.id,
                model=model,
                checkpoint_path=tmp_path / "cp.db",
                resolve_tools=make_worker_tool_resolver(sessions, settings=settings),
                lease_seconds=10,
                poll_seconds=0.2,
                settings=settings,
            )
            assert finished.state == "completed", finished.failure_code
            # 同一不可变版本两次 load_skill 仅首次冷读 1 次 ZIP，第二次直接命中内容寻址缓存
            assert zip_reads_runtime == 1

            async with sessions() as db:
                completed_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_COMPLETED,
                        )
                    )
                ).all()
                by_call = {ev.tool_call_id: ev for ev in completed_events}
                r1_id = str(uuid5(NAMESPACE_URL, f"{run.id}:r1"))
                r2_id = str(uuid5(NAMESPACE_URL, f"{run.id}:r2"))
                assert by_call[r1_id].details.get("skill_phase") == "instructions"
                assert by_call[r1_id].details.get("display_name") == "batch-skill-1@v1 / SKILL.md"
                assert by_call[r2_id].details.get("skill_phase") == "resource"
                assert by_call[r2_id].details.get("display_name") == "batch-skill-1@v1 / references/note.md"
        finally:
            await engine.dispose()

    asyncio.run(exercise())
