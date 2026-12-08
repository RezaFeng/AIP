# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 10:33:31
# @Author  : yangyuexiong
# @File    : test_skills.py

"""验证 Skill ZIP 边界、跨用户授权和运行版本固定。"""

import asyncio
import io
import stat
import zipfile
from pathlib import Path

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.skill import AgentSkill, RunSkill
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
import app.services.skills.packages as packages
from app.services.skills.package_runtime import load_run_skill_files, snapshot_run_skills
from app.services.harness.context import RuntimeRunConfig
from app.services.harness.graph import DeepAgentsRuntimeAdapter
from deepagents.backends.utils import create_file_data


def skill_text(name: str, body: str = "步骤") -> str:
    """构造标准 Skill 说明文件。"""
    return f"---\nname: {name}\ndescription: 测试说明\n---\n\n# {body}\n"


class SkillModel(FakeMessagesListChatModel):
    """允许 DeepAgents 绑定文件读取工具的假模型。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """让测试直接返回预先设置的工具调用。"""
        return self


def test_runtime_adapter_loads_skill_on_demand() -> None:
    """正式适配器注册元数据并允许模型按需读取关联文件。"""

    async def exercise() -> None:
        """执行一轮模型读取 Skill 文件的真实图。"""
        path = "/skills/sample/SKILL.md"
        model = SkillModel(
            responses=[
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "name": "read_file",
                            "args": {
                                "file_path": path,
                            },
                            "id": "skill-read",
                        },
                    ],
                ),
                AIMessage(content="done"),
            ],
        )
        config = RuntimeRunConfig("run", 1, "skill-runtime", None, ())
        runtime = DeepAgentsRuntimeAdapter(
            config,
            model=model,
            tools=[],
            interrupt_on={},
            checkpointer=InMemorySaver(),
            middleware=[],
            skill_files={
                path: skill_text("sample"),
            },
        )
        async for _ in runtime.events(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": "use sample",
                    },
                ],
                "files": {
                    path: create_file_data(skill_text("sample")),
                },
                "skills_metadata": None,
            },
        ):
            pass
        state = await runtime.state()
        assert [item["name"] for item in state.values["skills_metadata"]] == ["sample"]
        assert any(isinstance(item, ToolMessage) and "测试说明" in str(item.content) for item in state.values["messages"])

    asyncio.run(exercise())


def test_zip_rejects_unsafe_entries() -> None:
    """拒绝路径穿越、软链接、重复名称和超限解压量。"""
    for entry in ("../outside", "/outside", "folder/../outside", "folder\\outside", ".hidden"):
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr("SKILL.md", skill_text("safe"))
            archive.writestr(entry, "secret")
        with pytest.raises(ValueError):
            packages.unpack_package(output.getvalue())
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        archive.writestr("../outside/", "")
    with pytest.raises(ValueError):
        packages.unpack_package(output.getvalue())
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        linked = zipfile.ZipInfo("linked")
        linked.create_system = 3
        linked.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(linked, "../outside")
    with pytest.raises(ValueError):
        packages.unpack_package(output.getvalue())
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("SKILL.md", skill_text("safe"))
        archive.writestr("huge.txt", "x" * (packages.MAX_RESOURCE_BYTES + 1))
    with pytest.raises(ValueError):
        packages.unpack_package(output.getvalue())


def test_skill_api_and_run_authorization(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """私有 Skill 不可跨用户关联；公开版本固定并在撤权后拒绝运行加载。"""
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    monkeypatch.setattr(packages, "artifact_root", lambda: root)

    async def exercise() -> None:
        """使用隔离业务库与真实 HTTP 接口完成授权链。"""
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
                """将请求数据库切换到测试库。"""
                async with sessions() as db:
                    yield db

            app.dependency_overrides[get_db_session] = session_override
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                    async def auth(name: str) -> dict[str, str]:
                        """登录测试用户并返回授权头。"""
                        result = await client.post(
                            "/api/v1/auth/login",
                            json={
                                "identifier": name,
                                "password": "StrongPassword123",
                            },
                        )
                        assert result.status_code == 200
                        return {
                            "Authorization": f"Bearer {result.json()['data']['access_token']}",
                        }

                    alice, bob = await auth("skill-a"), await auth("skill-b")
                    assert (await client.post("/api/v1/skills", headers=alice, json={"files": {"SKILL.md": skill_text("shared")}})).status_code == 405
                    assert (await client.post("/api/v1/skills/import", headers=alice)).status_code in {404, 405}
                    assert (await client.post("/api/v1/skills/1/templates", headers=alice)).status_code == 404
                    assert (await client.post("/api/v1/skills/1/template", headers=alice)).status_code == 404
                    created = await client.post(
                        "/api/v1/skills/packages",
                        headers=alice,
                        json={
                            "name": "shared",
                            "description": "测试说明",
                        },
                    )
                    assert created.status_code == 201, created.text
                    skill_id = created.json()["data"]["id"]
                    saved_v1 = await client.put(
                        f"/api/v1/skills/{skill_id}/draft",
                        headers=alice,
                        json={
                            "expected_revision": 1,
                            "files": {
                                "SKILL.md": skill_text("shared"),
                            },
                        },
                    )
                    assert saved_v1.status_code == 200, saved_v1.text
                    published_v1 = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/publish",
                        headers=alice,
                        json={
                            "expected_revision": 2,
                        },
                    )
                    assert published_v1.status_code == 201, published_v1.text
                    assert (await client.put(f"/api/v1/skills/{skill_id}", headers=alice, json={"expected_version": 1, "enabled": False})).status_code == 405
                    assert (await client.get("/api/v1/skills", headers=bob)).json()["data"] == []
                    assert (await client.get(f"/api/v1/skills/{skill_id}", headers=bob)).status_code == 404
                    async with sessions.begin() as db:
                        db.add(AgentSkill(agent_id=300, skill_id=skill_id, skill_version=1))
                        with pytest.raises(Exception):
                            await snapshot_run_skills(db, "run-private", 300, 102)
                    saved_v2 = await client.put(
                        f"/api/v1/skills/{skill_id}/draft",
                        headers=alice,
                        json={
                            "expected_revision": 3,
                            "visibility": "public",
                            "files": {
                                "SKILL.md": skill_text("shared", "新版"),
                            },
                        },
                    )
                    assert saved_v2.status_code == 200, saved_v2.text
                    published_v2 = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/publish",
                        headers=alice,
                        json={
                            "expected_revision": 4,
                        },
                    )
                    assert published_v2.status_code == 201, published_v2.text
                    assert published_v2.json()["data"]["current_version"] == 2
                    assert (await client.get("/api/v1/skills", headers=bob)).json()["data"][0]["name"] == "shared"
                    imported = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/import",
                        headers=alice,
                        data={
                            "expected_revision": "5",
                        },
                        files={
                            "file": (
                                "shared.zip",
                                packages.pack_package_zip(
                                    {
                                        "SKILL.md": skill_text("shared", "导入版"),
                                    },
                                ),
                                "application/zip",
                            ),
                        },
                    )
                    assert imported.status_code == 200, imported.text
                    published_v3 = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/publish",
                        headers=alice,
                        json={
                            "expected_revision": 6,
                        },
                    )
                    assert published_v3.status_code == 201, published_v3.text
                    assert published_v3.json()["data"]["current_version"] == 3
                    assert published_v3.json()["data"]["visibility"] == "public"
                    created_agent = await client.post(
                        "/api/v1/agents",
                        headers=bob,
                        json={
                            "name": "Skill Agent",
                            "default_model_id": 202,
                            "skill_ids": [skill_id],
                        },
                    )
                    assert created_agent.status_code == 201, created_agent.text
                    agent = created_agent.json()["data"]
                    assert agent["skill_ids"] == [skill_id]
                    async with sessions.begin() as db:
                        await snapshot_run_skills(db, "run-agent", agent["id"], 102)
                    async with sessions() as db:
                        assert "# 导入版" in (await load_run_skill_files(db, "run-agent", 102))["/skills/shared/SKILL.md"]
                    repinned = await client.put(
                        f"/api/v1/agents/{agent['id']}",
                        headers=bob,
                        json={
                            "expected_version": agent["version"],
                            "skill_ids": [],
                        },
                    )
                    assert repinned.status_code == 200, repinned.text
                    assert repinned.json()["data"]["skill_ids"] == []
                    async with sessions.begin() as db:
                        db.add(RunSkill(run_id="run-public", skill_id=skill_id, skill_version=1))
                    async with sessions() as db:
                        assert "# 步骤" in (await load_run_skill_files(db, "run-public", 102))["/skills/shared/SKILL.md"]
                    disabled_draft = await client.put(
                        f"/api/v1/skills/{skill_id}/draft",
                        headers=alice,
                        json={
                            "expected_revision": 7,
                            "enabled": False,
                        },
                    )
                    assert disabled_draft.status_code == 200, disabled_draft.text
                    disabled = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/publish",
                        headers=alice,
                        json={
                            "expected_revision": 8,
                        },
                    )
                    assert disabled.status_code == 201, disabled.text
                    async with sessions() as db:
                        with pytest.raises(Exception):
                            await load_run_skill_files(db, "run-public", 102)
            finally:
                app.dependency_overrides.pop(get_db_session, None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_selected_skills_only_locks_on_explicit_write_and_read_auth_is_lightweight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """读取路径不加 FOR UPDATE，read_file 仅做轻量鉴权且不重载 SkillVersion 或触发 N+1。"""
    from sqlalchemy import event
    from app.models.agent import AgentConfig
    from app.models.skill import Skill, SkillVersion
    from app.models.skill import SkillTemplate
    import app.services.harness.engine as run_executor
    from app.services.harness.engine import execute_text_run
    from app.services.runs.lifecycle import create_run
    from app.services.skills.service import authorize_run_skill_read, selected_skills

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'lock_and_reload.db'}")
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
                for idx in range(1, 6):
                    skill = Skill(
                        id=idx,
                        owner_id=1,
                        name=f"batch-skill-{idx}",
                        description="desc",
                        visibility="private",
                        enabled=True,
                        current_version=1,
                        is_deleted=0,
                        status=1,
                    )
                    db.add(skill)
                    db.add(
                        SkillVersion(
                            skill_id=idx,
                            version=1,
                            content_hash=f"{idx:064x}",
                            files={"SKILL.md": skill_text(f"batch-skill-{idx}"), "references/note.md": f"note-{idx}"},
                            manifest=[
                                {"path": "SKILL.md", "bytes": 10, "sha256": "a" * 64, "package_file": True},
                                {"path": "references/note.md", "bytes": 6, "sha256": "b" * 64, "package_file": True},
                            ],
                            is_deleted=0,
                            status=1,
                        ),
                    )
                    db.add(RunSkill(run_id="batch-run", skill_id=idx, skill_version=1))
                db.add(
                    SkillTemplate(
                        skill_id=2,
                        skill_version=1,
                        template_key="assets/templates/a.docx",
                        artifact_id="art-1",
                        fields_schema={"type": "object", "properties": {"title": {"type": "string"}}},
                    ),
                )
                db.add(AgentConfig(id=1, owner_id=1, name="Agent", default_model_id=1, enabled=True, version=1))
                db.add(AgentSkill(agent_id=1, skill_id=1, skill_version=1))

            async with sessions() as db:

                @event.listens_for(db.sync_session, "do_orm_execute")
                def _capture_lock(orm_execute_state):
                    if orm_execute_state.is_select:
                        for_update_calls.append(orm_execute_state.statement._for_update_arg is not None)

                await selected_skills(db, [1], 1)
                assert for_update_calls == [False]
                for_update_calls.clear()
                await selected_skills(db, [1], 1, lock=True)
                assert for_update_calls == [True]

                executed_sql.clear()
                auth = await authorize_run_skill_read(db, "batch-run", 1, "/skills/batch-skill-1/SKILL.md")
                assert auth.skill_id == 1 and auth.skill_name == "batch-skill-1" and auth.skill_version == 1
                assert len(executed_sql) == 1
                assert "yp_skill_version" not in executed_sql[0].lower()
                assert "yp_skill_template" not in executed_sql[0].lower()

                executed_sql.clear()
                loaded = await load_run_skill_files(db, "batch-run", 1)
                assert len(loaded) == 10
                assert len(executed_sql) <= 6

            async with sessions.begin() as db:
                (await db.get(Skill, 1)).enabled = False
            async with sessions() as db:
                with pytest.raises(PermissionError):
                    await authorize_run_skill_read(db, "batch-run", 1, "/skills/batch-skill-1/SKILL.md")
            async with sessions.begin() as db:
                (await db.get(Skill, 1)).enabled = True
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="读取 Skill")
                await snapshot_run_skills(db, run.id, 1, 1)

            load_calls = 0
            original_loader = run_executor.load_run_skill_files

            async def counted_loader(db, run_id, owner_id):
                nonlocal load_calls
                load_calls += 1
                return await original_loader(db, run_id, owner_id)

            monkeypatch.setattr(run_executor, "load_run_skill_files", counted_loader)
            model = SkillModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "read_file", "args": {"file_path": "/skills/batch-skill-1/SKILL.md"}, "id": "r1"},
                            {"name": "read_file", "args": {"file_path": "/skills/batch-skill-1/references/note.md"}, "id": "r2"},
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
                lease_seconds=10,
                poll_seconds=0.2,
            )
            assert finished.state == "completed", finished.failure_code
            assert load_calls == 1
        finally:
            await engine.dispose()

    asyncio.run(exercise())
