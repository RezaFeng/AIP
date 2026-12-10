# -*- coding: utf-8 -*-
"""验证 Skill 数量解锁、多词相关性检索、临时挂载与动态激活撤权。"""

import asyncio
import httpx
import json
import pytest
from langchain_core.tools import ToolException
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.password import hash_password
from app.core.settings import AppSettings, ArtifactStorageSettings, ScriptSandboxSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.skill import AgentSkill, RunSkill, Skill
from app.services.runs.lifecycle import claim_run, create_run
from app.services.skills.package import pack_package_zip
from app.services.skills.registry import import_skill_zip
from app.services.skills.tool_source import SkillToolSource as DynamicSkillToolSource
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext


def _isolated_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch | None = None) -> AppSettings:
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(parents=True, exist_ok=True)
    art_dir.chmod(0o700)
    sbx_dir = tmp_path / "sandbox"
    sbx_dir.mkdir(parents=True, exist_ok=True)
    sbx_dir.chmod(0o700)
    if monkeypatch is not None:
        cfg = get_config()
        monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(art_dir))
        monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
        monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sbx_dir))
    return AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sbx_dir)),
    )


async def _setup_base_entities(
    sessions: async_sessionmaker,
    settings: AppSettings,
    *,
    count: int = 20,
) -> tuple[list[int], int]:
    async with sessions.begin() as db:
        db.add_all(
            [
                Admin(id=1, username="dyn-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                Admin(id=2, username="dyn-other", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                ProviderConnection(
                    id=1,
                    name="dyn-provider",
                    name_key="dyn-provider",
                    kind="ollama",
                    base_url="http://localhost:11434/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                ),
                ModelCatalog(
                    id=1,
                    provider_id=1,
                    external_id="verified",
                    display_name="Verified",
                    capabilities=["text", "tools"],
                    verified_capabilities=["text", "tools"],
                    capabilities_verified=True,
                    context_window=8192,
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                ),
            ]
        )
        skill_ids: list[int] = []
    async with sessions() as db:
        for idx in range(1, count + 1):
            name = f"finance-audit-{idx}" if idx <= 3 else f"skill-pack-{idx}"
            desc = "财务对账与凭证核查指南" if idx <= 3 else f"通用能力包 {idx}"
            raw_zip = pack_package_zip(
                {
                    "SKILL.md": f"---\nname: {name}\ndescription: {desc}\n---\n\n# 详细说明 {idx}\n执行核查步骤 {idx}。\n".encode("utf-8"),
                    "references/guide.md": f"参考文档 {idx}".encode("utf-8"),
                }
            )
            skill, _, _ = await import_skill_zip(
                db,
                1,
                raw_zip,
                category="财务" if idx <= 3 else "通用",
                artifact_settings=settings.artifact,
            )
            skill_ids.append(skill.id)

        other_zip = pack_package_zip(
            {"SKILL.md": b"---\nname: secret-other-skill\ndescription: \xe4\xbb\x96\xe4\xba\xba\xe7\xa7\x81\xe6\x9c\x89\n---\nsecret\n"}
        )
        await import_skill_zip(db, 2, other_zip, artifact_settings=settings.artifact)
    async with sessions.begin() as db:
        disabled = Skill(
            id=100,
            owner_id=1,
            name="disabled-skill",
            description="已停用技能",
            visibility=Visibility.PRIVATE,
            enabled=False,
            current_version=1,
            status=1,
            is_deleted=0,
        )
        db.add(disabled)
    return skill_ids, 1


def test_remove_16_limit_search_and_temp_mount_apis(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """支持绑定 18 个 Skill，GET /skills?q=&limit= 多词检索，并在 AG-UI 临时挂载不污染 Agent 配置。"""
    from fastapi.responses import Response
    import app.services.sessions.protocol as session_protocol

    settings = _isolated_settings(tmp_path, monkeypatch)

    async def _noop_stream(*_args, **_kwargs) -> Response:
        return Response(b"", status_code=200, media_type="text/event-stream")

    monkeypatch.setattr(session_protocol, "build_run_stream", _noop_stream)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dynamic-api.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            skill_ids, model_id = await _setup_base_entities(sessions, settings, count=20)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "dyn-owner", "password": "StrongPassword123"})
                assert login.status_code == 200
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}

                created = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={"name": "Many Skills Agent", "default_model_id": model_id, "skill_ids": skill_ids[:18]},
                )
                assert created.status_code == 201, created.text
                agent_id = created.json()["data"]["id"]
                assert len(created.json()["data"]["skill_ids"]) == 18

                # 提升为管理员并在平台默认主控上绑定 18 个 Skill，用于验证会话临时挂载叠加
                from app.core.enums.common import UserRole

                async with sessions.begin() as db:
                    owner_row = await db.get(Admin, 1)
                    owner_row.role = UserRole.ADMIN
                default_id = (await client.get("/api/v1/agents/default", headers=headers)).json()["data"]["id"]
                bind_default = await client.put(
                    f"/api/v1/agents/{default_id}",
                    headers=headers,
                    json={"expected_version": 1, "default_model_id": model_id, "skill_ids": skill_ids[:18]},
                )
                assert bind_default.status_code == 200, bind_default.text

                # 多词空格分词检索
                filtered = await client.get("/api/v1/skills", params={"q": "财务 凭证", "limit": 2}, headers=headers)
                assert filtered.status_code == 200
                filtered_items = filtered.json()["data"]
                assert len(filtered_items) == 2
                assert all("finance-audit" in item["name"] for item in filtered_items)

                session_resp_1 = await client.post("/api/v1/sessions", headers=headers, json={"title": "temp mount 1"})
                assert session_resp_1.status_code == 201
                session_id_1 = session_resp_1.json()["data"]["id"]

                async with client.stream(
                    "POST",
                    "/api/v1/ag-ui",
                    headers=headers,
                    json={
                        "threadId": session_id_1,
                        "runId": f"agui-{uuid4()}",
                        "messages": [{"id": f"msg-{uuid4()}", "role": "user", "content": "使用临时 Skill"}],
                        "forwardedProps": {
                            "expected_session_version": 1,
                            "skill_ids": [skill_ids[18]],
                        },
                    },
                ) as ag_ui_resp_1:
                    assert ag_ui_resp_1.status_code == 200
                    run_id_1 = ag_ui_resp_1.headers["X-Y-Point-Run-ID"]

                session_resp_2 = await client.post("/api/v1/sessions", headers=headers, json={"title": "temp mount 2"})
                assert session_resp_2.status_code == 201
                session_id_2 = session_resp_2.json()["data"]["id"]

                async with client.stream(
                    "POST",
                    "/api/v1/ag-ui",
                    headers=headers,
                    json={
                        "threadId": session_id_2,
                        "runId": f"agui-{uuid4()}",
                        "messages": [{"id": f"msg-{uuid4()}", "role": "user", "content": "再来一轮临时挂载"}],
                        "forwardedProps": {
                            "expected_session_version": 1,
                            "skill_ids": [skill_ids[19]],
                        },
                    },
                ) as ag_ui_resp_2:
                    assert ag_ui_resp_2.status_code == 200
                    run_id_2 = ag_ui_resp_2.headers["X-Y-Point-Run-ID"]

                bad_mount = await client.post(
                    "/api/v1/ag-ui",
                    headers=headers,
                    json={
                        "threadId": session_id_2,
                        "runId": f"agui-{uuid4()}",
                        "messages": [{"id": f"msg-{uuid4()}", "role": "user", "content": "尝试挂载已停用技能"}],
                        "forwardedProps": {
                            "expected_session_version": 2,
                            "skill_ids": [100],
                        },
                    },
                )
                assert bad_mount.status_code in {400, 404, 409}

            async with sessions() as db:
                bound = (await db.scalars(select(AgentSkill).where(AgentSkill.agent_id == agent_id))).all()
                assert len(bound) == 18
                run_1_skills = {row.skill_id for row in (await db.scalars(select(RunSkill).where(RunSkill.run_id == run_id_1))).all()}
                run_2_skills = {row.skill_id for row in (await db.scalars(select(RunSkill).where(RunSkill.run_id == run_id_2))).all()}
                assert len(run_1_skills) == 19 and skill_ids[18] in run_1_skills
                assert len(run_2_skills) == 19 and skill_ids[19] in run_2_skills
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_workspace_dispatch_fallback_supports_temp_skill_ids(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """工作区主控派发支持临时挂载 skill_ids 并正确写入 RunSkill 快照。"""
    settings = _isolated_settings(tmp_path, monkeypatch)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dynamic-ws.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            skill_ids, _ = await _setup_base_entities(sessions, settings, count=3)
            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Workspace Worker", description="desc", default_model_id=1, enabled=True, status=1, is_deleted=0))
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "dyn-owner", "password": "StrongPassword123"})
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}
                sess_resp = await client.post("/api/v1/sessions", headers=headers, json={"title": "通用技能挂载"})
                assert sess_resp.status_code == 201, sess_resp.text
                session_id = sess_resp.json()["data"]["id"]

                submit_resp = await client.post(
                    "/api/v1/ag-ui",
                    headers=headers,
                    json={
                        "threadId": session_id,
                        "runId": str(uuid4()),
                        "messages": [{"id": str(uuid4()), "role": "user", "content": "按财务对账指南回答"}],
                        "forwardedProps": {"skill_ids": [skill_ids[0], skill_ids[1]]},
                    },
                )
                assert submit_resp.status_code == 200, submit_resp.text

            async with sessions() as db:
                run = await db.scalar(select(AgentRun).order_by(AgentRun.create_time.desc()))
                mounted = {row.skill_id for row in (await db.scalars(select(RunSkill).where(RunSkill.run_id == run.id))).all()}
                assert mounted == {skill_ids[0], skill_ids[1]}
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_dynamic_skill_tool_source_discovery_pinning_and_live_revocation(tmp_path: Path) -> None:
    """存在未预挂载可见 Skill 时暴露 search_skills；动态 load_skill 自动固定版本到 RunSkill，撤权即拦截。"""
    settings = _isolated_settings(tmp_path)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dynamic-tool.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            skill_ids, _ = await _setup_base_entities(sessions, settings, count=3)
            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Agent", default_model_id=1, enabled=True, status=1, is_deleted=0))
                run_partial = await create_run(db, 1, agent_id=1, model_id=1, input_text="partial")
                db.add(RunSkill(run_id=run_partial.id, skill_id=skill_ids[0], skill_version=1))
                claimed_partial = await claim_run(db, run_partial.id)

                run_full = await create_run(db, 1, agent_id=1, model_id=1, input_text="full")
                db.add_all([RunSkill(run_id=run_full.id, skill_id=sid, skill_version=1) for sid in skill_ids])
                claimed_full = await claim_run(db, run_full.id)

            async with sessions() as db:
                model = await db.get(ModelCatalog, 1)
                ctx = ToolSourceContext(sessions=sessions, model=model, settings=settings)
                partial_specs = await DynamicSkillToolSource().specs(db, claimed_partial, context=ctx)
                full_specs = await DynamicSkillToolSource().specs(db, claimed_full, context=ctx)

                assert [spec.name for spec in partial_specs] == ["search_skills", "load_skill"]
                assert partial_specs[0].prompt_fragment is None
                assert partial_specs[1].prompt_fragment and "finance-audit-1" in partial_specs[1].prompt_fragment
                assert [spec.name for spec in full_specs] == ["load_skill"]

            resolver = make_worker_tool_resolver(sessions, settings=settings)
            async with sessions() as db:
                tools = (await resolver(db, claimed_partial)).tools
            by_name = {tool.name: tool for tool in tools}
            search_tool = by_name["search_skills"]
            load_tool = by_name["load_skill"]

            search_result = json.loads(await search_tool.ainvoke({"query": "finance 核查", "limit": 10}))
            returned_ids = {item["id"] for item in search_result["skills"]}
            assert returned_ids == set(skill_ids)
            assert any(item["id"] == skill_ids[0] and item["mounted"] is True for item in search_result["skills"])
            assert any(item["id"] == skill_ids[1] and item["mounted"] is False for item in search_result["skills"])

            # 动态加载未预挂载 Skill：返回剥离 frontmatter 后的正文 + 分组资源清单（无冗余 files 字段），并持久化激活到 yp_run_skill
            loaded = json.loads(await load_tool.ainvoke({"skill": skill_ids[1]}))
            assert loaded["skill_id"] == skill_ids[1]
            assert "执行核查步骤 2" in loaded["instructions"]
            assert "name: finance-audit-2" not in loaded["instructions"]
            assert [item["path"] for item in loaded["resources"]["references"]] == ["references/guide.md"]
            assert "files" not in loaded

            async with sessions() as db:
                rows = (await db.scalars(select(RunSkill).where(RunSkill.run_id == claimed_partial.id))).all()
                by_skill = {row.skill_id: row.activated for row in rows}
                assert by_skill == {skill_ids[0]: False, skill_ids[1]: True}

            # 运行期停用立即拦截
            async with sessions.begin() as db:
                revoked = await db.get(Skill, skill_ids[1])
                revoked.enabled = False
            with pytest.raises(ToolException, match="授权已失效"):
                await load_tool.ainvoke({"skill": skill_ids[1]})
        finally:
            await engine.dispose()

    asyncio.run(exercise())
