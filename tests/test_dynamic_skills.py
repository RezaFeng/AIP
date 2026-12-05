# -*- coding: utf-8 -*-

"""验证移除 16 个 Skill 上限、目录检索、本轮临时挂载与按需动态发现加载。"""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from langchain_core.tools import ToolException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import Visibility
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.base import Base
from app.models.model_catalog import ModelCatalog
from app.models.provider_connection import ProviderConnection
from app.models.skill import AgentSkill, RunSkill, Skill, SkillVersion
from app.models.workspace_thread import WorkspaceThread
from app.services.run_manager import claim_run, create_run
from app.services.tool_registry import ToolContext, ToolSourceContext
from app.services.worker_tools import DynamicSkillToolSource, make_worker_tool_resolver


async def _setup_base_entities(sessions: async_sessionmaker, *, count: int = 20) -> tuple[list[int], int]:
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
        for idx in range(1, count + 1):
            name = f"finance-audit-{idx}" if idx <= 3 else f"skill-pack-{idx}"
            desc = "财务对账与凭证核查指南" if idx <= 3 else f"通用能力包 {idx}"
            skill = Skill(
                id=idx,
                owner_id=1,
                name=name,
                description=desc,
                visibility=Visibility.PRIVATE,
                enabled=True,
                current_version=1,
                status=1,
                is_deleted=0,
            )
            db.add(skill)
            db.add(
                SkillVersion(
                    skill_id=idx,
                    version=1,
                    content_hash=f"{idx:064x}",
                    files={
                        "SKILL.md": f"---\nname: {name}\ndescription: {desc}\n---\n\n# 详细说明 {idx}\n执行核查步骤 {idx}。\n",
                        "references/guide.md": f"参考文档 {idx}",
                    },
                    manifest=[{"path": "SKILL.md", "size": 60, "sha256": f"{idx:064x}"}],
                )
            )
            skill_ids.append(idx)
        unpublished = Skill(
            id=100,
            owner_id=1,
            name="draft-only-skill",
            description="未发布草稿",
            visibility=Visibility.PRIVATE,
            enabled=True,
            current_version=0,
            status=1,
            is_deleted=0,
        )
        other_private = Skill(
            id=101,
            owner_id=2,
            name="secret-other-skill",
            description="他人私有",
            visibility=Visibility.PRIVATE,
            enabled=True,
            current_version=1,
            status=1,
            is_deleted=0,
        )
        db.add_all([unpublished, other_private])
    return skill_ids, 1


def test_remove_16_limit_search_and_temp_mount_apis(tmp_path: Path) -> None:
    """支持绑定 18 个 Skill，GET /skills?q=&limit= 检索，并在会话/AG-UI/工作区临时挂载不污染 Agent 配置。"""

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
            skill_ids, model_id = await _setup_base_entities(sessions, count=20)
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

                filtered = await client.get("/api/v1/skills", params={"q": "财务对账", "limit": 2}, headers=headers)
                assert filtered.status_code == 200
                filtered_items = filtered.json()["data"]
                assert len(filtered_items) == 2
                assert all("finance-audit" in item["name"] for item in filtered_items)

                session_resp_1 = await client.post(f"/api/v1/agents/{agent_id}/sessions", headers=headers, json={"title": "temp mount 1"})
                assert session_resp_1.status_code == 201
                session_id_1 = session_resp_1.json()["data"]["id"]

                async with client.stream(
                    "POST",
                    f"/api/v1/agents/{agent_id}/ag-ui",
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

                session_resp_2 = await client.post(f"/api/v1/agents/{agent_id}/sessions", headers=headers, json={"title": "temp mount 2"})
                assert session_resp_2.status_code == 201
                session_id_2 = session_resp_2.json()["data"]["id"]

                async with client.stream(
                    "POST",
                    f"/api/v1/agents/{agent_id}/ag-ui",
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
                    f"/api/v1/agents/{agent_id}/ag-ui",
                    headers=headers,
                    json={
                        "threadId": session_id_2,
                        "runId": f"agui-{uuid4()}",
                        "messages": [{"id": f"msg-{uuid4()}", "role": "user", "content": "尝试挂载未发布草稿"}],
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
    """工作区主对话回退普通模型 Run 时同样支持临时挂载 skill_ids。"""

    async def exercise() -> None:
        from app.services import workspace_threads
        from app.services.workspace_routing import Decision

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dynamic-ws.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def session_override():
            async with sessions() as db:
                yield db

        async def empty_plan(*_args, **_kwargs):
            return Decision(assignments=[], question="", source_run_ids=[])

        app.dependency_overrides[get_db_session] = session_override
        monkeypatch.setattr(workspace_threads, "plan_workspace_tasks", empty_plan)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            skill_ids, _ = await _setup_base_entities(sessions, count=3)
            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Workspace Worker", description="desc", default_model_id=1, enabled=True, status=1, is_deleted=0))
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/v1/auth/login", json={"identifier": "dyn-owner", "password": "StrongPassword123"})
                headers = {"Authorization": f"Bearer {login.json()['data']['access_token']}"}
                ws_thread_id = str(uuid4())
                thread_resp = await client.post("/api/v1/workspace/threads", headers=headers, json={"id": ws_thread_id})
                assert thread_resp.status_code == 201, thread_resp.text
                thread_id = thread_resp.json()["data"]["id"]

                dispatch_resp = await client.post(
                    f"/api/v1/workspace/threads/{thread_id}/dispatch",
                    headers=headers,
                    json={
                        "mode": "auto",
                        "request_id": str(uuid4()),
                        "expected_version": 1,
                        "message": "按财务对账指南回答",
                        "skill_ids": [skill_ids[0], skill_ids[1]],
                    },
                )
                assert dispatch_resp.status_code == 201, dispatch_resp.text

            async with sessions() as db:
                run = await db.scalar(select(AgentRun).order_by(AgentRun.create_time.desc()))
                mounted = {row.skill_id for row in (await db.scalars(select(RunSkill).where(RunSkill.run_id == run.id))).all()}
                assert mounted == {skill_ids[0], skill_ids[1]}
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_dynamic_skill_tool_source_discovery_and_live_revocation(tmp_path: Path) -> None:
    """存在未预挂载已发布 Skill 时暴露 search_skills 与 load_skill，全部挂载后隐藏，撤权即拦截。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dynamic-tool.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            skill_ids, _ = await _setup_base_entities(sessions, count=3)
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
                ctx = ToolSourceContext(sessions=sessions, model=model)
                partial_specs = await DynamicSkillToolSource().specs(db, claimed_partial, context=ctx)
                full_specs = await DynamicSkillToolSource().specs(db, claimed_full, context=ctx)

                assert [spec.name for spec in partial_specs] == ["search_skills", "load_skill"]
                assert any(spec.prompt_fragment and "search_skills" in spec.prompt_fragment for spec in partial_specs)
                assert full_specs == ()

            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                tools, _ = await resolver(db, claimed_partial)
            by_name = {tool.name: tool for tool in tools}
            search_tool = by_name["search_skills"]
            load_tool = by_name["load_skill"]

            search_result = json.loads(await search_tool.ainvoke({"query": "finance", "limit": 10}))
            returned_ids = {item["id"] for item in search_result["skills"]}
            assert returned_ids == {1, 2, 3}
            assert any(item["id"] == 1 and item["mounted"] is True for item in search_result["skills"])
            assert any(item["id"] == 2 and item["mounted"] is False for item in search_result["skills"])

            loaded = json.loads(await load_tool.ainvoke({"skill_id": 2}))
            assert loaded["skill_id"] == 2
            assert "执行核查步骤 2" in loaded["instructions"]
            assert "SKILL.md" in loaded["files"]

            async with sessions.begin() as db:
                revoked = await db.get(Skill, 2)
                revoked.enabled = False
            with pytest.raises(ToolException, match="授权已失效"):
                await load_tool.ainvoke({"skill_id": 2})
        finally:
            await engine.dispose()

    asyncio.run(exercise())
