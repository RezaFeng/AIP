# -*- coding: utf-8 -*-
"""单人项目工作区生命周期、默认配置继承、默认工作区隔离、共享文件保留期与删除级联测试。"""

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import UserRole
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.project import Project
from app.models.skill import AgentSkill
from app.services.artifacts.blob import commit_temp_blob
from app.services.artifacts.store import prune_artifacts
from app.services.runtime.execution import execute_text_run
from app.services.projects.hooks import register_project_plugins
from tests.support.artifacts import presigned_upload_file
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env

@pytest.fixture(autouse=True)
def _register_project_test_plugins() -> None:
    register_project_plugins()


async def _seed_ready_artifact(
    sessions,
    tmp_path: Path,
    *,
    owner_id: int,
    filename: str,
    content: bytes = b"project-reference-data",
    source: ArtifactOrigin = ArtifactOrigin.UPLOAD,
    expires_at=None,
) -> str:
    artifact_id = str(uuid4())
    storage_key = uuid4().hex
    tmp_file = tmp_path / f"{storage_key}.bin"
    tmp_file.write_bytes(content)
    await commit_temp_blob(tmp_file, storage_key)
    async with sessions.begin() as db:
        db.add(
            Artifact(
                id=artifact_id,
                owner_id=owner_id,
                filename=filename,
                media_type="text/plain",
                byte_size=len(content),
                sha256="0" * 64,
                storage_key=storage_key,
                source=source,
                state=ArtifactState.READY,
                is_deleted=0,
                status=1,
                expires_at=expires_at if expires_at is not None else shanghai_now(naive=True) + timedelta(days=7),
            )
        )
    return artifact_id


@pytest.mark.anyio
async def test_project_crud_etag_ordering_and_archived_filter(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-crud.db",
        users=(
            TestUserSpec(id=1, username="p-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="p-other", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        h2 = env.auth("p-other")

        # 创建两个项目
        r1 = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={"name": "华东负荷分析", "description": "年度预测资料", "instructions": "回答使用中文"},
        )
        assert r1.status_code == 201, r1.text
        assert r1.headers["etag"] == '"v1"'
        p1 = r1.json()
        p1_id = p1["id"]

        r2 = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={
                "name": "置顶专项",
                "description": None,
                "icon": "   ",
                "instructions": "",
                "default_agent_id": None,
                "default_model_id": None,
                "pinned": True,
            },
        )
        assert r2.status_code == 201, r2.text
        assert r2.json()["description"] is None
        assert r2.json()["icon"] is None
        p2_id = r2.json()["id"]

        # description 超长仍返回 422
        too_long = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={"name": "超长描述", "description": "x" * 513},
        )
        assert too_long.status_code == 422

        # 显式传 null 清除 description
        cleared = await env.client.post(
            f"/api/v2/projects/{p2_id}/update",
            headers={**h1, "If-Match": r2.headers["etag"]},
            json={"description": None, "icon": None},
        )
        assert cleared.status_code == 200, cleared.text
        assert cleared.json()["description"] is None
        assert cleared.json()["icon"] is None

        # 跨用户隔离
        assert (await env.client.get(f"/api/v2/projects/{p1_id}", headers=h2)).status_code == 404

        # If-Match 乐观锁冲突（412）与正常更新
        conflict = await env.client.post(
            f"/api/v2/projects/{p1_id}/update",
            headers={**h1, "If-Match": '"v99"'},
            json={"name": "冲突更新"},
        )
        assert conflict.status_code == 412

        updated = await env.client.post(
            f"/api/v2/projects/{p1_id}/update",
            headers={**h1, "If-Match": '"v1"'},
            json={"name": "华东负荷分析 2026", "instructions": "优先引用共享文件"},
        )
        assert updated.status_code == 200, updated.text
        assert updated.headers["etag"] == '"v2"'
        assert updated.json()["name"] == "华东负荷分析 2026"
        assert updated.json()["version"] == 2

        # 排序：置顶项目始终排在最前
        listed = await env.client.get("/api/v2/projects", headers=h1)
        assert listed.status_code == 200
        ids = [item["id"] for item in listed.json()["items"]]
        assert ids[0] == p2_id
        assert p1_id in ids

        # 归档筛选与关键词检索
        arch = await env.client.post(
            f"/api/v2/projects/{p1_id}/update",
            headers={**h1, "If-Match": '"v2"'},
            json={"archived": True},
        )
        assert arch.status_code == 200
        assert arch.json()["archived"] is True

        active_only = await env.client.get("/api/v2/projects?archived=false", headers=h1)
        assert [item["id"] for item in active_only.json()["items"]] == [p2_id]

        archived_only = await env.client.get("/api/v2/projects?archived=true", headers=h1)
        assert [item["id"] for item in archived_only.json()["items"]] == [p1_id]

        searched = await env.client.get("/api/v2/projects?q=负荷", headers=h1)
        assert [item["id"] for item in searched.json()["items"]] == [p1_id]


@pytest.mark.anyio
async def test_project_default_agent_model_inheritance_and_agent_delete_cleanup(tmp_path: Path) -> None:
    def _seed_extra_model(db) -> None:
        seed_model(
            db,
            model_id=2,
            provider_id=1,
            external_id="qwen3-plus",
            display_name="Qwen3 Plus",
            creator_id=1,
            add_provider=False,
        )
        seed_model(
            db,
            model_id=3,
            provider_id=1,
            external_id="text-only-model",
            display_name="Text Only",
            verified_capabilities=("text",),
            creator_id=1,
            add_provider=False,
        )

    async with v2_test_env(
        tmp_path,
        db_name="projects-defaults.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
        seed=_seed_extra_model,
    ) as env:
        h1 = env.auth("p-owner")

        # 创建专职 Agent
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=h1,
            json={
                "name": "数据专员",
                "system_prompt": "专注数据分析",
                "default_model_id": 1,
            },
        )
        assert agent_resp.status_code == 201, agent_resp.text
        custom_agent_id = agent_resp.json()["id"]
        agent_etag = agent_resp.headers["etag"]

        # 创建带默认 Agent 与默认 Model 的项目
        proj_resp = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={
                "name": "财报专项",
                "default_agent_id": custom_agent_id,
                "default_model_id": 2,
            },
        )
        assert proj_resp.status_code == 201, proj_resp.text
        proj = proj_resp.json()
        assert proj["default_agent_id"] == custom_agent_id
        assert proj["default_agent_name"] == "数据专员"
        assert proj["default_model_id"] == 2
        assert proj["default_model_name"] == "Qwen3 Plus"

        # 在项目内新建会话，未显式传 agent_id/model_id 时自动继承项目默认配置
        sess_resp = await env.client.post(
            "/api/v2/sessions",
            headers=h1,
            json={"project_id": proj["id"], "title": "Q1 财报拆解"},
        )
        assert sess_resp.status_code == 201, sess_resp.text
        sess = sess_resp.json()
        assert sess["project_id"] == proj["id"]
        assert sess["project_name"] == "财报专项"
        assert sess["agent_id"] == custom_agent_id
        assert sess["model_id"] == 2

        # 绑定 Skill 后，专职 Agent 与无工具能力模型组合在创建与更新项目时均立即返回 409
        async with env.sessions.begin() as db:
            db.add(AgentSkill(agent_id=custom_agent_id, skill_id=999, skill_version=1, is_deleted=0, status=1))
        bad_create = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={
                "name": "不兼容组合项目",
                "default_agent_id": custom_agent_id,
                "default_model_id": 3,
            },
        )
        assert bad_create.status_code == 409, bad_create.text
        bad_update = await env.client.post(
            f"/api/v2/projects/{proj['id']}/update",
            headers={**h1, "If-Match": proj_resp.headers["etag"]},
            json={"default_model_id": 3},
        )
        assert bad_update.status_code == 409, bad_update.text

        # 软删除专职 Agent 后，AgentDeletedListener 自动清空项目的 default_agent_id
        del_agent = await env.client.post(
            f"/api/v2/agents/{custom_agent_id}/delete",
            headers={**h1, "If-Match": agent_etag},
        )
        assert del_agent.status_code == 204, del_agent.text

        refreshed = await env.client.get(f"/api/v2/projects/{proj['id']}", headers=h1)
        assert refreshed.status_code == 200
        assert refreshed.json()["default_agent_id"] is None
        assert refreshed.json()["default_agent_name"] is None


@pytest.mark.anyio
async def test_default_workspace_isolation_session_move_and_step_fork(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-sessions-move.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")

        proj_resp = await env.client.post("/api/v2/projects", headers=h1, json={"name": "研发专项"})
        assert proj_resp.status_code == 201
        pid = proj_resp.json()["id"]

        # 默认工作区会话 vs 项目会话
        s_default = (await env.client.post("/api/v2/sessions", headers=h1, json={"title": "日常随聊"})).json()
        s_proj = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "架构评审", "project_id": pid})
        ).json()
        assert s_default["project_id"] is None
        assert s_proj["project_id"] == pid

        # 隔离筛选 + 互斥校验
        unassigned = await env.client.get("/api/v2/sessions?unassigned=true", headers=h1)
        assert [item["id"] for item in unassigned.json()["items"]] == [s_default["id"]]

        in_proj = await env.client.get(f"/api/v2/sessions?project_id={pid}", headers=h1)
        assert [item["id"] for item in in_proj.json()["items"]] == [s_proj["id"]]

        both_bad = await env.client.get(f"/api/v2/sessions?project_id={pid}&unassigned=true", headers=h1)
        assert both_bad.status_code == 422

        # 移入项目 -> 再移回默认工作区（project_id=null）
        moved_in = await env.client.post(
            f"/api/v2/sessions/{s_default['id']}/update",
            headers={**h1, "If-Match": '"v1"'},
            json={"project_id": pid},
        )
        assert moved_in.status_code == 200, moved_in.text
        assert moved_in.json()["project_id"] == pid
        assert moved_in.json()["project_name"] == "研发专项"

        moved_back = await env.client.post(
            f"/api/v2/sessions/{s_default['id']}/update",
            headers={**h1, "If-Match": moved_in.headers["etag"]},
            json={"project_id": None},
        )
        assert moved_back.status_code == 200, moved_back.text
        assert moved_back.json()["project_id"] is None
        assert moved_back.json()["project_name"] is None

        # 步骤级分叉继承源会话的 project_id
        run_resp = await env.client.post(
            f"/api/v2/sessions/{s_proj['id']}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "记录架构要点"},
        )
        assert run_resp.status_code == 201, run_resp.text
        run_id = run_resp.json()["id"]
        finished = await execute_text_run(
            env.sessions,
            run_id,
            ScriptedChatModel(responses=[ai_text("已记录架构要点。")]),
        )
        assert finished.state == "completed"

        steps = (await env.client.get(f"/api/v2/runs/{run_id}/steps", headers=h1)).json()["steps"]
        step_id = steps[-1]["id"]
        forked = await env.client.post(
            f"/api/v2/runs/{run_id}/steps/{step_id}/fork",
            headers={**h1, "Idempotency-Key": str(uuid4())},
        )
        assert forked.status_code == 201, forked.text
        assert forked.json()["project_id"] == pid
        assert forked.json()["project_name"] == "研发专项"


@pytest.mark.anyio
async def test_project_files_bind_upload_limit_and_retention(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-files.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        p1 = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "文件项目A"})).json()["id"]
        p2 = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "文件项目B"})).json()["id"]

        # 1) 绑定已有上传附件与生成的交付物产物
        uploaded = await presigned_upload_file(env.client, h1, "spec.txt", b"hello spec")
        uploaded_id = uploaded["id"]

        deliverable_id = await _seed_ready_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="report.txt",
            content=b"generated deliverable",
            source=ArtifactOrigin.GENERATED,
        )

        bound = await env.client.post(
            f"/api/v2/projects/{p1}/files",
            headers=h1,
            json={"artifact_ids": [uploaded_id, deliverable_id], "note": "核心基准"},
        )
        assert bound.status_code == 200, bound.text
        assert {item["artifact_id"] for item in bound.json()} == {uploaded_id, deliverable_id}
        p1_uploaded_file_id = next(item["id"] for item in bound.json() if item["artifact_id"] == uploaded_id)

        # 2) 旧直传接口 /files/upload 已退役，改由预签名上传后绑定 /files
        legacy_upload = await env.client.post(
            f"/api/v2/projects/{p1}/files/upload",
            headers=h1,
            files=[("files", ("direct.txt", b"direct upload content", "text/plain"))],
        )
        assert legacy_upload.status_code in {404, 405}
        direct_art = await presigned_upload_file(env.client, h1, "direct.txt", b"direct upload content")
        direct = await env.client.post(
            f"/api/v2/projects/{p1}/files",
            headers=h1,
            json={"artifact_ids": [direct_art["id"]], "note": "直传资料"},
        )
        assert direct.status_code == 200, direct.text
        direct_item = next(item for item in direct.json() if item["filename"] == "direct.txt")
        assert direct_item["sandbox_path"] == "/input/direct.txt"
        assert direct_item["note"] == "直传资料"

        # 3) 保留期锁定：expires_at 被置空并在 prune_artifacts 中存活
        expired_unbound_id = await _seed_ready_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="expired.txt",
            content=b"should be pruned",
            expires_at=shanghai_now(naive=True) - timedelta(days=1),
        )
        async with env.sessions() as db:
            pinned_art = await db.get(Artifact, uploaded_id)
            assert pinned_art is not None and pinned_art.expires_at is None

        pruned_count, _ = await prune_artifacts(env.sessions)
        assert pruned_count >= 1
        async with env.sessions() as db:
            assert (await db.get(Artifact, uploaded_id)).is_deleted == 0
            assert (await db.get(Artifact, expired_unbound_id)).is_deleted == 1

        # 4) 跨项目共享引用：同时绑定到 p2 后，从 p1 解绑不释放保留期；从 p2 也解绑后恢复 TTL
        bind_p2 = await env.client.post(
            f"/api/v2/projects/{p2}/files",
            headers=h1,
            json={"artifact_ids": [uploaded_id], "note": None},
        )
        assert bind_p2.status_code == 200
        p2_uploaded_file_id = next(item["id"] for item in bind_p2.json() if item["artifact_id"] == uploaded_id)

        rem_p1 = await env.client.post(f"/api/v2/projects/{p1}/files/{p1_uploaded_file_id}/delete", headers=h1)
        assert rem_p1.status_code == 204
        async with env.sessions() as db:
            assert (await db.get(Artifact, uploaded_id)).expires_at is None

        rem_p2 = await env.client.post(f"/api/v2/projects/{p2}/files/{p2_uploaded_file_id}/delete", headers=h1)
        assert rem_p2.status_code == 204
        async with env.sessions() as db:
            assert (await db.get(Artifact, uploaded_id)).expires_at is not None

        # 5) 移除 25 个数量上限：允许超过 25 个小文件，改为按 is_latest 活跃文件总字节数校验上限（单次最多绑定 20 个）
        extra_ids = [
            await _seed_ready_artifact(env.sessions, tmp_path, owner_id=1, filename=f"ref_{i}.txt", content=b"x")
            for i in range(24)
        ]
        fill_resp_1 = await env.client.post(
            f"/api/v2/projects/{p1}/files",
            headers=h1,
            json={"artifact_ids": extra_ids[:20]},
        )
        assert fill_resp_1.status_code == 200, fill_resp_1.text
        fill_resp = await env.client.post(
            f"/api/v2/projects/{p1}/files",
            headers=h1,
            json={"artifact_ids": extra_ids[20:]},
        )
        assert fill_resp.status_code == 200, fill_resp.text
        assert len(fill_resp.json()) == 26


@pytest.mark.anyio
async def test_project_delete_detach_and_cascade_sessions(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-delete.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")

        # 场景 A: delete_sessions=False 将会话移回默认工作区
        p_keep = await env.client.post("/api/v2/projects", headers=h1, json={"name": "保留会话项目"})
        p_keep_id = p_keep.json()["id"]
        s_keep = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "保留会话", "project_id": p_keep_id})
        ).json()["id"]

        del_keep = await env.client.post(
            f"/api/v2/projects/{p_keep_id}/delete",
            headers={**h1, "If-Match": p_keep.headers["etag"]},
            json={"delete_sessions": False},
        )
        assert del_keep.status_code == 204
        s_keep_after = await env.client.get(f"/api/v2/sessions/{s_keep}", headers=h1)
        assert s_keep_after.status_code == 200
        assert s_keep_after.json()["project_id"] is None

        # 场景 B: delete_sessions=True 同步逻辑删除工作区下会话
        p_drop = await env.client.post("/api/v2/projects", headers=h1, json={"name": "级联删除项目"})
        p_drop_id = p_drop.json()["id"]
        s_drop = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "待删会话", "project_id": p_drop_id})
        ).json()["id"]

        del_drop = await env.client.post(
            f"/api/v2/projects/{p_drop_id}/delete",
            headers={**h1, "If-Match": p_drop.headers["etag"]},
            json={"delete_sessions": True},
        )
        assert del_drop.status_code == 204
        assert (await env.client.get(f"/api/v2/sessions/{s_drop}", headers=h1)).status_code == 404
        async with env.sessions() as db:
            proj_row = await db.scalar(select(Project).where(Project.id == p_drop_id))
            assert proj_row is not None and proj_row.is_deleted == 1
