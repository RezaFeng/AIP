# -*- coding: utf-8 -*-
"""单人项目工作区运行期注入、ProjectToolSource 自演进审批与自动化联动测试。"""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic_ai.exceptions import ModelRetry

from app.core.enums.automation import AutomationPauseReason, AutomationState
from app.core.enums.common import UserRole
from app.core.settings import AppSettings
from app.models.project import Project
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.automations.tool_source import AutomationToolSource
from app.services.harness.prompts import build_system_prompt
from app.services.projects.hooks import register_project_plugins
from app.services.runtime.attempts import claim_run
from app.services.projects.tool_source import (
    PIN_PROJECT_FILE_ENTRY,
    UPDATE_PROJECT_INSTRUCTIONS_ENTRY,
    ProjectToolSource,
    make_project_approval_preview_provider,
)
from app.services.runtime.contracts import iter_run_context_providers
from app.services.runtime.lifecycle import create_run
from app.services.tools.bindings import ToolContext, ToolSourceContext
from tests.support.artifacts import presigned_upload_file
from tests.support.models import invoke_tool
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env

@pytest.fixture(autouse=True)
def _register_project_test_plugins() -> None:
    register_project_plugins()


@pytest.mark.anyio
async def test_project_runtime_prompt_sandbox_context_and_subagent_inheritance(tmp_path: Path) -> None:
    # 1) build_system_prompt 注入 <project_instructions>
    with_instr = build_system_prompt(project_instructions="所有输出使用中文表格。")
    assert "<project_instructions>\n所有输出使用中文表格。\n</project_instructions>" in with_instr
    without_instr = build_system_prompt(project_instructions="   ")
    assert "<project_instructions>" not in without_instr

    async with v2_test_env(
        tmp_path,
        db_name="projects-runtime.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        proj = (
            await env.client.post(
                "/api/v2/projects",
                headers=h1,
                json={"name": "负荷预测项目", "instructions": "引用数据时注明来源文件名。"},
            )
        ).json()
        pid = proj["id"]

        # 上传项目共享文件与会话自有文件
        proj_art = await presigned_upload_file(env.client, h1, "project_ref.txt", b"shared project doc")
        proj_upload = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [proj_art["id"]], "note": "项目共享参考"},
        )
        assert proj_upload.status_code == 200, proj_upload.text
        proj_artifact_id = proj_upload.json()[0]["artifact_id"]

        sess_upload = await presigned_upload_file(env.client, h1, "session_note.txt", b"turn specific note")
        sess_artifact_id = sess_upload["id"]

        # 创建项目会话与默认工作区会话，分别发起 Run
        proj_sess = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "项目会话", "project_id": pid})
        ).json()
        def_sess = (await env.client.post("/api/v2/sessions", headers=h1, json={"title": "默认会话"})).json()

        proj_run_resp = await env.client.post(
            f"/api/v2/sessions/{proj_sess['id']}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "分析两份资料", "artifact_ids": [sess_artifact_id]},
        )
        assert proj_run_resp.status_code == 201, proj_run_resp.text
        proj_run_id = proj_run_resp.json()["id"]

        def_run_resp = await env.client.post(
            f"/api/v2/sessions/{def_sess['id']}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "普通提问"},
        )
        assert def_run_resp.status_code == 201, def_run_resp.text
        def_run_id = def_run_resp.json()["id"]

        async with env.sessions() as db:
            proj_run = await db.get(AgentRun, proj_run_id)
            def_run = await db.get(AgentRun, def_run_id)
            model = await db.get(ModelCatalog, 1)
            assert proj_run is not None and def_run is not None
            assert proj_run.project_id == pid
            assert proj_run.project_instructions == "引用数据时注明来源文件名。"
            assert def_run.project_id is None

            # 2) RunContextProvider 渐进式文件索引：项目运行有索引，默认工作区运行为空
            proj_ctx = [
                contrib
                for provider in iter_run_context_providers()
                for contrib in await provider(db, proj_run, catalog_model=model, resume=False)
            ]
            assert any(
                doc.source == "project_files" and "/input/project_ref.txt" in doc.content and proj_artifact_id in doc.content
                for contrib in proj_ctx
                for doc in contrib.documents
            )
            def_ctx = [
                contrib
                for provider in iter_run_context_providers()
                for contrib in await provider(db, def_run, catalog_model=model, resume=False)
            ]
            assert not any(doc.source == "project_files" for contrib in def_ctx for doc in contrib.documents)

        # 3) resolve_sandbox_input_artifacts 同时包含会话附件与项目共享文件
        resolved = await resolve_sandbox_input_artifacts(env.sessions, proj_run, max_input_bytes=10 * 1024 * 1024)
        resolved_ids = {art.id for _, art in resolved}
        assert {sess_artifact_id, proj_artifact_id} <= resolved_ids

        # 4) 子代理 create_run 自动继承父运行的 project_id 与 project_instructions
        async with env.sessions.begin() as db:
            child_run = await create_run(
                db,
                owner_id=1,
                session_id=proj_sess["id"],
                parent_run_id=proj_run_id,
                thread_id=None,
                agent_id=proj_sess["agent_id"],
                model_id=1,
                input_text="子代理子任务",
                request_key=str(uuid4()),
            )
        assert child_run.project_id == pid
        assert child_run.project_instructions == "引用数据时注明来源文件名。"


@pytest.mark.anyio
async def test_project_tool_source_scoping_approval_preview_and_persistence(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-tools.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        proj = (
            await env.client.post(
                "/api/v2/projects",
                headers=h1,
                json={"name": "自演进工作区", "instructions": "初始规范"},
            )
        ).json()
        pid = proj["id"]

        sess = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "主对话", "project_id": pid})
        ).json()
        upload = await presigned_upload_file(env.client, h1, "guide.txt", b"guide body")
        artifact_id = upload["id"]

        run_resp = await env.client.post(
            f"/api/v2/sessions/{sess['id']}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "沉淀规范并固定文件", "artifact_ids": [artifact_id]},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        source = ProjectToolSource()
        async with env.sessions() as db:
            run = await db.get(AgentRun, run_id)
            model = await db.get(ModelCatalog, 1)
            assert run is not None and model is not None
            ctx = ToolSourceContext(sessions=env.sessions, model=model, settings=AppSettings())

            # 仅交互式项目主运行挂载，且均要求审批
            specs = await source.specs(db, run, context=ctx)
            assert [spec.name for spec in specs] == [
                UPDATE_PROJECT_INSTRUCTIONS_ENTRY.model_name,
                PIN_PROJECT_FILE_ENTRY.model_name,
            ]
            assert all(spec.requires_approval for spec in specs)

            # 默认工作区 / 子代理 / 自动化 / 协作空间运行均不挂载
            default_run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), project_id=None)
            sub_run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), project_id=pid, parent_run_id=run_id)
            auto_run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), project_id=pid, automation_id=str(uuid4()))
            space_run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), project_id=pid, space_id=str(uuid4()))
            for blocked in (default_run, sub_run, auto_run, space_run):
                assert await source.specs(db, blocked, context=ctx) == ()

        # 审批预览卡片
        upd_preview = make_project_approval_preview_provider(UPDATE_PROJECT_INSTRUCTIONS_ENTRY.model_name)
        assert upd_preview({"mode": "append", "summary": "补充口径", "content": "统一用万元"}) == {
            "mode": "append",
            "summary": "补充口径",
            "content_length": 5,
        }
        pin_preview = make_project_approval_preview_provider(PIN_PROJECT_FILE_ENTRY.model_name)
        assert pin_preview({"artifact_id": artifact_id, "note": "口径文档"}) == {
            "artifact_id": artifact_id,
            "note": "口径文档",
        }

        # 实际执行 append / replace / pin_project_file 并校验落库（需先认领运行获得有效租约）
        async with env.sessions.begin() as db:
            claimed_proj_run = await claim_run(db, run_id, lease_seconds=60)
            proj_lease_token = claimed_proj_run.lease_token or ""
        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=run_id,
            owner_id=1,
            lease_token=proj_lease_token,
            settings=AppSettings(),
        )
        upd_tool = specs[0].factory(tool_ctx)
        pin_tool = specs[1].factory(tool_ctx)

        append_res = json.loads(
            await invoke_tool(
                upd_tool,
                tool_ctx,
                {"mode": "append", "content": "新增规则A", "summary": "追加规则A"},
            )
        )
        assert append_res["mode"] == "append"
        async with env.sessions() as db:
            proj_row = await db.get(Project, pid)
            assert proj_row is not None
            assert proj_row.instructions == "初始规范\n\n新增规则A"

        replace_res = json.loads(
            await invoke_tool(
                upd_tool,
                tool_ctx,
                {"mode": "replace", "content": "全量替换后的规范", "summary": "重写规范"},
            )
        )
        assert replace_res["mode"] == "replace"
        async with env.sessions() as db:
            proj_row = await db.get(Project, pid)
            assert proj_row is not None
            assert proj_row.instructions == "全量替换后的规范"

        pin_res = json.loads(
            await invoke_tool(
                pin_tool,
                tool_ctx,
                {"artifact_id": artifact_id, "note": "运行中固定"},
            )
        )
        assert pin_res["project_id"] == pid
        assert pin_res["artifact_id"] == artifact_id

        # 跨会话未关联的文件不可通过 pin_project_file 越界固定，必须抛出 ModelRetry
        unrelated_upload = await presigned_upload_file(env.client, h1, "other_session.txt", b"unrelated body")
        unrelated_artifact_id = unrelated_upload["id"]
        with pytest.raises(ModelRetry):
            await invoke_tool(
                pin_tool,
                tool_ctx,
                {"artifact_id": unrelated_artifact_id, "note": "越界尝试"},
            )

        files_resp = await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)
        assert files_resp.status_code == 200
        assert [item["artifact_id"] for item in files_resp.json()] == [artifact_id]


@pytest.mark.anyio
async def test_project_automations_scoping_tool_dispatch_and_cascades(tmp_path: Path) -> None:
    def _seed_extra_model(db) -> None:
        seed_model(
            db,
            model_id=2,
            provider_id=1,
            external_id="qwen3-auto",
            display_name="Qwen3 Auto",
            creator_id=1,
            add_provider=False,
        )

    async with v2_test_env(
        tmp_path,
        db_name="projects-automations.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
        seed=_seed_extra_model,
    ) as env:
        h1 = env.auth("p-owner")

        # 准备专职 Agent 与带默认配置的项目
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=h1,
            json={"name": "自动化专员", "system_prompt": "汇总日报", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201
        custom_agent_id = agent_resp.json()["id"]

        proj_resp = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={
                "name": "日报项目",
                "default_agent_id": custom_agent_id,
                "default_model_id": 2,
            },
        )
        assert proj_resp.status_code == 201
        pid = proj_resp.json()["id"]

        # 1) space_id 与 project_id 互斥（422）
        space_resp = await env.client.post("/api/v2/spaces", headers=h1, json={"title": "测试群"})
        assert space_resp.status_code == 201
        space_id = space_resp.json()["id"]
        add_space_agent = await env.client.post(
            f"/api/v2/spaces/{space_id}/agents",
            headers=h1,
            json={"agent_id": custom_agent_id},
        )
        assert add_space_agent.status_code == 201, add_space_agent.text

        conflict_list = await env.client.get(
            f"/api/v2/automations?space_id={space_id}&project_id={pid}",
            headers=h1,
        )
        assert conflict_list.status_code == 422

        conflict_auto = await env.client.post(
            f"/api/v2/spaces/{space_id}/automations",
            headers=h1,
            json={
                "name": "非法双归属",
                "prompt": "test",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
                "agent_id": custom_agent_id,
                "project_id": pid,
            },
        )
        assert conflict_auto.status_code == 422

        # 2) 创建项目自动化自动继承项目默认 Agent / Model
        auto_resp = await env.client.post(
            "/api/v2/automations",
            headers=h1,
            json={
                "name": "项目早报",
                "prompt": "汇总项目进展",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
                "project_id": pid,
            },
        )
        assert auto_resp.status_code == 201, auto_resp.text
        auto = auto_resp.json()
        auto_id = auto["id"]
        assert auto["project_id"] == pid
        assert auto["project_name"] == "日报项目"
        assert auto["agent_id"] == custom_agent_id
        assert auto["model_id"] == 2

        # 3) 对话中 AutomationToolSource.create_automation 默认继承 run.project_id，use_default_workspace=True 建在默认工作区
        proj_sess = (
            await env.client.post("/api/v2/sessions", headers=h1, json={"title": "对话建自动化", "project_id": pid})
        ).json()
        proj_run = (
            await env.client.post(
                f"/api/v2/sessions/{proj_sess['id']}/runs",
                headers={**h1, "Idempotency-Key": str(uuid4())},
                json={"input_text": "帮我建自动化"},
            )
        ).json()

        auto_source = AutomationToolSource()
        async with env.sessions.begin() as db:
            claimed_auto_run = await claim_run(db, proj_run["id"], lease_seconds=60)
            model_row = await db.get(ModelCatalog, 1)
            assert model_row is not None
            auto_specs = await auto_source.specs(
                db, claimed_auto_run, context=ToolSourceContext(sessions=env.sessions, model=model_row, settings=AppSettings())
            )
            auto_lease_token = claimed_auto_run.lease_token or ""
        create_auto_spec = next(spec for spec in auto_specs if spec.name == "create_automation")
        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=proj_run["id"],
            owner_id=1,
            lease_token=auto_lease_token,
            settings=AppSettings(),
        )
        create_auto_tool = create_auto_spec.factory(tool_ctx)

        inherited_res = json.loads(
            await invoke_tool(
                create_auto_tool,
                tool_ctx,
                {
                    "name": "对话继承项目自动化",
                    "prompt": "检查数据",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                },
            )
        )
        inherited_detail = (await env.client.get(f"/api/v2/automations/{inherited_res['id']}", headers=h1)).json()
        assert inherited_detail["project_id"] == pid

        default_ws_res = json.loads(
            await invoke_tool(
                create_auto_tool,
                tool_ctx,
                {
                    "name": "对话建默认工作区自动化",
                    "prompt": "全局巡检",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                    "use_default_workspace": True,
                },
            )
        )
        default_ws_detail = (await env.client.get(f"/api/v2/automations/{default_ws_res['id']}", headers=h1)).json()
        assert default_ws_detail["project_id"] is None

        # 结束之前对话建的 Run 以便后续归档/删除项目时项目空闲
        async with env.sessions.begin() as db:
            r = await db.get(AgentRun, proj_run["id"])
            assert r is not None
            r.state = "completed"
            r.active_thread_id = None

        # 4) 手动触发派发创建归属项目的隐藏会话，人类追问后在项目内取消隐藏
        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**h1, "Idempotency-Key": str(uuid4())},
        )
        assert trig.status_code == 202, trig.text
        dispatch = trig.json()
        auto_sess_id = dispatch["session_id"]
        auto_run_id = dispatch["run_id"]
        assert auto_sess_id is not None and auto_run_id is not None

        async with env.sessions.begin() as db:
            asess = await db.get(AgentSession, auto_sess_id)
            arun = await db.get(AgentRun, auto_run_id)
            assert asess is not None and arun is not None
            assert asess.project_id == pid
            assert asess.hidden_in_chat is True
            # 将自动派发 Run 置为终态以允许人工追问
            arun.state = "completed"
            arun.active_thread_id = None

        # 默认项目会话列表中看不到隐藏会话
        before_followup = (await env.client.get(f"/api/v2/sessions?project_id={pid}", headers=h1)).json()["items"]
        assert auto_sess_id not in [item["id"] for item in before_followup]

        # 人工追问后自动取消隐藏，并保持在项目内
        followup = await env.client.post(
            f"/api/v2/sessions/{auto_sess_id}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "展开第二条详情"},
        )
        assert followup.status_code == 201, followup.text
        followup_run_id = followup.json()["id"]
        after_followup = (await env.client.get(f"/api/v2/sessions?project_id={pid}", headers=h1)).json()["items"]
        assert auto_sess_id in [item["id"] for item in after_followup]

        async with env.sessions.begin() as db:
            fr = await db.get(AgentRun, followup_run_id)
            assert fr is not None
            fr.state = "completed"
            fr.active_thread_id = None

        # 5) 归档项目自动暂停活跃自动化（project_archived）
        cur_proj = await env.client.get(f"/api/v2/projects/{pid}", headers=h1)
        arch_resp = await env.client.post(
            f"/api/v2/projects/{pid}/update",
            headers={**h1, "If-Match": cur_proj.headers["etag"]},
            json={"archived": True},
        )
        assert arch_resp.status_code == 200, arch_resp.text
        paused_auto = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=h1)).json()
        assert paused_auto["state"] == AutomationState.PAUSED.value
        assert paused_auto["pause_reason"] == AutomationPauseReason.PROJECT_ARCHIVED.value

        # 6) 取消归档并恢复自动化，然后删除项目 -> 自动暂停（project_deleted）并解绑 project_id
        unarch = await env.client.post(
            f"/api/v2/projects/{pid}/update",
            headers={**h1, "If-Match": arch_resp.headers["etag"]},
            json={"archived": False},
        )
        assert unarch.status_code == 200
        auto_cur = await env.client.get(f"/api/v2/automations/{auto_id}", headers=h1)
        resumed = await env.client.post(
            f"/api/v2/automations/{auto_id}/resume",
            headers={**h1, "If-Match": auto_cur.headers["etag"]},
        )
        assert resumed.status_code == 200, resumed.text
        assert resumed.json()["state"] == AutomationState.ACTIVE.value

        del_proj = await env.client.post(
            f"/api/v2/projects/{pid}/delete",
            headers={**h1, "If-Match": unarch.headers["etag"]},
            json={"delete_sessions": False},
        )
        assert del_proj.status_code == 204
        detached_auto = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=h1)).json()
        assert detached_auto["state"] == AutomationState.PAUSED.value
        assert detached_auto["pause_reason"] == AutomationPauseReason.PROJECT_DELETED.value
        assert detached_auto["project_id"] is None
