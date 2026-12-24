# -*- coding: utf-8 -*-
"""Wave 2 统一多 Agent 编排内核、项目共享黑板、免 409 FIFO 排队、@单一专职直答与限深 1 跳受控转交测试。"""

import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai import ModelRetry
import pytest

from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability
from app.models.artifact import Artifact
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.agents.service import format_specialist_roster_line
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run, attempt_from_run
from app.services.sessions.delegation import DelegationToolSource
from app.services.sessions.delegation import (
    HandoffToolSource,
    WorkspaceTaskToolSource,
    get_space_workspace_adapter,
    register_space_workspace_adapter,
)
from app.services.runtime.contracts import iter_run_context_providers
from app.services.tools.bindings import ToolContext, ToolSourceContext
from tests.support.models import invoke_tool
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec, seed_model

_USERS = (
    TestUserSpec(id=1, username="orch-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="orch-owner", role=UserRole.USER),
)


def _seed_models(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b-vision",
        display_name="Vision Chat",
        creator_id=1,
        verified_capabilities=(ModelCapability.TEXT.value, ModelCapability.TOOLS.value, ModelCapability.VISION.value),
    )
    seed_model(
        db,
        model_id=2,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b-text-only",
        display_name="Text Only Chat",
        creator_id=1,
        verified_capabilities=(ModelCapability.TEXT.value, ModelCapability.TOOLS.value),
        add_provider=False,
    )


def test_format_specialist_roster_line_single_source() -> None:
    line = format_specialist_roster_line(
        "法务审查专家",
        target_ref="agent:42",
        description="负责商业合同合规与风险条款审查",
        delegation_card={
            "when_to_use": "合同审阅、隐私条款核查",
            "non_goals": "财务报税、代码部署",
            "input_hint": "请提供合同正文或附件",
            "output_contract": "输出风险等级与修改建议表",
        },
        skills=["legal-review"],
        mcp_tools=["doc_search"],
        tools=["read_file"],
    )
    assert line.startswith("- agent:42 | 名称=法务审查专家")
    assert "职责=负责商业合同合规与风险条款审查" in line
    assert "适用场景=合同审阅、隐私条款核查" in line
    assert "非职责=财务报税、代码部署" in line
    assert "输入提示=请提供合同正文或附件" in line
    assert "交付规范=输出风险等级与修改建议表" in line
    assert "Skills=legal-review" in line
    assert "Tools=read_file" in line
    assert "MCP=doc_search" in line


@pytest.mark.anyio
async def test_personal_session_auto_fifo_queue_no_409(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("orch-owner")

        created = await client.post("/api/v2/sessions", headers=headers, json={"title": "免409自动排队"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        r1 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "第一条消息"},
        )
        assert r1.status_code == 201
        run1_id = r1.json()["id"]

        async with env.sessions.begin() as db:
            claimed1 = await claim_run(db, run1_id)
            assert claimed1.state == RunState.RUNNING

        # 第一轮仍在 RUNNING 时，第二条消息不再抛 409 BUSY，而是自动 FIFO 排队
        r2 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "第二条排队消息"},
        )
        assert r2.status_code == 201
        assert r2.json()["state"] == RunState.QUEUED.value
        run2_id = r2.json()["id"]

        async with env.sessions() as db:
            run2 = await db.get(AgentRun, run2_id)
            assert run2 is not None
            assert run2.active_thread_id is None

        # 第一轮完成后，第二轮可被认领执行
        async with env.sessions.begin() as db:
            assert claimed1.lease_token is not None
            await complete_run(db, run1_id, attempt_from_run(claimed1), final_text="第一轮答复")
            claimed2 = await claim_run(db, run2_id)
            assert claimed2.state == RunState.RUNNING


@pytest.mark.anyio
async def test_personal_direct_single_mention_and_vision_guard(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("orch-owner")

        sp1_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "文本法务专员",
                "description": "专注纯文本合同审查",
                "system_prompt": "你是法务专员。",
                "default_model_id": 2,
                "delegation_card": {
                    "when_to_use": "合同条款审查",
                    "non_goals": "图像识别与财务做账",
                    "workspace_mode": "readonly",
                },
            },
        )
        assert sp1_resp.status_code == 201
        sp1_id = sp1_resp.json()["id"]

        sp2_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "财务分析专员",
                "description": "专注财务报表分析",
                "system_prompt": "你是财务专员。",
                "default_model_id": 1,
            },
        )
        assert sp2_resp.status_code == 201
        sp2_id = sp2_resp.json()["id"]

        created = await client.post("/api/v2/sessions", headers=headers, json={"title": "单专职直答验证", "model_id": 1})
        assert created.status_code == 201
        session_id = created.json()["id"]
        leader_id = created.json()["agent_id"]

        # 1. @单一专职直答：Run 直接绑定专职、专职模型与 readonly 工作区，run.mentioned_agent_ids=[]，且会话仍绑定 Leader
        idem_key = str(uuid4())
        direct_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": idem_key},
            json={"input_text": "请审查这份保密协议", "mentioned_agent_ids": [sp1_id]},
        )
        assert direct_resp.status_code == 201
        direct_run_id = direct_resp.json()["id"]

        # 幂等重试应命中同一 Run，不触发 REQUEST_CONFLICT
        retry_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": idem_key},
            json={"input_text": "请审查这份保密协议", "mentioned_agent_ids": [sp1_id]},
        )
        assert retry_resp.status_code == 201
        assert retry_resp.json()["id"] == direct_run_id

        async with env.sessions() as db:
            direct_run = await db.get(AgentRun, direct_run_id)
            sess = await db.get(AgentSession, session_id)
            assert direct_run is not None and sess is not None
            assert direct_run.agent_id == sp1_id
            assert direct_run.model_id == 2
            assert direct_run.workspace_mode == AgentWorkspaceMode.READONLY.value
            assert list(direct_run.mentioned_agent_ids or ()) == []
            assert sess.agent_id == leader_id

        # 2. 携带图片上下文 @无 VISION 模型专职：直接抛 409（不静默丢图）
        img_id = str(uuid4())
        async with env.sessions.begin() as db:
            db.add(
                Artifact(
                    id=img_id,
                    owner_id=2,
                    source=ArtifactOrigin.UPLOAD.value,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    state=ArtifactState.READY.value,
                    filename="invoice.png",
                    media_type="image/png",
                    byte_size=128,
                    sha256="a" * 64,
                    storage_key=f"uploads/{img_id}.png",
                    is_deleted=0,
                    status=1,
                )
            )

        vision_err = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={
                "input_text": "看图审合同",
                "mentioned_agent_ids": [sp1_id],
                "artifact_ids": [img_id],
                "context_artifact_ids": [img_id],
            },
        )
        assert vision_err.status_code == 409
        assert "不支持识图" in vision_err.json()["detail"]

        # 3. 下一轮不带 @：自然回到 Leader Agent；带 >=2 个 @：仍由 Leader Agent 并行委派
        async with env.sessions.begin() as db:
            r = await claim_run(db, direct_run_id)
            assert r.lease_token is not None
            await complete_run(db, direct_run_id, attempt_from_run(r), final_text="法务审查已完成。")

        plain_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "继续普通对话"},
        )
        assert plain_resp.status_code == 201
        async with env.sessions() as db:
            plain_run = await db.get(AgentRun, plain_resp.json()["id"])
            assert plain_run is not None
            assert plain_run.agent_id == leader_id

        multi_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请法务和财务一起评审", "mentioned_agent_ids": [sp1_id, sp2_id]},
        )
        assert multi_resp.status_code == 201
        async with env.sessions() as db:
            multi_run = await db.get(AgentRun, multi_resp.json()["id"])
            assert multi_run is not None
            assert multi_run.agent_id == leader_id
            assert list(multi_run.mentioned_agent_ids or ()) == [sp1_id, sp2_id]

        # 4. 消息列表应返回每条消息实际执行的 agent_id 与 agent_name
        msgs_resp = await client.get(f"/api/v2/sessions/{session_id}/messages", headers=headers)
        assert msgs_resp.status_code == 200
        assistant_msgs = [m for m in msgs_resp.json()["items"] if m["role"] == "assistant"]
        assert any(m["agent_id"] == sp1_id and m["agent_name"] == "文本法务专员" for m in assistant_msgs)

        # 5. 仅在 input_text 中包含 @专职名（mentioned_agent_ids=[]）：同样跳过 Leader 直达专职且幂等重试不冲突
        async with env.sessions.begin() as db:
            for rid in (plain_resp.json()["id"], multi_resp.json()["id"]):
                r = await claim_run(db, rid)
                assert r.lease_token is not None
                await complete_run(db, rid, attempt_from_run(r), final_text="ok")

        text_idem = str(uuid4())
        text_direct_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": text_idem},
            json={"input_text": "@文本法务专员 请再审查补充协议", "mentioned_agent_ids": []},
        )
        assert text_direct_resp.status_code == 201
        text_direct_id = text_direct_resp.json()["id"]
        text_retry_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": text_idem},
            json={"input_text": "@文本法务专员 请再审查补充协议", "mentioned_agent_ids": []},
        )
        assert text_retry_resp.status_code == 201
        assert text_retry_resp.json()["id"] == text_direct_id
        async with env.sessions() as db:
            text_direct_run = await db.get(AgentRun, text_direct_id)
            assert text_direct_run is not None
            assert text_direct_run.agent_id == sp1_id
            assert list(text_direct_run.mentioned_agent_ids or ()) == []

        text_multi_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "@文本法务专员 @财务分析专员 联合复核", "mentioned_agent_ids": []},
        )
        assert text_multi_resp.status_code == 201
        async with env.sessions() as db:
            text_multi_run = await db.get(AgentRun, text_multi_resp.json()["id"])
            assert text_multi_run is not None
            assert text_multi_run.agent_id == leader_id
            assert list(text_multi_run.mentioned_agent_ids or ()) == [sp1_id, sp2_id]

        email_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请抄送 user@文本法务专员.com", "mentioned_agent_ids": []},
        )
        assert email_resp.status_code == 201
        async with env.sessions() as db:
            email_run = await db.get(AgentRun, email_resp.json()["id"])
            assert email_run is not None
            assert email_run.agent_id == leader_id
            assert list(email_run.mentioned_agent_ids or ()) == []


@pytest.mark.anyio
async def test_workspace_tasks_project_mode_and_blackboard(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("orch-owner")

        proj_resp = await client.post(
            "/api/v2/projects",
            headers=headers,
            json={"name": "统一编排项目", "description": "验证项目任务工具与共享黑板"},
        )
        assert proj_resp.status_code == 201
        project_id = proj_resp.json()["id"]

        sess_resp = await client.post(
            "/api/v2/sessions",
            headers=headers,
            json={"title": "主控协调会话", "project_id": project_id, "model_id": 1},
        )
        assert sess_resp.status_code == 201
        session_id = sess_resp.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "规划项目并行任务"},
        )
        assert run_resp.status_code == 201
        main_run_id = run_resp.json()["id"]

        async with env.sessions.begin() as db:
            main_run = await claim_run(db, main_run_id)
            assert main_run.lease_token is not None
            lease = main_run.lease_token
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            specs = await WorkspaceTaskToolSource().specs(
                db,
                main_run,
                context=ToolSourceContext(sessions=env.sessions, model=model),
            )
            spec_by_name = {s.name: s for s in specs}
            assert set(spec_by_name) == {
                "list_workspace_tasks",
                "dispatch_workspace_task",
                "update_queued_workspace_task",
                "cancel_workspace_task",
            }

        tool_ctx = ToolContext(sessions=env.sessions, run_id=main_run_id, owner_id=2, lease_token=lease)

        # 1. 派发同项目并行后台任务（自动新建会话）
        dispatch_factory = spec_by_name["dispatch_workspace_task"].factory
        assert dispatch_factory is not None
        dispatch_tool = dispatch_factory(tool_ctx)
        dispatched = json.loads(
            await invoke_tool(
                dispatch_tool,
                tool_ctx,
                {"prompt": "调研竞品定价矩阵", "topic_title": "竞品定价调研"},
            )
        )
        bg_run_id = dispatched["run_id"]
        bg_session_id = dispatched["session_id"]
        assert bg_session_id != session_id
        assert dispatched["state"] == RunState.QUEUED.value

        # 2. 更新排队任务指令
        update_factory = spec_by_name["update_queued_workspace_task"].factory
        assert update_factory is not None
        update_tool = update_factory(tool_ctx)
        updated = json.loads(
            await invoke_tool(
                update_tool,
                tool_ctx,
                {"run_id": bg_run_id, "input_text": "调研竞品定价矩阵并附 Q4 折扣对比"},
            )
        )
        assert updated["updated"] is True

        # 3. 写入 task_list 后验证项目共享黑板上下文注入
        async with env.sessions.begin() as db:
            bg_run = await db.get(AgentRun, bg_run_id)
            assert bg_run is not None
            bg_run.task_list = {
                "items": [
                    {"id": "1", "title": "收集公开定价", "status": "completed"},
                    {"id": "2", "title": "整理对比表", "status": "in_progress"},
                ]
            }
        async with env.sessions() as db:
            main_run_db = await db.get(AgentRun, main_run_id)
            assert main_run_db is not None
            model = await db.get(ModelCatalog, 1)
            blackboard_docs = []
            for provider in iter_run_context_providers():
                contribs = await provider(db, main_run_db, catalog_model=model, resume=False)
                for c in contribs:
                    for doc in c.documents:
                        if doc.source == "project_blackboard":
                            blackboard_docs.append(doc)
            assert len(blackboard_docs) == 2
            assert all(doc.layer == "L4" and doc.fragment_id and doc.visibility_scope == f"project:{project_id}" for doc in blackboard_docs)
            combined_bb = "\n\n".join(doc.content for doc in blackboard_docs)
            assert bg_run_id in combined_bb
            assert "已完成 1/2" in combined_bb
            assert "竞品定价调研" in combined_bb

        bb_http = await client.get(f"/api/v2/sessions/{session_id}/blackboard", headers=headers)
        assert bb_http.status_code == 200
        bb_json = bb_http.json()
        assert bb_json["topic_digest"] is None
        for doc in blackboard_docs:
            assert doc.content in bb_json["rendered_prompt"]

        # 4. 列出工作区任务 & 取消排队任务
        list_factory = spec_by_name["list_workspace_tasks"].factory
        assert list_factory is not None
        list_tool = list_factory(tool_ctx)
        listed = json.loads(await invoke_tool(list_tool, tool_ctx, {"active_only": True, "limit": 10}))
        assert listed["workspace_kind"] == "project"
        assert {t["run_id"] for t in listed["tasks"]} >= {main_run_id, bg_run_id}

        cancel_factory = spec_by_name["cancel_workspace_task"].factory
        assert cancel_factory is not None
        cancel_tool = cancel_factory(tool_ctx)
        cancelled = json.loads(await invoke_tool(cancel_tool, tool_ctx, {"run_id": bg_run_id}))
        assert cancelled["cancelled"] is True
        assert cancelled["state"] == RunState.CANCELLED.value


@pytest.mark.anyio
async def test_handoff_to_agent_one_hop_limit_and_message_lineage(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("orch-owner")

        sp1_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "法务专员",
                "description": "合同审查",
                "system_prompt": "你是法务专员。",
                "default_model_id": 1,
                "delegation_card": {
                    "when_to_use": "合同法律审查",
                    "non_goals": "财务报表审计与税务计算",
                },
            },
        )
        sp2_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "财务专员",
                "description": "财务审计与税务计算",
                "system_prompt": "你是财务专员。",
                "default_model_id": 2,
            },
        )
        assert sp1_resp.status_code == 201 and sp2_resp.status_code == 201
        sp1_id = sp1_resp.json()["id"]
        sp2_id = sp2_resp.json()["id"]

        sess_resp = await client.post("/api/v2/sessions", headers=headers, json={"title": "受控转交测试", "model_id": 1})
        assert sess_resp.status_code == 201
        session_id = sess_resp.json()["id"]

        run1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "帮我核算今年增值税进项税额", "mentioned_agent_ids": [sp1_id]},
        )
        assert run1_resp.status_code == 201
        run1_id = run1_resp.json()["id"]

        async with env.sessions.begin() as db:
            run1 = await claim_run(db, run1_id)
            assert run1.lease_token is not None
            lease1 = run1.lease_token
            attempt1 = attempt_from_run(run1)
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            specs = await HandoffToolSource().specs(
                db,
                run1,
                context=ToolSourceContext(sessions=env.sessions, model=model),
            )
            assert len(specs) == 1
            handoff_spec = specs[0]
            assert handoff_spec.name == "handoff_to_agent"
            assert "财务报表审计与税务计算" in (handoff_spec.prompt_fragment or "")
            assert f"target=agent:{sp2_id}" in (handoff_spec.prompt_fragment or "")
            assert "target=coordinator" in (handoff_spec.prompt_fragment or "")

        tool_ctx = ToolContext(sessions=env.sessions, run_id=run1_id, owner_id=2, lease_token=lease1)
        assert handoff_spec.factory is not None
        handoff_tool = handoff_spec.factory(tool_ctx)
        result = json.loads(
            await invoke_tool(
                handoff_tool,
                tool_ctx,
                {
                    "target": f"agent:{sp2_id}",
                    "reason": "该问题属于税务核算，命中法务非职责，转交财务专员处理",
                    "context_summary": "用户需要核算今年增值税进项税额",
                },
            )
        )
        assert result["handed_off"] is True
        handoff_run_id = result["run_id"]
        assert result["target_agent_id"] == sp2_id
        assert result["state"] == RunState.QUEUED.value

        # 完成第一轮后，接棒运行不可再次挂载 handoff_to_agent（严格限深 1 跳）
        async with env.sessions.begin() as db:
            await complete_run(db, run1_id, attempt1, final_text="已转交财务专员为您处理。")
            handoff_run = await claim_run(db, handoff_run_id)
            assert handoff_run.trigger_source == RunTriggerSource.HANDOFF.value
            assert handoff_run.handoff_from_run_id == run1_id
            assert "税务核算" in (handoff_run.handoff_reason or "")
            model2 = await db.get(ModelCatalog, 2)
            assert model2 is not None
            second_hop_specs = await HandoffToolSource().specs(
                db,
                handoff_run,
                context=ToolSourceContext(sessions=env.sessions, model=model2),
            )
            assert second_hop_specs == ()
            assert handoff_run.lease_token is not None
            await complete_run(db, handoff_run_id, attempt_from_run(handoff_run), final_text="已为您核算增值税进项税额。")

        # 会话消息列表准确填充 handoff 血缘字段
        msgs_resp = await client.get(f"/api/v2/sessions/{session_id}/messages", headers=headers)
        assert msgs_resp.status_code == 200
        handoff_msgs = [m for m in msgs_resp.json()["items"] if m["run_id"] == handoff_run_id and m["role"] == "assistant"]
        assert len(handoff_msgs) == 1
        assert handoff_msgs[0]["agent_id"] == sp2_id
        assert handoff_msgs[0]["agent_name"] == "财务专员"
        assert handoff_msgs[0]["handoff_from_run_id"] == run1_id
        assert handoff_msgs[0]["handoff_from_agent_name"] == "法务专员"
        assert "税务核算" in (handoff_msgs[0]["handoff_reason"] or "")


@pytest.mark.anyio
async def test_space_assistant_delegation_ad_hoc_and_ambient_restrictions(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        prev_adapter = get_space_workspace_adapter()

        class _StubSpaceAdapter:
            def __init__(self) -> None:
                self.dispatched: list[dict] = []

            async def dispatch_task(self, db, **kwargs) -> dict:
                self.dispatched.append(kwargs)
                return {
                    "run_id": "stub-space-run-1",
                    "session_id": kwargs.get("session_id") or "stub-space-sess-1",
                    "thread_id": "stub-space-thread-1",
                    "topic_title": kwargs.get("topic_title") or "空间任务",
                    "agent_id": kwargs.get("agent_id"),
                    "state": RunState.QUEUED.value,
                }

            async def list_handoff_targets(self, db, *, space_id: str, exclude_agent_id: int | None, caller_actor_id: int) -> list[dict]:
                return [
                    {
                        "target": "coordinator",
                        "agent_id": None,
                        "name": "群助手",
                        "description": "协作空间内置群助手",
                        "delegation_card": None,
                        "skills": (),
                        "mcp_tools": (),
                    }
                ]

            async def plan_handoff_target(
                self,
                db,
                *,
                space_id: str,
                actor_id: int,
                target_agent_id: int | None,
                target_name: str,
                prompt: str,
            ) -> dict:
                return {"existing_session_id": None, "topic_title": "空间转交", "allow_thread_queue": False}

        stub = _StubSpaceAdapter()
        register_space_workspace_adapter(stub)
        try:
            headers = env.auth("orch-owner")
            space_resp = await env.client.post(
                "/api/v2/spaces",
                headers=headers,
                json={"title": "编排测试空间", "ambient_access_tier": "read_only"},
            )
            assert space_resp.status_code == 201
            space_id = space_resp.json()["id"]

            async with env.sessions.begin() as db:
                space_run = await create_run(
                    db,
                    owner_id=2,
                    agent_id=None,
                    space_id=space_id,
                    triggered_by_user_id=2,
                    model_id=1,
                    input_text="帮我并行拆解空间调研任务",
                    request_key=f"space-assist-{uuid4().hex[:8]}",
                    agent_builtin_capabilities=[BuiltinCapability.SUBAGENT_DELEGATION.value, BuiltinCapability.CODE_EXECUTION.value],
                    trigger_source=RunTriggerSource.AMBIENT.value,
                )
                claimed = await claim_run(db, space_run.id)
                assert claimed.lease_token is not None
                model = await db.get(ModelCatalog, 1)
                assert model is not None

                # 1. 即使空间无外部专职 Agent，内置群助手只要具备 SUBAGENT_DELEGATION 也开放 4 个子代理工具（含 ad-hoc）
                del_specs = await DelegationToolSource().specs(
                    db,
                    claimed,
                    context=ToolSourceContext(sessions=env.sessions, model=model),
                )
                assert {s.name for s in del_specs} == {
                    "delegate_to_agent",
                    "await_subagents",
                    "send_message_to_subagent",
                    "cancel_subagent",
                }

                # 2. AMBIENT + 只读档位下 WorkspaceTaskToolSource 按 V1 不隐藏工具，改单/取消写工具标记 write_blocked=True
                ws_specs = await WorkspaceTaskToolSource().specs(
                    db,
                    claimed,
                    context=ToolSourceContext(sessions=env.sessions, model=model),
                )
                ws_by_name = {s.name: s for s in ws_specs}
                assert set(ws_by_name) == {
                    "list_workspace_tasks",
                    "dispatch_workspace_task",
                    "update_queued_workspace_task",
                    "cancel_workspace_task",
                }
                assert ws_by_name["list_workspace_tasks"].decision.is_denied is False
                assert ws_by_name["dispatch_workspace_task"].decision.is_denied is True
                assert ws_by_name["update_queued_workspace_task"].decision.is_denied is True
                assert ws_by_name["cancel_workspace_task"].decision.is_denied is True

                # 3. 空间子代理禁止显式 shared 工作区
                del_ctx = ToolContext(sessions=env.sessions, run_id=claimed.id, owner_id=2, lease_token=claimed.lease_token)
                delegate_factory = next(s for s in del_specs if s.name == "delegate_to_agent").factory
                assert delegate_factory is not None
                delegate_tool = delegate_factory(del_ctx)
            with pytest.raises(ModelRetry, match="禁止使用 shared"):
                await invoke_tool(
                    delegate_tool,
                    del_ctx,
                    {
                        "tasks": [
                            {
                                "role": "调研分身",
                                "task": "测试禁止 shared",
                                "instruction": "尝试使用 shared",
                                "workspace_mode": "shared",
                            }
                        ],
                        "background": False,
                    },
                )

            # 4. 通过 SpaceWorkspaceAdapter 派发空间任务
            ws_ctx = ToolContext(sessions=env.sessions, run_id=claimed.id, owner_id=2, lease_token=claimed.lease_token)
            dispatch_ws_factory = next(s for s in ws_specs if s.name == "dispatch_workspace_task").factory
            assert dispatch_ws_factory is not None
            dispatch_ws_tool = dispatch_ws_factory(ws_ctx)
            res = json.loads(await invoke_tool(dispatch_ws_tool, ws_ctx, {"prompt": "整理群内会议纪要", "topic_title": "会议纪要"}))
            assert res["run_id"] == "stub-space-run-1"
            assert len(stub.dispatched) == 1
            assert stub.dispatched[0]["space_id"] == space_id
            assert stub.dispatched[0]["trigger_source"] == RunTriggerSource.AMBIENT.value
        finally:
            register_space_workspace_adapter(prev_adapter)


@pytest.mark.anyio
async def test_personal_handoff_rejects_disabled_delegation_mode(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("orch-owner")

        source_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "客服专员",
                "system_prompt": "你是客服专员",
                "default_model_id": 1,
                "delegation_card": {"delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value},
            },
        )
        assert source_resp.status_code == 201
        source_id = source_resp.json()["id"]

        disabled_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={
                "name": "私有专员",
                "system_prompt": "仅允许用户直聊，不允许作为协作转交目标",
                "default_model_id": 1,
                "delegation_card": {"delegation_mode": AgentDelegationMode.DISABLED.value},
            },
        )
        assert disabled_resp.status_code == 201
        disabled_id = disabled_resp.json()["id"]

        sess_resp = await client.post("/api/v2/sessions", headers=headers, json={"title": "转交权限测试"})
        assert sess_resp.status_code == 201
        session_id = sess_resp.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "需要内部专员处理", "mentioned_agent_ids": [source_id]},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None
            lease = claimed.lease_token
            model1 = await db.get(ModelCatalog, 1)
            assert model1 is not None
            specs = await HandoffToolSource().specs(
                db,
                claimed,
                context=ToolSourceContext(sessions=env.sessions, model=model1),
            )
            assert len(specs) == 1
            handoff_ctx = ToolContext(sessions=env.sessions, run_id=run_id, owner_id=2, lease_token=lease)
            assert specs[0].factory is not None
            handoff_tool = specs[0].factory(handoff_ctx)

        with pytest.raises(ModelRetry, match="不可作为转交目标"):
            await invoke_tool(
                handoff_tool,
                handoff_ctx,
                {
                    "target": f"agent:{disabled_id}",
                    "reason": "尝试转交给禁止协作的智能体",
                    "context_summary": "测试拦截",
                },
            )
