# -*- coding: utf-8 -*-

"""大目录工作区路由确定性 Top-K 预召回、独立路由调用预算与可观测性回归测试。"""

import asyncio
import json
from uuid import uuid4

import pytest
from langchain_core.messages import AIMessage

from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.enums.workspace import WorkspaceMode
from app.models.agent_config import AgentConfig
from app.models.model_catalog import ModelCatalog
from app.models.skill import AgentSkill, Skill, SkillVersion
from app.models.tool import AgentTool, UserTool, UserToolVersion
from app.models.workspace_thread import WorkspaceDispatch, WorkspaceTurnBudget
from app.services import workspace_routing
from app.services.workspace_budget import (
    WorkspaceBudgetExceeded,
    initialize_workspace_budget,
    reserve_workspace_model,
)
from tests.test_ag_ui import environment


def test_recall_candidates_combines_lexical_bm25_tools_skills_and_exact_mentions() -> None:
    """确定性预召回综合名称、别名、描述与绑定工具/Skill 摘要，并无条件保底精确提及成员。"""
    members = [
        {
            "id": idx,
            "name": f"常规专员{idx}",
            "aliases": [],
            "description": "处理日常通用文档整理与归档",
            "tool_summaries": [],
            "skill_summaries": [],
        }
        for idx in range(1, 51)
    ]
    members[29] = {
        "id": 30,
        "name": "质量审计",
        "aliases": ["发布门禁"],
        "description": "负责服务检查",
        "tool_summaries": ["run_smoke_probe: 执行容器冒烟健康检查与日志探针"],
        "skill_summaries": [],
    }
    members[41] = {
        "id": 42,
        "name": "契约专家",
        "aliases": [],
        "description": "评审 API 接口",
        "tool_summaries": [],
        "skill_summaries": ["openapi_diff: 检测前后端接口字段变更兼容风险"],
    }
    members[46] = {
        "id": 47,
        "name": "星火专员",
        "aliases": ["SparkHelper"],
        "description": "",
        "tool_summaries": [],
        "skill_summaries": [],
    }

    recalled, trace = workspace_routing.recall_workspace_candidates(
        "请让 星火专员 协同检测 openapi 接口变更兼容性并跑容器冒烟检查",
        members,
        top_k=12,
    )
    recalled_ids = [item["id"] for item in recalled]
    assert len(recalled) == 12
    assert {30, 42, 47} <= set(recalled_ids)
    assert len(trace) == 12


def test_large_catalog_routing_invokes_llm_once_and_persists_trace(tmp_path, monkeypatch) -> None:
    """超过 Top-K 的大目录只做单次路由模型调用，不挤占成员预算并落盘召回审计。"""
    router_calls = 0

    class TrackingRouter:
        async def ainvoke(self, messages):
            nonlocal router_calls
            router_calls += 1
            payload = json.loads(messages[-1].content)
            assert len(payload["candidates"]) == workspace_routing.ROUTING_RECALL_TOP_K
            chosen = next(item["id"] for item in payload["candidates"] if "容器冒烟" in "".join(item.get("tool_summaries", [])))
            return AIMessage(content=f'{{"assignments":[{{"agent_id":{chosen},"task":"执行容器冒烟验证"}}],"question":""}}')

    monkeypatch.setattr(workspace_routing, "build_chat_model", lambda *args, **kwargs: TrackingRouter())

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            async with sessions.begin() as db:
                for idx in range(2, 31):
                    db.add(AgentConfig(id=idx, owner_id=1, name=f"助手{idx}", description="常规问答支持", default_model_id=1))
                target = AgentConfig(id=31, owner_id=1, name="部署值守", description="线上发布监控", default_model_id=1)
                db.add(target)
                tool = UserTool(
                    owner_id=1,
                    name="smoke_runner",
                    display_name="容器冒烟执行器",
                    description="执行发布后容器冒烟测试与健康检查",
                    kind="script",
                    visibility=Visibility.PRIVATE,
                    enabled=True,
                )
                skill = Skill(
                    owner_id=1,
                    name="release_checklist",
                    description="发布回归核查清单",
                    visibility=Visibility.PRIVATE,
                    enabled=True,
                )
                db.add(tool)
                db.add(skill)
                await db.flush()
                db.add(
                    UserToolVersion(
                        tool_id=tool.id,
                        version=1,
                        content_hash="h-smoke-1",
                        input_schema={"type": "object", "properties": {}},
                        effect="read",
                        requires_approval=False,
                        verified=True,
                        environment_image="sha256:" + ("a" * 64),
                        source_code="def run(**kwargs): return 'ok'",
                        script_language="python",
                    ),
                )
                db.add(
                    SkillVersion(
                        skill_id=skill.id,
                        version=1,
                        content_hash="h-skill-1",
                        files={"SKILL.md": "# checklist\n"},
                        manifest=["SKILL.md"],
                    ),
                )
                db.add(AgentTool(agent_id=31, tool_id=tool.id, tool_version=1))
                db.add(AgentSkill(agent_id=31, skill_id=skill.id, skill_version=1))

            tid = str(uuid4())
            assert (await client.post("/api/v1/workspace/threads", headers=headers, json={"id": tid})).status_code == 201
            resp = await client.post(
                f"/api/v1/workspace/threads/{tid}/dispatch",
                headers=headers,
                json=dict(
                    mode=WorkspaceMode.AUTO,
                    expected_version=1,
                    request_id=str(uuid4()),
                    message="请帮我跑一下发布后的容器冒烟测试与健康检查",
                ),
            )
            assert resp.status_code == 201, resp.text
            assert router_calls == 1

            async with sessions() as db:
                dispatch = await db.get(WorkspaceDispatch, (tid, 1))
                routing = dispatch.routing
                assert routing["policy_version"] == 4
                assert routing["recall_applied"] is True
                assert routing["candidate_count"] == 31
                assert len(routing["recalled_agent_ids"]) == workspace_routing.ROUTING_RECALL_TOP_K
                assert 31 in routing["recalled_agent_ids"]
                assert routing["agent_ids"] == [31]
                budget = await db.get(WorkspaceTurnBudget, (tid, 1))
                assert budget.routing_calls == 1
                assert budget.calls == 0

    asyncio.run(exercise())


def test_routing_call_budget_is_isolated_from_member_calls(tmp_path, monkeypatch) -> None:
    """路由调用独立消耗 max_routing_calls，超限报错但不影响成员执行额度边界。"""
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_ROUTING_CALLS", 2)
    monkeypatch.setattr(get_config(), "WORKSPACE_CHAT_MAX_MODEL_CALLS", 1)

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            tid = str(uuid4())
            assert (await client.post("/api/v1/workspace/threads", headers=headers, json={"id": tid})).status_code == 201
            identity = (tid, 1)
            async with sessions.begin() as db:
                model = await db.get(ModelCatalog, 1)
                assert await initialize_workspace_budget(db, *identity, before_claim=True)
                await reserve_workspace_model(db, identity, model, routing=True, estimated_input_tokens=100, max_output_tokens=200)
                await reserve_workspace_model(db, identity, model, routing=True, estimated_input_tokens=100, max_output_tokens=200)
            with pytest.raises(WorkspaceBudgetExceeded):
                async with sessions.begin() as db:
                    model = await db.get(ModelCatalog, 1)
                    await reserve_workspace_model(db, identity, model, routing=True, estimated_input_tokens=100, max_output_tokens=200)
            async with sessions.begin() as db:
                model = await db.get(ModelCatalog, 1)
                await reserve_workspace_model(db, identity, model, routing=False, estimated_input_tokens=100, max_output_tokens=200)
                budget = await db.get(WorkspaceTurnBudget, identity)
                assert (budget.routing_calls, budget.calls) == (2, 1)

    asyncio.run(exercise())
