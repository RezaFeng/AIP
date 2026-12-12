# -*- coding: utf-8 -*-
"""智能体域 v2 测试：CRUD、If-Match 乐观锁、所有权隔离、不可变修订版发布/回滚、绑定健康度与系统默认助手。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_agent_crud_revisions_rollback_and_isolation(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="agents-v2.db",
        users=(
            TestUserSpec(id=1, username="ag-admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="ag-owner", role=UserRole.USER),
            TestUserSpec(id=3, username="ag-other", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        admin_h = env.auth("ag-admin")
        owner_h = env.auth("ag-owner")
        other_h = env.auth("ag-other")
        # 创建智能体（自动发布 v1 修订版）
        created = await client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={
                "name": "合同审查专员",
                "category": "法务",
                "system_prompt": "你是严谨的合同审查助手 v1",
                "default_model_id": 1,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        agent = created.json()
        aid = agent["id"]
        assert agent["published_revision"] == 1
        assert created.headers["etag"] == '"v1"'

        # 跨用户隔离：非所有者不可读写
        assert (await client.get(f"/api/v2/agents/{aid}", headers=other_h)).status_code == 404
        assert (
            await client.post(
                f"/api/v2/agents/{aid}/update",
                headers={**other_h, "If-Match": '"v1"'},
                json={"name": "窃取"},
            )
        ).status_code == 404

        # 筛选检索
        filtered = await client.get("/api/v2/agents?q=合同&category=法务&enabled=true", headers=owner_h)
        assert filtered.status_code == 200
        assert filtered.json()["total"] == 1

        # 草稿更新不自动发布修订版；显式 POST /revisions 发布 v2
        upd = await client.post(
            f"/api/v2/agents/{aid}/update",
            headers={**owner_h, "If-Match": '"v1"'},
            json={"system_prompt": "你是严谨的合同审查助手 v2"},
        )
        assert upd.status_code == 200
        assert upd.json()["published_revision"] == 1

        pub = await client.post(
            f"/api/v2/agents/{aid}/revisions",
            headers={**owner_h, "If-Match": upd.headers["etag"]},
            json={"change_note": "升级提示词至 v2"},
        )
        assert pub.status_code == 201, pub.text
        assert pub.json()["published_revision"] == 2

        revs = await client.get(f"/api/v2/agents/{aid}/revisions", headers=owner_h)
        assert revs.status_code == 200
        assert revs.json()["total"] == 2

        rev2_detail = await client.get(f"/api/v2/agents/{aid}/revisions/2", headers=owner_h)
        assert rev2_detail.status_code == 200
        assert "v2" in rev2_detail.json()["prompt_content"]

        # 回滚当前发布修订版到 v1
        rb = await client.post(
            f"/api/v2/agents/{aid}/published-revision/set",
            headers={**owner_h, "If-Match": pub.headers["etag"]},
            json={"revision": 1, "change_note": "回滚 v1"},
        )
        assert rb.status_code == 200, rb.text
        assert rb.json()["published_revision"] == 1

        # 绑定健康检查
        health = await client.get(f"/api/v2/agents/{aid}/bindings/health", headers=owner_h)
        assert health.status_code == 200
        assert health.json()["outdated_count"] == 0

        # 平台默认助手：普通用户只读摘要，管理员可编辑
        u_def = await client.get("/api/v2/platform/default-agent", headers=owner_h)
        assert u_def.status_code == 200
        assert u_def.json()["can_edit"] is False
        assert u_def.json()["config"] is None

        a_def = await client.get("/api/v2/platform/default-agent", headers=admin_h)
        assert a_def.status_code == 200
        assert a_def.json()["can_edit"] is True
        a_def_upd = await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**admin_h, "If-Match": a_def.headers["etag"]},
            json={"welcome_message": "欢迎使用 Y-Point v2"},
        )
        assert a_def_upd.status_code == 200
        assert a_def_upd.json()["welcome_message"] == "欢迎使用 Y-Point v2"

        # 软删除智能体（需 If-Match）
        deleted = await client.post(
            f"/api/v2/agents/{aid}/delete",
            headers={**owner_h, "If-Match": rb.headers["etag"]},
        )
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/agents/{aid}", headers=owner_h)).status_code == 404


@pytest.mark.anyio
async def test_prompt_history_pydantic_evals_contains_summary_and_llm_judge() -> None:
    """验证 prompt_history 集成 pydantic-evals Dataset、Contains 断言、LLMJudge 裁判与统计汇总。"""
    from pydantic_ai.usage import RequestUsage
    from app.services.agents.prompt_history import build_evaluation_summary, compare_samples
    from tests.support.models import ScriptedChatModel, ai_text, extract_all_text

    def _answer_handler(messages, _settings, _params):
        prompt = extract_all_text(messages)
        if "v2-strict" in prompt:
            return ai_text(
                "结论：批准方案，指标 OK-200。",
                usage=RequestUsage(input_tokens=30, output_tokens=10),
                provider_details={"usage_reported": True},
            )
        return ai_text(
            "结论：需要再核查。",
            usage=RequestUsage(input_tokens=20, output_tokens=8),
            provider_details={"usage_reported": True},
        )

    def _judge_handler(messages, _settings, params):
        prompt = extract_all_text(messages)
        passed = "OK-200" in prompt
        # LLMJudge uses output tool or structured JSON depending on model_request_parameters
        if params.output_tools:
            from pydantic_ai.messages import ModelResponse, ToolCallPart

            out_tool = params.output_tools[0]
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        tool_name=out_tool.name,
                        args={"reason": "包含目标关键词" if passed else "缺少关键结论", "pass": passed, "score": 1.0 if passed else 0.0},
                        tool_call_id="judge-call-1",
                    )
                ]
            )
        return ai_text('{"reason": "ok", "pass": true}' if passed else '{"reason": "miss", "pass": false}')

    model = ScriptedChatModel(handler=_answer_handler)
    judge_model = ScriptedChatModel(handler=_judge_handler)

    versions = [(1, "v1-loose"), (2, "v2-strict")]
    samples = [
        {"question": "请核验并输出状态码", "expected_contains": "OK-200"},
        {"question": "请给出开放评审意见", "expected_contains": None},
    ]
    evaluated = await compare_samples(
        model,
        versions,
        timeout=10.0,
        samples=samples,
        judge_model=judge_model,
        judge_rubric="必须给出明确批准结论",
    )
    assert len(evaluated) == 2

    # Sample 1: Contains evaluator determines automatic_pass
    s1_by_ver = {ans["version"]: ans for ans in evaluated[0]["answers"]}
    assert s1_by_ver[1]["automatic_pass"] is False
    assert s1_by_ver[2]["automatic_pass"] is True
    assert s1_by_ver[2]["evaluations"]["expected_contains"]["value"] is True
    assert s1_by_ver[2]["total_tokens"] == 40

    # Sample 2: No expected_contains -> LLMJudge evaluator populates automatic_pass
    s2_by_ver = {ans["version"]: ans for ans in evaluated[1]["answers"]}
    assert s2_by_ver[1]["automatic_pass"] is False
    assert s2_by_ver[2]["automatic_pass"] is True

    summary = build_evaluation_summary(evaluated, versions)
    assert summary["framework"] == "pydantic-evals"
    assert summary["sample_count"] == 2
    assert summary["versions"]["1"]["passed"] == 0
    assert summary["versions"]["1"]["failed"] == 2
    assert summary["versions"]["1"]["pass_rate"] == 0.0
    assert summary["versions"]["2"]["passed"] == 2
    assert summary["versions"]["2"]["failed"] == 0
    assert summary["versions"]["2"]["pass_rate"] == 1.0
