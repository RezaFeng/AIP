# -*- coding: utf-8 -*-
"""验证 Agent 提示历史、版本追踪与评测边界。"""

import asyncio
import os
import pytest
from hashlib import sha256
from langchain_core.messages import AIMessage
from urllib.parse import urlsplit
from app.services.agents import prompt_history as prompt_history_service
from app.core.enums.common import UserRole
from app.models.auth import Admin
from app.models.provider import ProviderConnection
from tests.support.ag_ui import environment, submit_agent_run


@pytest.mark.parametrize("use_http", [False, True])
def test_saved_versions_and_private_comparison(tmp_path, monkeypatch, use_http):
    """验证版本递增、在途快照、按样本报告和人工复核。"""
    endpoint = os.getenv("IT09_MODEL_SIMULATION_URL")
    if use_http and not endpoint:
        pytest.skip("未启动本地评测模拟")
    if use_http:
        assert urlsplit(endpoint).hostname == "127.0.0.1"

    class Model:
        """使用可控错误覆盖逐项失败。"""

        async def ainvoke(self, messages):
            """空匹配时让旧版本超时，其他项继续。"""
            if "no_match" in messages[-1].content and messages[0].content == "测试指令一":
                raise TimeoutError
            return AIMessage(content="雪松-7314" if "雪松" in messages[-1].content else "本次没有查到。")

    async def exercise():
        """走正式接口并验证两个账号访问同一份评测的界限。"""
        async with environment(tmp_path) as (sessions, client, headers):
            if use_http:
                async with sessions.begin() as db:
                    provider = await db.get(ProviderConnection, 1)
                    provider.base_url = endpoint
                    provider.kind = "openai_compatible"
            else:
                monkeypatch.setattr(prompt_history_service, "build_chat_model", lambda *args, **kwargs: Model())
            async with sessions.begin() as db:
                actor = await db.get(Admin, 1)
                actor.role = UserRole.ADMIN
            default_agent = (await client.get("/api/v1/agents/default", headers=headers)).json()["data"]
            default_id = default_agent["id"]
            created = await client.post("/api/v1/agents", headers=headers, json=dict(name="指令测试", system_prompt="测试指令一", default_model_id=1))
            assert created.status_code == 201, created.text
            agent = created.json()["data"]
            root = f"/api/v1/agents/{agent['id']}"
            private = root + "/prompts"
            assert agent["prompt_version"] == 1
            # 通过系统默认主控验证运行时 prompt_version 快照
            updated_default = await client.put(
                f"/api/v1/agents/{default_id}",
                headers=headers,
                json=dict(expected_version=1, system_prompt="主控指令一"),
            )
            assert updated_default.status_code == 200, updated_default.text
            assert updated_default.json()["data"]["prompt_version"] == 2
            session = (await client.post("/api/v1/sessions", headers=headers, json=dict(title="指令快照"))).json()["data"]["id"]
            run = (await submit_agent_run(client, f"/api/v1/sessions/{session}/runs", headers=headers, json=dict(input_text="测试"))).json()["data"]
            assert run["prompt_version"] == 2
            for config_version, fields, expected in [
                (1, dict(name="改名"), 2),
                (2, dict(system_prompt="测试指令二"), 3),
                (3, dict(system_prompt="测试指令二"), 4),
            ]:
                response = await client.put(root, headers=headers, json=dict(expected_version=config_version, **fields))
                assert response.status_code == 200 and response.json()["data"]["prompt_version"] == expected
            assert (await client.put(root, headers=headers, json=dict(expected_version=1, system_prompt="过期"))).status_code == 409
            snapshot = (await client.get(f"/api/v1/agents/{default_id}/prompts/runs/{run['id']}", headers=headers)).json()["data"]
            assert snapshot == dict(version=2, content="主控指令一")
            version = (await client.get(private + "/versions/3?base=1", headers=headers)).json()["data"]
            assert version["digest"] == sha256("测试指令二".encode()).hexdigest() and "-测试指令一\n+测试指令二" in version["diff"]
            post = private + "/evaluations"
            question = "我的周报签名是什么？\n本轮 lookup_profile_signature 的固定测试结果："
            samples = [
                dict(question=question + '{"status":"no_match","hits":[]}'),
                dict(question=question + '{"status":"hit","hits":[{"signature":"雪松-7314"}]}', expected_contains="雪松-7314"),
            ]
            comparison = dict(base=1, candidate=3, samples=samples)
            assert (await client.post(post, headers=headers, json=dict(base=1, candidate=3))).status_code == 400
            for invalid in ([], [dict(question=" ")], samples * 3):
                assert (await client.post(post, headers=headers, json={**comparison, "samples": invalid})).status_code == 400
            assert (await client.post(post, headers=headers, json={**comparison, "base": 3})).status_code == 422
            response = await client.post(post, headers=headers, json=comparison)
            assert response.status_code == 201, response.text
            report = response.json()["data"]
            empty, hit = report["samples"]
            assert [item["question"] for item in report["samples"]] == [sample["question"] for sample in samples]
            assert all(item["automatic_pass"] for item in hit["answers"])
            assert empty["answers"][1]["automatic_pass"] is None
            assert empty["answers"][1]["answer"] == "本次没有查到。"
            assert isinstance(empty["answers"][1]["ttft_ms"], int) and empty["answers"][1]["ttft_ms"] >= 0
            assert all(isinstance(item["ttft_ms"], int) and item["ttft_ms"] >= 0 for item in hit["answers"])
            if use_http:
                assert empty["answers"][0]["answer"] == "测试错误签名"
                assert all(item["total_tokens"] == 20 for sample in report["samples"] for item in sample["answers"])
            else:
                assert empty["answers"][0]["error"] and hit["answers"][0]["total_tokens"] is None
            review = f"{post}/{report['id']}/review"
            payload = dict(sample=0, version=3, expected_revision=1, passed=True)
            assert (await client.put(review, headers=headers, json=payload)).status_code == 200
            assert (await client.put(review, headers=headers, json=payload)).status_code == 409
            saved = (await client.get(post, headers=headers)).json()["data"]["items"][0]
            assert saved["samples"][0]["answers"][1]["manual_pass"] and saved["revision"] == 2
            assert (
                await client.post(
                    root + "/grants",
                    headers=headers,
                    json={"subject_type": "user", "subject_id": "2", "permission": "use"},
                )
            ).status_code == 200
            login = await client.post("/api/v1/auth/login", json=dict(identifier="ag-ui-other", password="StrongPassword123"))
            shared = dict(Authorization="Bearer " + login.json()["data"]["access_token"])
            for route in [post, private + "/versions/1", f"{private}/runs/{run['id']}"]:
                assert (await client.get(route, headers=shared)).status_code == 404
            assert (await client.post(post, headers=shared, json=comparison)).status_code == 404
            assert (await client.put(review, headers=shared, json=payload)).status_code == 404

    asyncio.run(exercise())
