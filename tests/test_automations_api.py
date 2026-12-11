# -*- coding: utf-8 -*-
"""自动化 API v2、调度派发器、Inbound Webhook、无头治理与对话工具集成测试。"""

from datetime import timedelta
import json
from pathlib import Path

from cryptography.fernet import Fernet
from langchain_core.tools import ToolException
import pytest
from sqlalchemy import select

from app.core.config import get_config
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchState,
    AutomationPauseReason,
    AutomationState,
)
from app.core.enums.run import RunState
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.automations.dispatcher import dispatch_due_automations
from app.services.automations.service import AutomationApprovalPolicyStore
from app.services.automations.spec import compute_hmac_signature
from app.services.automations.tool_source import AutomationToolSource
from app.services.runs.lifecycle import claim_run, fail_run, request_cancel
from app.services.tools.builtin.ask_user import AskUserToolSource
from app.services.tools.registry import ToolContext, ToolSourceContext
from tests.support.v2 import v2_test_env


@pytest.mark.anyio
async def test_automation_crud_schedule_preview_and_manual_trigger(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        # 1. 日程预览
        preview_resp = await env.client.post(
            "/api/v2/automations/schedule-preview",
            headers=headers,
            json={"trigger_type": "cron", "trigger_config": {"expression": "0 9 * * 1-5"}, "timezone": "Asia/Shanghai", "count": 3},
        )
        assert preview_resp.status_code == 200, preview_resp.text
        preview_data = preview_resp.json()
        assert preview_data["valid"] is True
        assert preview_data["schedule_summary"] == "每个工作日 09:00"
        assert len(preview_data["next_runs"]) == 3

        # 2. 高频 Cron 被拦
        bad_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "非法高频",
                "prompt": "test",
                "trigger_type": "cron",
                "trigger_config": {"expression": "* * * * *"},
            },
        )
        assert bad_resp.status_code == 422

        # 3. 创建周期自动化
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "工作日早报",
                "prompt": "整理今天最重要的 3 件事",
                "trigger_type": "cron",
                "trigger_config": {"expression": "0 9 * * 1-5"},
                "timezone": "Asia/Shanghai",
                "session_mode": "fresh",
                "approval_policy": "wait_approval",
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        created = create_resp.json()
        auto_id = created["id"]
        etag = create_resp.headers["ETag"]
        assert created["state"] == "active"
        assert created["schedule_summary"] == "每个工作日 09:00"
        assert created["next_run_at"] is not None

        # 4. ETag 乐观锁更新
        update_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/update",
            headers={**headers, "If-Match": etag},
            json={"name": "工作日晨报"},
        )
        assert update_resp.status_code == 200, update_resp.text
        assert update_resp.json()["name"] == "工作日晨报"
        new_etag = update_resp.headers["ETag"]

        # 5. 手动立即试跑（幂等）
        trig_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "manual-test-1"},
        )
        assert trig_resp.status_code == 202, trig_resp.text
        dispatch = trig_resp.json()
        assert dispatch["run_id"] is not None
        assert dispatch["session_id"] is not None

        # 6. 自动化创建的会话默认隐藏于 /chat 列表
        sessions_resp = await env.client.get("/api/v2/sessions", headers=headers)
        assert sessions_resp.status_code == 200
        assert all(item["id"] != dispatch["session_id"] for item in sessions_resp.json()["items"])

        sessions_all = await env.client.get("/api/v2/sessions?include_automated=true", headers=headers)
        assert any(item["id"] == dispatch["session_id"] for item in sessions_all.json()["items"])

        # 7. 站内收件箱可见 + 标已读
        inbox_resp = await env.client.get("/api/v2/automations/inbox?filter=unread", headers=headers)
        assert inbox_resp.status_code == 200
        assert inbox_resp.json()["unread_count"] >= 1

        read_resp = await env.client.post("/api/v2/automations/inbox/read-all", headers=headers)
        assert read_resp.status_code == 204

        # 8. 暂停与恢复
        pause_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/pause",
            headers={**headers, "If-Match": new_etag},
        )
        assert pause_resp.status_code == 200
        assert pause_resp.json()["state"] == "paused"
        assert pause_resp.json()["next_run_at"] is None

        resume_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/resume",
            headers={**headers, "If-Match": pause_resp.headers["ETag"]},
        )
        assert resume_resp.status_code == 200
        assert resume_resp.json()["state"] == "active"
        assert resume_resp.json()["next_run_at"] is not None


@pytest.mark.anyio
async def test_due_dispatch_overlap_skip_circuit_breaker_and_agent_delete_pause(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        # 创建专职 Agent
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=headers,
            json={"name": "巡检专员", "system_prompt": "你是巡检专员", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201, agent_resp.text
        agent_id = agent_resp.json()["id"]
        agent_etag = agent_resp.headers["ETag"]

        # 创建绑定该专职 Agent 的周期自动化
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "每小时巡检",
                "prompt": "执行巡检",
                "agent_id": agent_id,
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 60},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 将 next_run_at 拨回过去 30 秒触发到期扫描
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30)

        dispatched = await dispatch_due_automations(env.sessions)
        assert dispatched == 1

        # 再次将 next_run_at 拨回过去 10 秒：因上一个 Run 仍在 QUEUED，本次应被 skip
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=10)

        dispatched_second = await dispatch_due_automations(env.sessions)
        assert dispatched_second == 0
        async with env.sessions() as db:
            skipped = await db.scalar(
                select(AutomationDispatch).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.dispatch_state == AutomationDispatchState.SKIPPED.value,
                )
            )
            assert skipped is not None
            assert skipped.reason_code == "previous_run_active"

        # 删除绑定 Agent -> 关联自动化必须立即自动暂停且 reason=agent_deleted
        del_resp = await env.client.post(
            f"/api/v2/agents/{agent_id}/delete",
            headers={**headers, "If-Match": agent_etag},
        )
        assert del_resp.status_code == 204
        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.AGENT_DELETED.value
            assert auto.next_run_at is None


@pytest.mark.anyio
async def test_inbound_webhook_bearer_and_hmac_idempotency(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        # 1. Bearer Token Webhook
        wh_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "告警分析",
                "prompt": "分析事件 {{payload.event}}",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token", "header_name": "Authorization"},
            },
        )
        assert wh_resp.status_code == 201, wh_resp.text
        wh_data = wh_resp.json()
        callback_path = wh_data["webhook"]["callback_path"]
        secret = wh_data["webhook_secret"]
        assert secret and secret.startswith("ypwh_")

        # 错误密钥 401
        unauth = await env.client.post(callback_path, headers={"Authorization": "Bearer bad"}, json={"event": "cpu"})
        assert unauth.status_code == 401

        # 正确密钥 + Idempotency-Key -> 202
        ok1 = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "evt-001"},
            json={"event": "cpu_high"},
        )
        assert ok1.status_code == 202, ok1.text
        assert ok1.json()["deduplicated"] is False

        # 相同 Idempotency-Key 重试 -> 幂等返回同一 dispatch
        ok2 = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "evt-001"},
            json={"event": "cpu_high"},
        )
        assert ok2.status_code == 202
        assert ok2.json()["deduplicated"] is True
        assert ok2.json()["dispatch_id"] == ok1.json()["dispatch_id"]

        # 2. HMAC-SHA256 Webhook
        hmac_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "HMAC 回调",
                "prompt": "处理回调",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "hmac_sha256"},
            },
        )
        assert hmac_resp.status_code == 201, hmac_resp.text
        hmac_data = hmac_resp.json()
        hmac_path = hmac_data["webhook"]["callback_path"]
        hmac_secret = hmac_data["webhook_secret"]
        raw_body = json.dumps({"event": "pr_opened"}).encode("utf-8")
        ts = str(int(shanghai_now(naive=False).timestamp()))
        sig = compute_hmac_signature(raw_body, hmac_secret, timestamp=ts)
        hmac_ok = await env.client.post(
            hmac_path,
            content=raw_body,
            headers={"Content-Type": "application/json", "X-Webhook-Timestamp": ts, "X-Webhook-Signature": sig},
        )
        assert hmac_ok.status_code == 202, hmac_ok.text


@pytest.mark.anyio
async def test_headless_tool_boundaries_ask_user_stripped_and_anti_recursion(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            ctx = ToolSourceContext(sessions=env.sessions, model=model)
            ask_src = AskUserToolSource()
            auto_src = AutomationToolSource()

            interactive_root_run = AgentRun(id="run-root", owner_id=2, thread_id="t1", state=RunState.RUNNING)
            subagent_run = AgentRun(id="run-sub", owner_id=2, thread_id="t2", parent_run_id="run-root", state=RunState.RUNNING)
            automation_run = AgentRun(
                id="run-auto",
                owner_id=2,
                thread_id="t3",
                automation_id="auto-1",
                automation_approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL.value,
                state=RunState.RUNNING,
            )

            # 交互式主运行：同时拥有 ask_user 与 5 个自动化管理工具
            assert len(await ask_src.specs(db, interactive_root_run, context=ctx)) == 1
            auto_specs = await auto_src.specs(db, interactive_root_run, context=ctx)
            assert len(auto_specs) == 5
            by_name = {spec.name: spec for spec in auto_specs}
            assert by_name["list_automations"].requires_approval is False
            assert by_name["create_automation"].requires_approval is True

            # 子代理运行：禁用自动化管理工具
            assert len(await auto_src.specs(db, subagent_run, context=ctx)) == 0

            # 自动化无头运行：禁用 ask_user 且禁用自动化管理工具（彻底防套娃）
            assert len(await ask_src.specs(db, automation_run, context=ctx)) == 0
            assert len(await auto_src.specs(db, automation_run, context=ctx)) == 0


@pytest.mark.anyio
async def test_consecutive_failure_circuit_breaker_standing_grants_and_session_promotion(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "熔断与授权测试",
                "prompt": "执行测试",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 1. 触发 5 次失败 -> 第 5 次自动熔断暂停；中途一次取消不计入失败
        last_session_id: str | None = None
        for idx in range(5):
            trig = await env.client.post(
                f"/api/v2/automations/{auto_id}/trigger",
                headers={**headers, "Idempotency-Key": f"fail-round-{idx}"},
            )
            assert trig.status_code == 202, trig.text
            run_id = trig.json()["run_id"]
            last_session_id = trig.json()["session_id"]
            async with env.sessions.begin() as db:
                claimed = await claim_run(db, run_id)
                assert claimed is not None and claimed.lease_token
                await fail_run(db, run_id, claimed.lease_token, "model_error")

        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 5
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value

        # 2. 人类向自动化隐藏会话发送追问 -> hidden_in_chat 自动翻转为 False 并出现在 /chat 列表
        assert last_session_id is not None
        follow_resp = await env.client.post(
            f"/api/v2/sessions/{last_session_id}/runs",
            headers={**headers, "Idempotency-Key": "human-follow-1"},
            json={"input_text": "继续分析一下原因"},
        )
        assert follow_resp.status_code == 201, follow_resp.text
        follow_run_id = follow_resp.json()["id"]
        async with env.sessions.begin() as db:
            await request_cancel(db, follow_run_id, 2)
        sessions_resp = await env.client.get("/api/v2/sessions", headers=headers)
        assert any(item["id"] == last_session_id for item in sessions_resp.json()["items"])

        # 3. Standing Grants 通过 AutomationApprovalPolicyStore 写入、读取并通过 API 撤销
        store = AutomationApprovalPolicyStore()
        fake_run = AgentRun(id="r-grant", owner_id=2, automation_id=auto_id, thread_id="t-grant", state=RunState.RUNNING)
        async with env.sessions.begin() as db:
            read_before = await store.read(db, fake_run)
            assert read_before is not None
            scope_id, _policy, ver = read_before
            ok = await store.write(
                db,
                fake_run,
                scope_id,
                ver,
                {"mode": "allow_tools", "tools": [{"tool_id": 99, "connection_id": 1, "remote_name": "notify", "name": "推送"}]},
            )
            assert ok is True

        detail = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)).json()
        assert len(detail["standing_grants"]["tools"]) == 1
        grants_ver = detail["standing_grants"]["version"]

        revoke_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/standing-grants/revoke",
            headers={**headers, "If-Match": f'"{grants_ver}"'},
            json={"tool_id": 99},
        )
        assert revoke_resp.status_code == 200, revoke_resp.text
        assert revoke_resp.json()["standing_grants"]["tools"] == []


@pytest.mark.anyio
async def test_chat_tool_create_webhook_hides_secret_and_wraps_errors(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            root_run = AgentRun(id="run-chat-1", owner_id=2, thread_id="t-chat-1", state=RunState.RUNNING)
            specs = await AutomationToolSource().specs(db, root_run, context=ToolSourceContext(sessions=env.sessions, model=model))
            create_spec = next(spec for spec in specs if spec.name == "create_automation")

        tool = create_spec.factory(ToolContext(sessions=env.sessions, run_id="run-chat-1", owner_id=2, lease_token="lease"))

        # 1. 创建 Webhook 自动化：返回值绝不含明文密钥
        raw_out = await tool.coroutine(
            name="对话建 Webhook",
            prompt="处理外部告警",
            trigger_type="webhook",
            trigger_config={"auth_mode": "bearer_token"},
        )
        parsed = json.loads(raw_out)
        assert "webhook_secret" not in parsed
        assert "ypwh_" not in raw_out
        assert "webhook_notice" in parsed

        # 2. 非法高频 Cron 转为 ToolException 供模型自愈
        with pytest.raises(ToolException, match="间隔不能小于"):
            await tool.coroutine(
                name="非法高频",
                prompt="test",
                trigger_type="cron",
                trigger_config={"expression": "* * * * *"},
            )
