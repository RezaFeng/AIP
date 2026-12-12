# -*- coding: utf-8 -*-
"""自动化 API v2、调度派发器、Inbound Webhook、无头治理与对话工具集成测试。"""

from datetime import timedelta
import json
from pathlib import Path

from cryptography.fernet import Fernet
from pydantic_ai import ModelRetry
import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from app.core.config import get_config
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchState,
    AutomationPauseReason,
    AutomationState,
)
from app.core.enums.run import InterruptKind, RunExecutionMode, RunState, RunTriggerSource
from app.core.settings import AppSettings, AutomationSettings
from app.models.session import AgentSession
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
import app.services.automations.dispatcher as automation_dispatcher
from app.services.automations.dispatcher import (
    _count_active_runs_for_automation,
    dispatch_due_automations,
)
from app.services.automations.service import AutomationApprovalPolicyStore
from app.services.automations.spec import compute_hmac_signature
from app.services.automations.tool_source import AutomationToolSource
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, fail_run, request_cancel, transition_run_state
import app.services.runs.lifecycle as runs_lifecycle
from app.services.sessions.delegation import _spawn_child_run
from app.services.tools.assembly import _NativeAskUserToolSource
from app.services.tools.registry import ToolContext, ToolSourceContext
from tests.support.models import invoke_tool
from tests.support.v2 import v2_test_env


async def _spawn_test_adhoc_child(
    db,
    *,
    parent: AgentRun,
    actor_id: int,
    role: str,
    system_prompt: str,
    text: str,
    request_key: str,
    workspace_mode: str = "readonly",
) -> AgentRun:
    return await _spawn_child_run(
        db,
        parent=parent,
        actor_id=actor_id,
        text_input=text,
        request_key=request_key,
        display_name=role,
        workspace_mode=workspace_mode,
        trigger_source=RunTriggerSource.DELEGATION.value,
        execution_mode=RunExecutionMode.SYNC.value,
        thread_id=None,
        artifacts=[],
        context_ids=set(),
        require_mcp_approval=None,
        mcp_settings=None,
        run_settings=None,
        source_run=parent,
        adhoc_prompt=system_prompt,
        adhoc_caps=[],
    )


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

        # 4. ETag 乐观锁更新（仅改名称不重置 next_run_at）
        next_before = created["next_run_at"]
        update_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/update",
            headers={**headers, "If-Match": etag},
            json={"name": "工作日晨报", "trigger_type": "cron", "trigger_config": {"expression": "0 9 * * 1-5"}, "timezone": "Asia/Shanghai"},
        )
        assert update_resp.status_code == 200, update_resp.text
        assert update_resp.json()["name"] == "工作日晨报"
        assert update_resp.json()["next_run_at"] == next_before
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

        # 1. Bearer Token Webhook（自定义请求头不接受 Authorization 回退）
        wh_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "告警分析",
                "prompt": "分析外部告警事件",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token", "header_name": "X-Webhook-Token"},
            },
        )
        assert wh_resp.status_code == 201, wh_resp.text
        wh_data = wh_resp.json()
        callback_path = wh_data["webhook"]["callback_path"]
        secret = wh_data["webhook_secret"]
        wh_id = wh_data["id"]
        wh_etag = wh_resp.headers["ETag"]
        assert secret and secret.startswith("ypwh_")

        # 使用未配置的 Authorization 头必须 401（禁止兜底回退）
        wrong_hdr = await env.client.post(callback_path, headers={"Authorization": f"Bearer {secret}"}, json={"event": "cpu"})
        assert wrong_hdr.status_code == 401

        # 正确自定义头 + Idempotency-Key -> 202
        ok1 = await env.client.post(
            callback_path,
            headers={"X-Webhook-Token": f"Bearer {secret}", "Idempotency-Key": "evt-001"},
            json={"event": "cpu_high"},
        )
        assert ok1.status_code == 202, ok1.text
        assert ok1.json()["deduplicated"] is False

        # 相同 Idempotency-Key 重试 -> 幂等返回同一 dispatch
        ok2 = await env.client.post(
            callback_path,
            headers={"X-Webhook-Token": f"Bearer {secret}", "Idempotency-Key": "evt-001"},
            json={"event": "cpu_high"},
        )
        assert ok2.status_code == 202
        assert ok2.json()["deduplicated"] is True
        assert ok2.json()["dispatch_id"] == ok1.json()["dispatch_id"]

        # 轮换密钥校验 CAS 乐观锁（过期 ETag 必须 412）
        stale_rot = await env.client.post(
            f"/api/v2/automations/{wh_id}/webhook/rotate-secret",
            headers={**headers, "If-Match": '"999"'},
        )
        assert stale_rot.status_code == 412
        rot_ok = await env.client.post(
            f"/api/v2/automations/{wh_id}/webhook/rotate-secret",
            headers={**headers, "If-Match": wh_etag},
        )
        assert rot_ok.status_code == 200

        # 2. HMAC-SHA256 Webhook（缺时间戳必须 401）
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
        no_ts_sig = compute_hmac_signature(raw_body, hmac_secret)
        hmac_no_ts = await env.client.post(
            hmac_path,
            content=raw_body,
            headers={"Content-Type": "application/json", "X-Webhook-Signature": no_ts_sig},
        )
        assert hmac_no_ts.status_code == 401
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
            ask_src = _NativeAskUserToolSource()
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

        # 1. 手动试跑失败不计入定时熔断；定时调度连续 5 次失败才触发自动熔断暂停
        manual_trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "manual-fail-0"},
        )
        assert manual_trig.status_code == 202
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, manual_trig.json()["run_id"])
            assert claimed is not None and claimed.lease_token
            await fail_run(db, claimed.id, claimed.lease_token, "model_error")
        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 0
            assert auto.state == AutomationState.ACTIVE.value

        last_session_id: str | None = None
        for idx in range(5):
            async with env.sessions.begin() as db:
                auto = await db.get(Automation, auto_id)
                assert auto is not None
                auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30 + idx * 10)
            assert await dispatch_due_automations(env.sessions) == 1
            async with env.sessions() as db:
                latest_dispatch = await db.scalar(
                    select(AutomationDispatch)
                    .where(AutomationDispatch.automation_id == auto_id)
                    .order_by(AutomationDispatch.triggered_at.desc(), AutomationDispatch.id.desc())
                    .limit(1)
                )
                assert latest_dispatch is not None and latest_dispatch.run_id is not None
                run_id = latest_dispatch.run_id
                last_session_id = latest_dispatch.session_id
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
        assert revoke_resp.headers["ETag"] == f'"v{revoke_resp.json()["standing_grants"]["version"]}"'


@pytest.mark.anyio
async def test_chat_tool_create_webhook_hides_secret_and_wraps_errors(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            root_run = AgentRun(id="run-chat-1", owner_id=2, thread_id="t-chat-1", state=RunState.RUNNING)
            specs = await AutomationToolSource().specs(db, root_run, context=ToolSourceContext(sessions=env.sessions, model=model))
            create_spec = next(spec for spec in specs if spec.name == "create_automation")

        tool_ctx = ToolContext(sessions=env.sessions, run_id="run-chat-1", owner_id=2, lease_token="lease")
        tool = create_spec.factory(tool_ctx)

        # 1. 创建 Webhook 自动化：返回值绝不含明文密钥
        raw_out = await invoke_tool(
            tool,
            tool_ctx,
            {
                "name": "对话建 Webhook",
                "prompt": "处理外部告警",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
            },
        )
        assert isinstance(raw_out, str)
        parsed = json.loads(raw_out)
        assert "webhook_secret" not in parsed
        assert "ypwh_" not in raw_out
        assert "webhook_notice" in parsed

        # 2. 非法高频 Cron 转为 ModelRetry 供模型自愈
        with pytest.raises(ModelRetry, match="间隔不能小于"):
            await invoke_tool(
                tool,
                tool_ctx,
                {
                    "name": "非法高频",
                    "prompt": "test",
                    "trigger_type": "cron",
                    "trigger_config": {"expression": "* * * * *"},
                },
            )


@pytest.mark.anyio
async def test_once_manual_run_preserves_schedule_delegation_governance_and_dedup_badge(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        future_iso = (shanghai_now(naive=True) + timedelta(hours=2)).isoformat(timespec="seconds")

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "一次性测试",
                "prompt": "汇报状态",
                "trigger_type": "once",
                "trigger_config": {"run_at": future_iso},
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        auto_id = create_resp.json()["id"]

        # 1. 手动试跑完成后，一次性自动化必须仍保持 active 且保留原定 next_run_at
        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "once-manual-1"},
        )
        assert trig.status_code == 202
        manual_run_id = trig.json()["run_id"]
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, manual_run_id)
            assert claimed is not None and claimed.lease_token
            # 1a. 委派子代理必须继承 automation_id 与 automation_approval_policy，且裁剪 ask_user
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            child_run = await _spawn_test_adhoc_child(
                db,
                parent=claimed,
                actor_id=2,
                role="调研助手",
                system_prompt="只读调研",
                text="调研资料",
                request_key="child-auto-1",
                workspace_mode="readonly",
            )
            assert child_run.automation_id == auto_id
            assert child_run.automation_approval_policy == AutomationApprovalPolicy.WAIT_APPROVAL.value
            assert len(await _NativeAskUserToolSource().specs(db, child_run, context=ToolSourceContext(sessions=env.sessions, model=model))) == 0

            # 1b. DELEGATION 中断不误标为 WAITING_APPROVAL
            await persist_interrupt(
                db,
                claimed.id,
                claimed.lease_token,
                "cp-del-1",
                InterruptKind.DELEGATION,
                {"child_run_ids": [child_run.id], "wait_mode": "all"},
            )

        async with env.sessions() as db:
            dispatch_after_del = await db.scalar(select(AutomationDispatch).where(AutomationDispatch.run_id == manual_run_id))
            assert dispatch_after_del is not None
            assert dispatch_after_del.dispatch_state != AutomationDispatchState.WAITING_APPROVAL.value

        # 1c. TOOL_APPROVAL 中断标为 WAITING_APPROVAL，且 attention_count 去重（不把同一条未读待审批算两次）
        async with env.sessions.begin() as db:
            run_obj = await db.get(AgentRun, manual_run_id)
            assert run_obj is not None
            run_obj.state = RunState.RUNNING.value
            run_obj.lease_token = "lease-approval"
            run_obj.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            await db.flush()
            await persist_interrupt(
                db,
                run_obj.id,
                "lease-approval",
                "cp-app-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-send-email-1", "name": "send_email"}]},
            )
        summary_resp = await env.client.get("/api/v2/automations/inbox/summary", headers=headers)
        assert summary_resp.status_code == 200
        summary = summary_resp.json()
        assert summary["unread_count"] == 1
        assert summary["waiting_approval_count"] == 1
        assert summary["attention_count"] == 1

        # 1d. 手动试跑完成 -> 规则仍是 active 且 next_run_at 仍在
        async with env.sessions.begin() as db:
            run_obj = await db.get(AgentRun, manual_run_id)
            assert run_obj is not None
            run_obj.state = RunState.RUNNING.value
            run_obj.lease_token = "lease-done"
            run_obj.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            await db.flush()
            await complete_run(db, run_obj.id, "lease-done", final_text="试跑成功")

        detail_after_manual = (await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)).json()
        assert detail_after_manual["state"] == "active"
        assert detail_after_manual["next_run_at"] is not None

        # 2. 定时调度完成后进入 completed；编辑为新未来时间后自动重新激活
        async with env.sessions.begin() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=15)
        assert await dispatch_due_automations(env.sessions) == 1
        async with env.sessions() as db:
            sched_dispatch = await db.scalar(
                select(AutomationDispatch).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.trigger_source == "schedule",
                )
            )
            assert sched_dispatch is not None and sched_dispatch.run_id is not None
            sched_run_id = sched_dispatch.run_id
        async with env.sessions.begin() as db:
            claimed_sched = await claim_run(db, sched_run_id)
            assert claimed_sched is not None and claimed_sched.lease_token
            await complete_run(db, claimed_sched.id, claimed_sched.lease_token, final_text="正式完成")

        completed_detail = await env.client.get(f"/api/v2/automations/{auto_id}", headers=headers)
        assert completed_detail.json()["state"] == "completed"
        new_future = (shanghai_now(naive=True) + timedelta(hours=5)).isoformat(timespec="seconds")
        reactivated = await env.client.post(
            f"/api/v2/automations/{auto_id}/update",
            headers={**headers, "If-Match": completed_detail.headers["ETag"]},
            json={"trigger_type": "once", "trigger_config": {"run_at": new_future}, "timezone": "Asia/Shanghai"},
        )
        assert reactivated.status_code == 200, reactivated.text
        assert reactivated.json()["state"] == "active"
        assert reactivated.json()["next_run_at"] is not None


@pytest.mark.anyio
async def test_idempotency_integrity_error_fallback_no_missing_greenlet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """并发幂等触发撞 IntegrityError 后回滚重查，绝不访问已过期 ORM 属性导致 MissingGreenlet 500。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "幂等并发回归",
                "prompt": "执行检查",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        created = create_resp.json()
        auto_id = created["id"]
        callback_path = created["webhook"]["callback_path"]
        secret = created["webhook_secret"]

        async def _simulate_race(
            db,
            automation,
            owner,
            *,
            trigger_source,
            slot_key,
            scheduled_at,
            prompt_text,
            webhook_payload_excerpt=None,
            settings,
        ):
            del owner, scheduled_at, prompt_text, webhook_payload_excerpt, settings
            # 模拟另一并发事务已经抢先提交了同 slot_key 的派发记录
            async with env.sessions.begin() as other_db:
                other_db.add(
                    AutomationDispatch(
                        id=f"winner-{slot_key}",
                        automation_id=automation.id,
                        owner_id=automation.owner_id,
                        trigger_source=trigger_source.value,
                        slot_key=slot_key,
                        triggered_at=shanghai_now(naive=True),
                        dispatch_state=AutomationDispatchState.DISPATCHED.value,
                        is_read=False,
                    )
                )
            raise IntegrityError("INSERT", {}, Exception("UNIQUE constraint failed"))

        monkeypatch.setattr(automation_dispatcher, "_launch_dispatch_run", _simulate_race)

        manual_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "race-manual-1"},
        )
        assert manual_resp.status_code == 202, manual_resp.text
        assert manual_resp.json()["id"] == "winner-manual:race-manual-1"
        assert manual_resp.json()["automation_name"] == "幂等并发回归"

        wh_resp = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "race-wh-1"},
            json={"event": "ping"},
        )
        assert wh_resp.status_code == 202, wh_resp.text
        assert wh_resp.json()["dispatch_id"] == "winner-webhook:race-wh-1"
        assert wh_resp.json()["deduplicated"] is True


@pytest.mark.anyio
async def test_subagent_runs_do_not_consume_automation_concurrency_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """委派子代理运行不计入自动化并发上限，只有根运行计入 max_concurrent_runs。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        monkeypatch.setattr(get_config(), "AUTOMATION_MAX_CONCURRENT_RUNS", 2)

        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "并发上限测试",
                "prompt": "分析事件",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
                "session_mode": "fresh",
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]
        callback_path = create_resp.json()["webhook"]["callback_path"]
        secret = create_resp.json()["webhook_secret"]

        first = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-1"},
            json={"n": 1},
        )
        assert first.status_code == 202
        root_run_id = first.json()["run_id"]

        # 为第一个根运行创建 3 个活跃委派子代理（均继承 automation_id）
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, root_run_id)
            assert claimed is not None
            for idx in range(3):
                await _spawn_test_adhoc_child(
                    db,
                    parent=claimed,
                    actor_id=2,
                    role=f"子代理-{idx}",
                    system_prompt="子任务",
                    text=f"调研-{idx}",
                    request_key=f"conc-child-{idx}",
                    workspace_mode="readonly",
                )

        async with env.sessions() as db:
            assert await _count_active_runs_for_automation(db, auto_id) == 1

        # 第 2 次 Webhook 应正常受理（总根运行=2 <= 上限 2），第 3 次应返回 429
        second = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-2"},
            json={"n": 2},
        )
        assert second.status_code == 202, second.text

        third = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "conc-3"},
            json={"n": 3},
        )
        assert third.status_code == 429
        assert third.json()["code"] == "AUTOMATION_CONCURRENCY_LIMIT"


@pytest.mark.anyio
async def test_subagent_approval_inbox_targeting_and_immediate_reconcile(tmp_path: Path) -> None:
    """子代理触发审批时，收件箱与历史返回子运行 pending_interrupt_run_id；双子代理逐个批准后立即收敛状态。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "子代理审批回归",
                "prompt": "委派执行",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 30},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "sub-app-1"},
        )
        assert trig.status_code == 202
        root_run_id = trig.json()["run_id"]

        async with env.sessions.begin() as db:
            root = await claim_run(db, root_run_id)
            assert root is not None and root.lease_token
            child1 = await _spawn_test_adhoc_child(
                db,
                parent=root,
                actor_id=2,
                role="执行员1",
                system_prompt="子任务1",
                text="任务1",
                request_key="sub-app-child-1",
                workspace_mode="readonly",
            )
            child2 = await _spawn_test_adhoc_child(
                db,
                parent=root,
                actor_id=2,
                role="执行员2",
                system_prompt="子任务2",
                text="任务2",
                request_key="sub-app-child-2",
                workspace_mode="readonly",
            )
            await persist_interrupt(
                db,
                root.id,
                root.lease_token,
                "cp-root-del",
                InterruptKind.DELEGATION,
                {"child_run_ids": [child1.id, child2.id], "wait_mode": "all"},
            )
            c1 = await claim_run(db, child1.id)
            c2 = await claim_run(db, child2.id)
            assert c1 is not None and c1.lease_token and c2 is not None and c2.lease_token
            int1 = await persist_interrupt(
                db,
                c1.id,
                c1.lease_token,
                "cp-c1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-a1", "name": "send_email"}]},
            )
            int2 = await persist_interrupt(
                db,
                c2.id,
                c2.lease_token,
                "cp-c2",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"call_id": "call-a2", "name": "post_slack"}]},
            )
            child1_id, child2_id = c1.id, c2.id
            int1_id, int2_id = int1.id, int2.id

        # 1. 收件箱与规则历史均应准确暴露 child1 的待审批目标，而非根运行的 delegation 中断
        inbox_resp = await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)
        assert inbox_resp.status_code == 200
        item = inbox_resp.json()["items"][0]
        assert item["dispatch_state"] == "waiting_approval"
        assert item["pending_interrupt_run_id"] == child1_id
        assert item["pending_interrupt_kind"] == "tool_approval"

        history_resp = await env.client.get(f"/api/v2/automations/{auto_id}/dispatches", headers=headers)
        assert history_resp.status_code == 200
        assert history_resp.json()["items"][0]["pending_interrupt_run_id"] == child1_id

        # 2. 按 call_id 批准 child1 -> 因 child2 仍待批，dispatch 维持 waiting_approval 且目标自动切到 child2
        res1 = await env.client.post(
            f"/api/v2/runs/{child1_id}/interrupts/{int1_id}/resolve",
            headers=headers,
            json={
                "kind": "tool_approval",
                "decision": "resolve",
                "decisions": [{"call_id": "call-a1", "decision": "approve"}],
                "scope": "once",
            },
        )
        assert res1.status_code == 200, res1.text

        inbox_mid = (await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)).json()
        assert len(inbox_mid["items"]) == 1
        assert inbox_mid["items"][0]["pending_interrupt_run_id"] == child2_id

        # 2b. wait_mode="any" 场景：即使根运行提前恢复 RUNNING，只要 child2 仍待审批，dispatch 必须保持 waiting_approval
        async with env.sessions.begin() as db:
            root_obj = await db.get(AgentRun, root_run_id)
            assert root_obj is not None
            await transition_run_state(
                db,
                root_obj,
                RunState.RUNNING,
                now=shanghai_now(naive=True),
                lease_token="lease-root-any",
                lease_seconds=60,
            )
        inbox_any = (await env.client.get("/api/v2/automations/inbox?filter=waiting_approval", headers=headers)).json()
        assert len(inbox_any["items"]) == 1
        assert inbox_any["items"][0]["dispatch_state"] == "waiting_approval"
        assert inbox_any["items"][0]["pending_interrupt_run_id"] == child2_id

        # 3. 批准 child2 -> 即使 Worker 尚未 claim，dispatch 也已在同事务内立即恢复为 running
        res2 = await env.client.post(
            f"/api/v2/runs/{child2_id}/interrupts/{int2_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert res2.status_code == 200, res2.text

        history_after = (await env.client.get(f"/api/v2/automations/{auto_id}/dispatches", headers=headers)).json()
        assert history_after["items"][0]["dispatch_state"] == "running"
        assert history_after["items"][0]["pending_interrupt_run_id"] is None
        assert history_after["items"][0]["pending_interrupt_kind"] is None


@pytest.mark.anyio
async def test_dispatch_due_failure_savepoint_preserves_circuit_breaker_and_no_orphan_session(
    tmp_path: Path,
) -> None:
    """定时派发建 Run 抛 CustomException 时，Savepoint 回滚不留孤儿会话、不自撞 slot_key，连续失败正确熔断。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "失败熔断测试",
                "prompt": "执行汇报",
                "trigger_type": "interval",
                "trigger_config": {"every_minutes": 10},
                "model_id": 1,
                "session_mode": "fresh",
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]

        # 软删除绑定模型，使 create_session_run 抛出 CustomException
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 1

        settings = AppSettings(automation=AutomationSettings(max_consecutive_failures=2))
        for attempt in range(2):
            async with env.sessions.begin() as db:
                auto = await db.get(Automation, auto_id)
                assert auto is not None
                auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=30 + attempt * 10)
            assert await dispatch_due_automations(env.sessions, settings=settings) == 0

        async with env.sessions() as db:
            auto = await db.get(Automation, auto_id)
            assert auto is not None
            assert auto.consecutive_failures == 2
            assert auto.state == AutomationState.PAUSED.value
            assert auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value
            assert auto.next_run_at is None
            failed_count = await db.scalar(
                select(func.count(AutomationDispatch.id)).where(
                    AutomationDispatch.automation_id == auto_id,
                    AutomationDispatch.dispatch_state == AutomationDispatchState.FAILED.value,
                )
            )
            assert int(failed_count or 0) == 2
            orphan_sessions = await db.scalar(
                select(func.count(AgentSession.id)).where(AgentSession.automation_id == auto_id)
            )
            assert int(orphan_sessions or 0) == 0

        # 2. 一次性任务首派失败（即使 max_consecutive_failures=3）也立即转为 paused，避免残留 active 且 next_run_at=None 的僵尸规则
        once_future = (shanghai_now(naive=True) + timedelta(hours=1)).isoformat(timespec="seconds")
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 0
        once_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "一次性失败暂停测试",
                "prompt": "单次执行",
                "trigger_type": "once",
                "trigger_config": {"run_at": once_future},
                "model_id": 1,
            },
        )
        assert once_resp.status_code == 201, once_resp.text
        once_id = once_resp.json()["id"]
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            model.is_deleted = 1
            once_auto = await db.get(Automation, once_id)
            assert once_auto is not None
            once_auto.next_run_at = shanghai_now(naive=True) - timedelta(seconds=10)
        assert await dispatch_due_automations(
            env.sessions,
            settings=AppSettings(automation=AutomationSettings(max_consecutive_failures=3)),
        ) == 0
        async with env.sessions() as db:
            once_auto = await db.get(Automation, once_id)
            assert once_auto is not None
            assert once_auto.state == AutomationState.PAUSED.value
            assert once_auto.pause_reason == AutomationPauseReason.CONSECUTIVE_FAILURES.value
            assert once_auto.next_run_at is None


@pytest.mark.anyio
async def test_delete_automation_broadcasts_cancel_and_webhook_to_cron_clears_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """删除自动化必须向 Worker 广播取消信号；从 webhook 切到定时触发器必须清空残留密钥列。"""
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("user")
        create_resp = await env.client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "密钥与取消广播测试",
                "prompt": "任务",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
            },
        )
        assert create_resp.status_code == 201
        auto_id = create_resp.json()["id"]
        etag = create_resp.headers["ETag"]

        # 1. webhook -> cron 必须清空残留密钥列
        upd = await env.client.post(
            f"/api/v2/automations/{auto_id}/update",
            headers={**headers, "If-Match": etag},
            json={"trigger_type": "cron", "trigger_config": {"expression": "0 9 * * *"}, "timezone": "Asia/Shanghai"},
        )
        assert upd.status_code == 200, upd.text
        etag = upd.headers["ETag"]
        async with env.sessions() as db:
            row = await db.get(Automation, auto_id)
            assert row is not None
            assert row.webhook_secret_hash is None
            assert row.webhook_secret_encrypted is None
            assert row.webhook_secret_hint is None

        # 2. 触发一次运行并进入 RUNNING，再删除自动化 -> 必须广播 notify_run_cancel
        trig = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "del-broadcast-1"},
        )
        assert trig.status_code == 202
        run_id = trig.json()["run_id"]
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed is not None

        cancelled_ids: list[str] = []

        async def _capture_cancel(rid: str, *, redis_enabled: bool = False) -> None:
            del redis_enabled
            cancelled_ids.append(rid)

        monkeypatch.setattr(runs_lifecycle, "notify_run_cancel", _capture_cancel)
        del_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/delete",
            headers={**headers, "If-Match": etag},
        )
        assert del_resp.status_code == 204
        assert run_id in cancelled_ids
