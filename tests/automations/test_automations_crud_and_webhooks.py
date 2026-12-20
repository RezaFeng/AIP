# -*- coding: utf-8 -*-
"""自动化 CRUD、日程预览、Inbound Webhook、无头工具边界与对话工具集成测试。"""

import json
from pathlib import Path

from cryptography.fernet import Fernet
from pydantic_ai import ModelRetry
import pytest
from sqlalchemy.exc import IntegrityError

from app.core.config import get_config
from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchState,
)
from app.core.enums.run import RunState
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
import app.services.automations.dispatcher as automation_dispatcher
from app.services.automations.spec import compute_hmac_signature
from app.services.automations.tool_source import AutomationToolSource
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
import app.services.runtime.attempts as runs_attempts
from app.services.tools.execution import _NativeAskUserToolSource
from app.services.tools.bindings import ToolContext, ToolSourceContext
from tests.support.models import invoke_tool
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
async def test_chat_tool_create_webhook_hides_secret_and_wraps_errors(tmp_path: Path) -> None:
    async with v2_test_env(tmp_path, seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions.begin() as db:
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            root_run = await create_run(db, 2, input_text="对话建 Webhook", model_id=1)
            claimed_run = await claim_run(db, root_run.id, lease_seconds=60)
            specs = await AutomationToolSource().specs(db, claimed_run, context=ToolSourceContext(sessions=env.sessions, model=model))
            create_spec = next(spec for spec in specs if spec.name == "create_automation")
            run_id = claimed_run.id
            lease_token = claimed_run.lease_token or ""

        tool_ctx = ToolContext(sessions=env.sessions, run_id=run_id, owner_id=2, lease_token=lease_token)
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
            request_key,
            scheduled_at,
            prompt_text,
            webhook_payload_excerpt=None,
            webhook_payload_sha256=None,
            settings,
        ):
            del owner, request_key, scheduled_at, prompt_text, settings
            # 模拟另一并发事务已经抢先提交了同 slot_key 的派发记录
            async with env.sessions.begin() as other_db:
                other_db.add(
                    AutomationDispatch(
                        id=f"winner-{slot_key[:24]}",
                        automation_id=automation.id,
                        owner_id=automation.owner_id,
                        trigger_source=trigger_source.value,
                        slot_key=slot_key,
                        triggered_at=shanghai_now(naive=True),
                        dispatch_state=AutomationDispatchState.DISPATCHED.value,
                        webhook_payload_excerpt=webhook_payload_excerpt,
                        webhook_payload_sha256=webhook_payload_sha256,
                        is_read=False,
                    )
                )
            raise IntegrityError("INSERT", {}, Exception("UNIQUE constraint failed"))

        monkeypatch.setattr(automation_dispatcher, "_launch_dispatch_run", _simulate_race)

        expected_manual_slot, _ = automation_dispatcher.derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id=auto_id,
            trigger_source=automation_dispatcher.AutomationDispatchSource.MANUAL,
            delivery_identity="race-manual-1",
        )
        manual_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/trigger",
            headers={**headers, "Idempotency-Key": "race-manual-1"},
        )
        assert manual_resp.status_code == 202, manual_resp.text
        assert manual_resp.json()["id"] == f"winner-{expected_manual_slot[:24]}"
        assert manual_resp.json()["automation_name"] == "幂等并发回归"

        expected_wh_slot, _ = automation_dispatcher.derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id=auto_id,
            trigger_source=automation_dispatcher.AutomationDispatchSource.WEBHOOK,
            delivery_identity="race-wh-1",
        )
        wh_resp = await env.client.post(
            callback_path,
            headers={"Authorization": f"Bearer {secret}", "Idempotency-Key": "race-wh-1"},
            json={"event": "ping"},
        )
        assert wh_resp.status_code == 202, wh_resp.text
        assert wh_resp.json()["dispatch_id"] == f"winner-{expected_wh_slot[:24]}"
        assert wh_resp.json()["deduplicated"] is True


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

        monkeypatch.setattr(runs_attempts, "notify_run_cancel", _capture_cancel)
        del_resp = await env.client.post(
            f"/api/v2/automations/{auto_id}/delete",
            headers={**headers, "If-Match": etag},
        )
        assert del_resp.status_code == 204
        assert run_id in cancelled_ids
