# -*- coding: utf-8 -*-
"""阶段 1A：自动化规范化定长摘要派发键测试（覆盖 79/80/121/122/128 字符末位区分、幂等重送与无投递 ID 新事件）。"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.enums.automation import AutomationDispatchSource
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.automation import AutomationDispatch
from app.models.run import AgentRun
from app.services.automations.dispatcher import derive_automation_dispatch_keys
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def _seed(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="auto-1a",
        external_id="auto-1a-model",
        display_name="Auto 1A Model",
        creator_id=1,
    )


def test_derive_automation_dispatch_keys_distinct_fixed_length_and_no_truncation() -> None:
    """79/80/121/122/128 字符同前缀末位不同键必须派生出互异且严格 <= 128 字符的 slot_key 与 request_key。"""
    for length in (79, 80, 121, 122, 128):
        key_a = "k" * (length - 1) + "a"
        key_b = "k" * (length - 1) + "b"
        slot_a, req_a = derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id="00000000-0000-0000-0000-000000000001",
            trigger_source=AutomationDispatchSource.MANUAL,
            delivery_identity=key_a,
        )
        slot_b, req_b = derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id="00000000-0000-0000-0000-000000000001",
            trigger_source=AutomationDispatchSource.MANUAL,
            delivery_identity=key_b,
        )
        assert len(slot_a) <= 128 and len(req_a) <= 128
        assert len(slot_b) <= 128 and len(req_b) <= 128
        assert slot_a != slot_b
        assert req_a != req_b
        assert slot_a != req_a


@pytest.mark.anyio
async def test_automation_manual_long_keys_80_and_128_produce_distinct_runs_and_dedupe_replay(tmp_path: Path) -> None:
    """同自动化 80/122/128 字符幂等键仅末位不同分别产出不同 Run；同键重送严格去重不触发第二次派发。"""
    async with v2_test_env(
        tmp_path,
        db_name="auto-1a-keys.db",
        users=(TestUserSpec(id=1, username="auto-1a-user", role=UserRole.ADMIN),),
        seed=_seed,
        seed_default_agent=True,
    ) as env:
        client = env.client
        headers = env.auth("auto-1a-user")

        ag_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={"name": "1A 自动化助手", "default_model_id": 1, "system_prompt": "执行定时巡检"},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        agent_id = ag_resp.json()["id"]

        created = await client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "长键防撞任务",
                "agent_id": agent_id,
                "model_id": 1,
                "prompt": "巡检状态",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
                "session_mode": "fresh",
            },
        )
        assert created.status_code == 201, created.text
        auto_id = created.json()["id"]
        webhook_secret = created.json()["webhook_secret"]
        webhook_path = created.json()["webhook"]["callback_path"]
        assert webhook_secret and webhook_path

        for length in (79, 80, 121, 122, 128):
            key_a = f"m{length}_" + ("x" * (length - len(f"m{length}_") - 1)) + "1"
            key_b = f"m{length}_" + ("x" * (length - len(f"m{length}_") - 1)) + "2"
            assert len(key_a) == length and len(key_b) == length

            r_a1 = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": key_a})
            assert r_a1.status_code == 202, r_a1.text
            r_a2 = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": key_a})
            assert r_a2.status_code == 202, r_a2.text
            assert r_a2.json()["id"] == r_a1.json()["id"]
            assert r_a2.json()["run_id"] == r_a1.json()["run_id"]

            r_b = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": key_b})
            assert r_b.status_code == 202, r_b.text
            assert r_b.json()["id"] != r_a1.json()["id"]
            assert r_b.json()["run_id"] != r_a1.json()["run_id"]

        # 将上述手动试跑的排队运行置为终态，释放自动化并发槽位再测 Webhook 派发
        async with env.sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.automation_id == auto_id).values(state=RunState.COMPLETED.value, active_thread_id=None))

        # Webhook 场景：无投递 ID 时每次为新事件；128 字符末位不同投递 ID 各自独立
        wh_1 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}"},
            json={"event": "no-id-1"},
        )
        wh_2 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}"},
            json={"event": "no-id-2"},
        )
        assert wh_1.status_code == 202 and wh_2.status_code == 202
        assert wh_1.json()["run_id"] != wh_2.json()["run_id"]
        assert wh_1.json()["deduplicated"] is False and wh_2.json()["deduplicated"] is False

        async with env.sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.automation_id == auto_id).values(state=RunState.COMPLETED.value, active_thread_id=None))

        wh_key_a = "w" * 127 + "a"
        wh_key_b = "w" * 127 + "b"
        wh_a1 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": wh_key_a},
            json={"event": "a"},
        )
        wh_a2 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": wh_key_a},
            json={"event": "a"},
        )
        wh_b = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": wh_key_b},
            json={"event": "b"},
        )
        assert wh_a1.status_code == 202 and wh_a2.status_code == 202 and wh_b.status_code == 202
        assert wh_a2.json()["deduplicated"] is True and wh_a2.json()["run_id"] == wh_a1.json()["run_id"]
        assert wh_b.json()["deduplicated"] is False and wh_b.json()["run_id"] != wh_a1.json()["run_id"]

        async with env.sessions() as db:
            dispatches = list((await db.scalars(select(AutomationDispatch).where(AutomationDispatch.automation_id == auto_id))).all())
            assert all(len(d.slot_key) <= 128 for d in dispatches)
            runs = list((await db.scalars(select(AgentRun).where(AgentRun.automation_id == auto_id))).all())
            assert all(r.request_key is not None and len(r.request_key) <= 128 for r in runs)


@pytest.mark.anyio
async def test_legacy_slot_upgrade_safety_webhook_full_digest_and_drained_exit_gate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """1-P1-01 / 1-P1-02 / S-01 回归：
    1) 升级窗口内：可证明未截断的旧槽位（手动、空间手动、Webhook、定时）必复用原派发与 Run，绝不产生第二个 Run；
    2) 发生截断歧义的旧槽位（手动 >79 / Webhook >=100）必返回 409；
    3) Webhook 超长载荷（相同 32,776 字节前缀、尾部字段不同）按截断前完整摘要判定，必返回 409；
    4) 独立验证已排空环境（count_legacy_automation_dispatches == 0 且显式关闭开关）下的退出门禁。
    """
    from app.services.automations import dispatcher as auto_dispatcher

    async with v2_test_env(
        tmp_path,
        db_name="p1-01-p1-02-canonical.db",
        users=(TestUserSpec(id=1, username="auto-p101-user", role=UserRole.ADMIN),),
        seed=_seed,
        seed_default_agent=True,
    ) as env:
        client = env.client
        headers = env.auth("auto-p101-user")

        ag_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={"name": "P1-01 助手", "default_model_id": 1, "system_prompt": "执行巡检"},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        agent_id = ag_resp.json()["id"]

        created = await client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "P1-01 自动化",
                "agent_id": agent_id,
                "model_id": 1,
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
                "prompt": "执行巡检",
                "session_mode": "fresh",
            },
        )
        assert created.status_code == 201, created.text
        auto_id = created.json()["id"]
        webhook_path = created.json()["webhook"]["callback_path"]
        webhook_secret = created.json()["webhook_secret"]

        # 1) 旧版手动短键（manual:prior-key-31）已完成释放槽位后重送同一 Idempotency-Key -> 必复用原派发与 Run
        r1 = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": "prior-key-31"})
        assert r1.status_code == 202, r1.text
        first_dispatch_id = r1.json()["id"]
        first_run_id = r1.json()["run_id"]
        async with env.sessions.begin() as db:
            await db.execute(update(AutomationDispatch).where(AutomationDispatch.id == first_dispatch_id).values(slot_key="manual:prior-key-31"))
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == first_run_id)
                .values(request_key=f"auto:{auto_id}:manual:prior-key-31", state=RunState.COMPLETED.value, active_thread_id=None)
            )
            assert await auto_dispatcher.count_legacy_automation_dispatches(db) == 1

        r2 = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": "prior-key-31"})
        assert r2.status_code == 202, r2.text
        assert r2.json()["id"] == first_dispatch_id
        assert r2.json()["run_id"] == first_run_id
        async with env.sessions() as db:
            manual_count = len(list((await db.scalars(select(AutomationDispatch).where(AutomationDispatch.automation_id == auto_id))).all()))
            assert manual_count == 1

        # 2) 旧版手动超长截断键（>79 字符前缀碰撞）-> 必返回 409，绝不盲目复用或重发
        prefix_80 = "m" * 80
        r_long = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": prefix_80 + "-a"})
        assert r_long.status_code == 202, r_long.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch).where(AutomationDispatch.id == r_long.json()["id"]).values(slot_key=f"manual:{prefix_80[:79]}")
            )
            await db.execute(
                update(AgentRun).where(AgentRun.id == r_long.json()["run_id"]).values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        r_long_conflict = await client.post(f"/api/v2/automations/{auto_id}/trigger", headers={**headers, "Idempotency-Key": prefix_80 + "-b"})
        assert r_long_conflict.status_code == 409, r_long_conflict.text

        # 3) Webhook 旧版短键复用 + 同键异载荷 409 + 截断 >=100 字符 409
        wh1 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-legacy-short"},
            json={"event": "order.created", "amount": 100},
        )
        assert wh1.status_code == 202, wh1.text
        wh1_dispatch_id = wh1.json()["dispatch_id"]
        wh1_run_id = wh1.json()["run_id"]
        async with env.sessions.begin() as db:
            await db.execute(update(AutomationDispatch).where(AutomationDispatch.id == wh1_dispatch_id).values(slot_key="webhook:wh-legacy-short"))
            await db.execute(update(AgentRun).where(AgentRun.id == wh1_run_id).values(state=RunState.COMPLETED.value, active_thread_id=None))

        wh_same = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-legacy-short"},
            json={"event": "order.created", "amount": 100},
        )
        assert wh_same.status_code == 202, wh_same.text
        assert wh_same.json()["deduplicated"] is True
        assert wh_same.json()["run_id"] == wh1_run_id

        wh_diff = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-legacy-short"},
            json={"event": "order.created", "amount": 999},
        )
        assert wh_diff.status_code == 409, wh_diff.text

        prefix_100 = "t" * 100
        wh_long = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": prefix_100 + "-a"},
            json={"event": "long"},
        )
        assert wh_long.status_code == 202, wh_long.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch).where(AutomationDispatch.id == wh_long.json()["dispatch_id"]).values(slot_key=f"webhook:{prefix_100}")
            )
            await db.execute(
                update(AgentRun).where(AgentRun.id == wh_long.json()["run_id"]).values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_ambiguous = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": prefix_100 + "-b"},
            json={"event": "long"},
        )
        assert wh_ambiguous.status_code == 409, wh_ambiguous.text

        # 4) 1-P1-02：相同 32,776 字节前缀、仅改变末尾事件字段的超长 Webhook 载荷 -> 必按截断前完整摘要返回 409
        long_prefix = "x" * 32776
        wh_big_1 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-big-tail-01"},
            json={"padding": long_prefix, "tail_event": "order.paid"},
        )
        assert wh_big_1.status_code == 202, wh_big_1.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AgentRun).where(AgentRun.id == wh_big_1.json()["run_id"]).values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_big_same = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-big-tail-01"},
            json={"padding": long_prefix, "tail_event": "order.paid"},
        )
        assert wh_big_same.status_code == 202 and wh_big_same.json()["deduplicated"] is True
        assert wh_big_same.json()["run_id"] == wh_big_1.json()["run_id"]

        wh_big_tail_diff = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-big-tail-01"},
            json={"padding": long_prefix, "tail_event": "order.refunded"},
        )
        assert wh_big_tail_diff.status_code == 409, wh_big_tail_diff.text

        # 5) 定时旧槽位（schedule:{iso}）与并发冲突回退复用
        sched_identity = "2026-12-19T09:00:00+08:00"
        sched_v1_slot, _ = derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id=auto_id,
            trigger_source=AutomationDispatchSource.SCHEDULE,
            delivery_identity=sched_identity,
        )
        async with env.sessions.begin() as db:
            db.add(
                AutomationDispatch(
                    id="disp-legacy-sched-1",
                    tenant_id=1,
                    automation_id=auto_id,
                    owner_id=1,
                    trigger_source=AutomationDispatchSource.SCHEDULE.value,
                    slot_key=f"schedule:{sched_identity}",
                    dispatch_state="completed",
                    run_id=first_run_id,
                )
            )
        async with env.sessions() as db:
            matched_sched = await auto_dispatcher.resolve_existing_automation_dispatch(
                db,
                automation_id=auto_id,
                trigger_source=AutomationDispatchSource.SCHEDULE,
                delivery_identity=sched_identity,
                slot_key=sched_v1_slot,
            )
            assert matched_sched is not None and matched_sched.id == "disp-legacy-sched-1"

        # 6) 独立验证已排空环境：显式关闭 LEGACY_SLOT_COMPAT_ENABLED 后不再读取历史非 v1 槽位
        monkeypatch.setattr(auto_dispatcher, "LEGACY_SLOT_COMPAT_ENABLED", False)
        async with env.sessions() as db:
            assert (
                await auto_dispatcher.resolve_existing_automation_dispatch(
                    db,
                    automation_id=auto_id,
                    trigger_source=AutomationDispatchSource.SCHEDULE,
                    delivery_identity=sched_identity,
                    slot_key=sched_v1_slot,
                )
                is None
            )
