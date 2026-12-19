# -*- coding: utf-8 -*-
"""阶段 1A：自动化规范化定长摘要派发键测试（覆盖 79/80/121/122/128 字符末位区分、幂等重送与无投递 ID 新事件）。"""

from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
from pathlib import Path

import pytest
from sqlalchemy import delete, select, update

from app.core.enums.automation import AutomationDispatchSource
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.models.automation import Automation, AutomationDispatch
from app.models.base import shanghai_now
from app.models.run import AgentRun
import app.services.automations.dispatcher as auto_dispatcher
from app.services.automations.dispatcher import (
    assert_legacy_slot_compat_exit_ready,
    check_legacy_slot_compat_exit_gate,
    count_legacy_automation_dispatches,
    derive_automation_dispatch_keys,
    dispatch_due_automations,
    ensure_legacy_slot_compat_window_start,
)
from app.services.automations.spec import (
    MAX_WEBHOOK_EXCERPT_BYTES,
    WEBHOOK_EXCERPT_TRUNCATED_MARKER,
    WEBHOOK_PAYLOAD_DIGEST_V1_PREFIX,
    WEBHOOK_PAYLOAD_DIGEST_V2_PREFIX,
    canonicalize_webhook_payload,
    compute_unversioned_json_webhook_payload_digest,
    compute_v1_webhook_payload_digest,
    compute_webhook_payload_digest,
)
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


def test_webhook_payload_digest_explicit_v2_and_v1_versions() -> None:
    """R5 纯单测：显式版本前缀 v2: / v1: 定长 64 字符、跨类型严格隔离、历史无版本摘要仅接受非空 JSON 容器。"""
    v2_obj = compute_webhook_payload_digest({"a": 1})
    v2_str = compute_webhook_payload_digest('{"a":1}')
    v2_arr = compute_webhook_payload_digest(["json", 1])
    v2_num = compute_webhook_payload_digest(1)
    v2_num_str = compute_webhook_payload_digest("1")
    v2_jstr = compute_webhook_payload_digest("hello")
    v2_raw = compute_webhook_payload_digest("hello", is_raw_text=True)

    for digest in (v2_obj, v2_str, v2_arr, v2_num, v2_num_str, v2_jstr, v2_raw):
        assert digest.startswith(WEBHOOK_PAYLOAD_DIGEST_V2_PREFIX)
        assert len(digest) == 64

    assert v2_obj != v2_str
    assert v2_arr != v2_num
    assert v2_num != v2_num_str
    assert v2_jstr != v2_raw

    v1_arr = compute_v1_webhook_payload_digest(["json", 1])
    v1_num = compute_v1_webhook_payload_digest(1)
    v1_jstr = compute_v1_webhook_payload_digest("hello")
    v1_raw = compute_v1_webhook_payload_digest("hello", is_raw_text=True)
    for digest in (v1_arr, v1_num, v1_jstr, v1_raw):
        assert digest.startswith(WEBHOOK_PAYLOAD_DIGEST_V1_PREFIX)
        assert len(digest) == 64
    assert v1_arr != v1_num
    assert v1_jstr != v1_raw

    assert compute_unversioned_json_webhook_payload_digest({"a": 1}) == hashlib.sha256(b'{"a":1}').hexdigest()
    assert compute_unversioned_json_webhook_payload_digest(["json", 1]) == hashlib.sha256(b'["json",1]').hexdigest()
    assert compute_unversioned_json_webhook_payload_digest({}) is None
    assert compute_unversioned_json_webhook_payload_digest([]) is None
    assert compute_unversioned_json_webhook_payload_digest("hello") is None
    assert compute_unversioned_json_webhook_payload_digest("hello", is_raw_text=True) is None
    assert compute_unversioned_json_webhook_payload_digest(1) is None
    assert compute_unversioned_json_webhook_payload_digest(True) is None


@pytest.mark.slow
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


@pytest.mark.slow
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

        # 4b) R5：pre-019 历史截断记录（webhook_payload_sha256 IS NULL 且摘要以截断标记结尾）绝不可在尾部变化时误判 202 deduplicated=true
        wh_pre019 = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-trunc-01"},
            json={"padding": long_prefix, "tail_event": "v1"},
        )
        assert wh_pre019.status_code == 202, wh_pre019.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == wh_pre019.json()["dispatch_id"])
                .values(webhook_payload_sha256=None)
            )
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == wh_pre019.json()["run_id"])
                .values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
            row_pre019 = await db.get(AutomationDispatch, wh_pre019.json()["dispatch_id"])
            assert row_pre019 is not None
            assert (row_pre019.webhook_payload_excerpt or "").endswith(WEBHOOK_EXCERPT_TRUNCATED_MARKER)
        wh_pre019_tail_diff = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-trunc-01"},
            json={"padding": long_prefix, "tail_event": "v2"},
        )
        assert wh_pre019_tail_diff.status_code == 409, wh_pre019_tail_diff.text

        # 4c) R5：JSON 对象 {"a":1} vs JSON 字符串 "{\"a\":1}" vs text/plain 原始文本绝不可摘要碰撞，且规范化包含显式顶层类型标签
        assert canonicalize_webhook_payload({"a": 1}).startswith("json:object:")
        assert canonicalize_webhook_payload('{"a":1}').startswith("json:string:")
        assert canonicalize_webhook_payload("hello", is_raw_text=True).startswith("raw:")
        assert canonicalize_webhook_payload(True).startswith("json:boolean:")
        assert canonicalize_webhook_payload(1).startswith("json:number:")
        assert compute_webhook_payload_digest({"a": 1}) != compute_webhook_payload_digest('{"a":1}')
        assert compute_webhook_payload_digest("hello") != compute_webhook_payload_digest("hello", is_raw_text=True)
        assert compute_webhook_payload_digest(True) != compute_webhook_payload_digest(1)

        # 4d) R5：019 前历史无摘要记录（webhook_payload_sha256 IS NULL）：
        #     (i) 摘录已达 32,768 字节截断上限（即使不含中文截断标记）-> 无法证明等价，严格 409；
        #     (ii) 短 JSON 对象摘录：同对象重送 202 deduplicated=true，改为同字符 JSON 字符串必须 409；
        #     (iii) 升级前无前缀 64 位 hex 摘要：同对象重送 202 deduplicated=true，异类型 JSON 字符串/原始文本必须 409。
        wh_cap = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-cap-32k"},
            json={"k": "v"},
        )
        assert wh_cap.status_code == 202, wh_cap.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == wh_cap.json()["dispatch_id"])
                .values(webhook_payload_sha256=None, webhook_payload_excerpt="x" * MAX_WEBHOOK_EXCERPT_BYTES)
            )
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == wh_cap.json()["run_id"])
                .values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_cap_retry = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-cap-32k", "Content-Type": "text/plain"},
            content=(b"x" * MAX_WEBHOOK_EXCERPT_BYTES),
        )
        assert wh_cap_retry.status_code == 409, wh_cap_retry.text

        wh_short_legacy = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-short-obj"},
            json={"a": 1},
        )
        assert wh_short_legacy.status_code == 202, wh_short_legacy.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == wh_short_legacy.json()["dispatch_id"])
                .values(webhook_payload_sha256=None)
            )
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == wh_short_legacy.json()["run_id"])
                .values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_short_same = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-short-obj"},
            json={"a": 1},
        )
        assert wh_short_same.status_code == 202 and wh_short_same.json()["deduplicated"] is True
        wh_short_str_collision = await client.post(
            webhook_path,
            headers={
                "Authorization": f"Bearer {webhook_secret}",
                "X-Delivery-Id": "wh-pre019-short-obj",
                "Content-Type": "application/json",
            },
            content=b'"{\\n  \\"a\\": 1\\n}"',
        )
        assert wh_short_str_collision.status_code == 409, wh_short_str_collision.text

        # 升级前无前缀纯 64 位 hex 摘要兼容校验
        import hashlib as _hashlib

        unprefixed_obj_hex = _hashlib.sha256(b'{"a":1}').hexdigest()
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == wh_short_legacy.json()["dispatch_id"])
                .values(webhook_payload_sha256=unprefixed_obj_hex)
            )
        wh_unprefixed_ok = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-pre019-short-obj"},
            json={"a": 1},
        )
        assert wh_unprefixed_ok.status_code == 202 and wh_unprefixed_ok.json()["deduplicated"] is True
        wh_unprefixed_str_conflict = await client.post(
            webhook_path,
            headers={
                "Authorization": f"Bearer {webhook_secret}",
                "X-Delivery-Id": "wh-pre019-short-obj",
                "Content-Type": "application/json",
            },
            content=b'"{\\"a\\":1}"',
        )
        assert wh_unprefixed_str_conflict.status_code == 409, wh_unprefixed_str_conflict.text

        wh_obj = await client.post(
            webhook_path,
            headers={"Authorization": f"Bearer {webhook_secret}", "X-Delivery-Id": "wh-type-collision-01"},
            json={"a": 1},
        )
        assert wh_obj.status_code == 202, wh_obj.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == wh_obj.json()["run_id"])
                .values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_str_same_chars = await client.post(
            webhook_path,
            headers={
                "Authorization": f"Bearer {webhook_secret}",
                "X-Delivery-Id": "wh-type-collision-01",
                "Content-Type": "application/json",
            },
            content=b'"{\\"a\\":1}"',
        )
        assert wh_str_same_chars.status_code == 409, wh_str_same_chars.text

        wh_json_str = await client.post(
            webhook_path,
            headers={
                "Authorization": f"Bearer {webhook_secret}",
                "X-Delivery-Id": "wh-type-collision-02",
                "Content-Type": "application/json",
            },
            content=b'"hello"',
        )
        assert wh_json_str.status_code == 202, wh_json_str.text
        async with env.sessions.begin() as db:
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == wh_json_str.json()["run_id"])
                .values(state=RunState.COMPLETED.value, active_thread_id=None)
            )
        wh_raw_text = await client.post(
            webhook_path,
            headers={
                "Authorization": f"Bearer {webhook_secret}",
                "X-Delivery-Id": "wh-type-collision-02",
                "Content-Type": "text/plain",
            },
            content=b"hello",
        )
        assert wh_raw_text.status_code == 409, wh_raw_text.text

        # 5) R4：真实 eafa8815 旧定时槽位（sched:{iso_seconds}）命中去重，且 dispatch_due_automations 仍推进 next_run_at 不重复建 Run
        due_at = (shanghai_now(naive=True) - timedelta(seconds=10)).replace(microsecond=0)
        sched_identity = due_at.isoformat(timespec="seconds")
        sched_v1_slot, _ = derive_automation_dispatch_keys(
            tenant_id=1,
            automation_id=auto_id,
            trigger_source=AutomationDispatchSource.SCHEDULE,
            delivery_identity=sched_identity,
        )
        async with env.sessions.begin() as db:
            auto_row = await db.get(Automation, auto_id)
            assert auto_row is not None
            auto_row.trigger_type = "cron"
            auto_row.trigger_config = {"expression": "0 9 * * *"}
            auto_row.state = "active"
            auto_row.next_run_at = due_at
            db.add(
                AutomationDispatch(
                    id="disp-legacy-sched-1",
                    tenant_id=1,
                    automation_id=auto_id,
                    owner_id=1,
                    trigger_source=AutomationDispatchSource.SCHEDULE.value,
                    slot_key=f"sched:{sched_identity}",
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
            before_dispatches = len(
                list((await db.scalars(select(AutomationDispatch).where(AutomationDispatch.automation_id == auto_id))).all())
            )
            before_runs = len(
                list((await db.scalars(select(AgentRun).where(AgentRun.automation_id == auto_id))).all())
            )

        dispatched_count = await dispatch_due_automations(
            env.sessions,
            settings=AppSettings(),
        )
        assert dispatched_count == 0
        async with env.sessions() as db:
            after_dispatches = len(
                list((await db.scalars(select(AutomationDispatch).where(AutomationDispatch.automation_id == auto_id))).all())
            )
            after_runs = len(
                list((await db.scalars(select(AgentRun).where(AgentRun.automation_id == auto_id))).all())
            )
            auto_after = await db.get(Automation, auto_id)
            assert auto_after is not None
            assert after_dispatches == before_dispatches
            assert after_runs == before_runs
            assert auto_after.next_run_at is not None and auto_after.next_run_at > due_at

        # 6) Std-1：真实退出门禁——存在历史旧槽位行或未满保留窗时必须阻断退出，仅排空且满窗后允许关闭兼容读路径
        compat_since = datetime(2026, 12, 1, 0, 0, 0)
        async with env.sessions() as db:
            legacy_cnt = await count_legacy_automation_dispatches(db)
            assert legacy_cnt >= 1
            gate_ready, gate_legacy_cnt, _latest_at = await check_legacy_slot_compat_exit_gate(
                db,
                retention_days=30,
                compat_since=compat_since,
                now=compat_since + timedelta(days=45),
            )
            assert gate_ready is False
            assert gate_legacy_cnt == legacy_cnt
            with pytest.raises(RuntimeError, match="仍存在"):
                await assert_legacy_slot_compat_exit_ready(
                    db,
                    retention_days=30,
                    compat_since=compat_since,
                    now=compat_since + timedelta(days=45),
                )

        # 清理全部非 v1 历史行后：
        # 1) 未记录真实兼容窗口起点且未传 compat_since 时，即便 legacy_count == 0，exit_ready 也必须为 False！
        # 2) 持久化真实窗口起点后，未满保留窗仍不可退出，满保留窗后方可通过门禁。
        async with env.sessions.begin() as db:
            await db.execute(
                delete(AutomationDispatch).where(AutomationDispatch.slot_key.not_like("v1:%"))
            )
        async with env.sessions() as db:
            assert await count_legacy_automation_dispatches(db) == 0
            no_start_ready, no_start_cnt, no_start_ts = await check_legacy_slot_compat_exit_gate(
                db,
                retention_days=30,
                now=compat_since + timedelta(days=31),
            )
            assert no_start_ready is False
            assert no_start_cnt == 0
            assert no_start_ts is None
            with pytest.raises(RuntimeError, match="尚未记录真实兼容窗口起点"):
                await assert_legacy_slot_compat_exit_ready(
                    db,
                    retention_days=30,
                    now=compat_since + timedelta(days=31),
                )
        async with env.sessions.begin() as db:
            recorded_start = await ensure_legacy_slot_compat_window_start(db, now=compat_since)
            assert recorded_start == compat_since
        async with env.sessions() as db:
            # 不再手工传 compat_since，直接依赖持久化起点时间戳校验
            early_ready, _, early_ts = await check_legacy_slot_compat_exit_gate(
                db,
                retention_days=30,
                now=compat_since + timedelta(days=10),
            )
            assert early_ready is False
            assert early_ts == compat_since
            with pytest.raises(RuntimeError, match="保留窗口尚未满期"):
                await assert_legacy_slot_compat_exit_ready(
                    db,
                    retention_days=30,
                    now=compat_since + timedelta(days=10),
                )
            ready_ok, ready_cnt, ready_ts = await assert_legacy_slot_compat_exit_ready(
                db,
                retention_days=30,
                now=compat_since + timedelta(days=31),
            )
            assert ready_ok is True
            assert ready_cnt == 0
            assert ready_ts == compat_since

        # 通过门禁后关闭开关：不再读取历史非 v1 槽位
        async with env.sessions.begin() as db:
            db.add(
                AutomationDispatch(
                    id="disp-legacy-sched-post-gate",
                    tenant_id=1,
                    automation_id=auto_id,
                    owner_id=1,
                    trigger_source=AutomationDispatchSource.SCHEDULE.value,
                    slot_key=f"sched:{sched_identity}",
                    dispatch_state="completed",
                    run_id=first_run_id,
                )
            )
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_r5_versioned_webhook_digests_v2_v1_unknown_unversioned_and_pre019_fail_closed(tmp_path: Path) -> None:
    """R5 & Standards 3 完整 HTTP 回归：
    - v2: 新摘要精确重放 202，跨类型（["json",1] vs 1、JSON "hello" vs raw hello、{"a":1} vs '{"a":1}'、1 vs "1"）均 409；
    - v1: 显式历史摘要精确重放 202（含 JSON "hello"），跨类型（["json",1] vs 1、"hello" vs raw hello）均 409；
    - 未知版本标签 v3: 一律 fail-closed 409；
    - 历史无版本 64 位 hex：["json",1] 重放 202 vs 跨类型 1 409，超长截断 JSON 对象精确重放 202 vs 改尾 409，不可证字符串/原始文本/标量/空容器均 409；
    - pre-019 NULL：非空 JSON 容器精确重放 202、双空体 202，标量 1 vs "1" / 空容器 {} / 字符串 / raw 均 fail-closed 409。
    """
    async with v2_test_env(
        tmp_path,
        db_name="r5-versioned-webhook.db",
        users=(TestUserSpec(id=1, username="r5-wh-user", role=UserRole.ADMIN),),
        seed=_seed,
        seed_default_agent=True,
    ) as env:
        client = env.client
        headers = env.auth("r5-wh-user")

        ag_resp = await client.post(
            "/api/v2/agents",
            headers=headers,
            json={"name": "R5 助手", "default_model_id": 1, "system_prompt": "执行巡检"},
        )
        assert ag_resp.status_code == 201, ag_resp.text
        created = await client.post(
            "/api/v2/automations",
            headers=headers,
            json={
                "name": "R5 Webhook",
                "agent_id": ag_resp.json()["id"],
                "model_id": 1,
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "bearer_token"},
                "prompt": "处理事件",
                "session_mode": "fresh",
            },
        )
        assert created.status_code == 201, created.text
        auto_id = created.json()["id"]
        webhook_path = created.json()["webhook"]["callback_path"]
        secret = created.json()["webhook_secret"]

        async def _complete_all_runs() -> None:
            async with env.sessions.begin() as db:
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.automation_id == auto_id)
                    .values(state=RunState.COMPLETED.value, active_thread_id=None)
                )

        async def _post(delivery_id: str, body: bytes, content_type: str = "application/json"):
            return await client.post(
                webhook_path,
                headers={
                    "Authorization": f"Bearer {secret}",
                    "X-Delivery-Id": delivery_id,
                    "Content-Type": content_type,
                },
                content=body,
            )

        # 1) v2: 写入验证 + ["json", 1] vs 1、JSON "hello" vs raw hello、{"a":1} vs '{"a":1}'、1 vs "1"
        r_arr = await _post("v2-arr", b'["json", 1]')
        assert r_arr.status_code == 202, r_arr.text
        async with env.sessions() as db:
            d_arr = await db.get(AutomationDispatch, r_arr.json()["dispatch_id"])
            assert d_arr is not None and d_arr.webhook_payload_sha256 is not None
            assert d_arr.webhook_payload_sha256.startswith("v2:") and len(d_arr.webhook_payload_sha256) == 64
        await _complete_all_runs()

        assert (await _post("v2-arr", b'["json",1]')).status_code == 202
        assert (await _post("v2-arr", b"1")).status_code == 409

        r_num = await _post("v2-num", b"1")
        assert r_num.status_code == 202
        await _complete_all_runs()
        assert (await _post("v2-num", b"1")).status_code == 202
        assert (await _post("v2-num", b'"1"')).status_code == 409

        r_jstr = await _post("v2-jstr", b'"hello"')
        assert r_jstr.status_code == 202
        await _complete_all_runs()
        assert (await _post("v2-jstr", b'"hello"')).status_code == 202
        assert (await _post("v2-jstr", b"hello", "text/plain")).status_code == 409

        r_obj = await _post("v2-obj", b'{"a":1}')
        assert r_obj.status_code == 202
        await _complete_all_runs()
        assert (await _post("v2-obj", b'{"a": 1}')).status_code == 202
        assert (await _post("v2-obj", b'"{\\"a\\":1}"')).status_code == 409

        # 2) v1: 显式版本行——JSON "hello" 精确重放 202，跨类型 raw hello 409；["json",1] 精确重放 202，跨类型 1 409
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_jstr.json()["dispatch_id"])
                .values(webhook_payload_sha256=compute_v1_webhook_payload_digest("hello", is_raw_text=False))
            )
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_arr.json()["dispatch_id"])
                .values(webhook_payload_sha256=compute_v1_webhook_payload_digest(["json", 1], is_raw_text=False))
            )
        r_v1_str_ok = await _post("v2-jstr", b'"hello"')
        assert r_v1_str_ok.status_code == 202 and r_v1_str_ok.json()["deduplicated"] is True
        assert (await _post("v2-jstr", b"hello", "text/plain")).status_code == 409

        r_v1_arr_ok = await _post("v2-arr", b'["json", 1]')
        assert r_v1_arr_ok.status_code == 202 and r_v1_arr_ok.json()["deduplicated"] is True
        assert (await _post("v2-arr", b"1")).status_code == 409

        # 3) 未知版本标签 v3: -> 一律 fail-closed 409
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_obj.json()["dispatch_id"])
                .values(webhook_payload_sha256="v3:" + ("a" * 61))
            )
        assert (await _post("v2-obj", b'{"a":1}')).status_code == 409

        # 4) 历史无版本 64 位小写 hex：
        #    - ["json", 1]（带 [\n 摘录 + unversioned hex）重放 ["json", 1] -> 202；跨类型 1 -> 409
        #    - 字符串 / raw / 标量 / 空 {} 均无法证明跨类型等价 -> 409
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_arr.json()["dispatch_id"])
                .values(webhook_payload_sha256=hashlib.sha256(b'["json",1]').hexdigest())
            )
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_jstr.json()["dispatch_id"])
                .values(webhook_payload_sha256=hashlib.sha256(b"hello").hexdigest())
            )
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_num.json()["dispatch_id"])
                .values(webhook_payload_sha256=hashlib.sha256(b"1").hexdigest())
            )
        r_unver_arr = await _post("v2-arr", b'["json", 1]')
        assert r_unver_arr.status_code == 202 and r_unver_arr.json()["deduplicated"] is True
        assert (await _post("v2-arr", b"1")).status_code == 409
        assert (await _post("v2-jstr", b'"hello"')).status_code == 409
        assert (await _post("v2-jstr", b"hello", "text/plain")).status_code == 409
        assert (await _post("v2-num", b"1")).status_code == 409

        # 历史无版本 64 位 hex + 截断大对象：精确重放 202，尾部变化 409
        big_pad = "p" * (MAX_WEBHOOK_EXCERPT_BYTES + 128)
        r_big = await _post("unver-big", f'{{"pad":"{big_pad}","tail":"ok"}}'.encode("utf-8"))
        assert r_big.status_code == 202
        await _complete_all_runs()
        async with env.sessions.begin() as db:
            await db.execute(
                update(AutomationDispatch)
                .where(AutomationDispatch.id == r_big.json()["dispatch_id"])
                .values(
                    webhook_payload_sha256=hashlib.sha256(
                        f'{{"pad":"{big_pad}","tail":"ok"}}'.encode("utf-8")
                    ).hexdigest()
                )
            )
        r_big_ok = await _post("unver-big", f'{{"pad":"{big_pad}","tail":"ok"}}'.encode("utf-8"))
        assert r_big_ok.status_code == 202 and r_big_ok.json()["deduplicated"] is True
        assert (await _post("unver-big", f'{{"pad":"{big_pad}","tail":"bad"}}'.encode("utf-8"))).status_code == 409

        # 5) pre-019 NULL：空 {}、标量 1、字符串、raw 一律 fail-closed 409；双空体 202；非空容器精确匹配 202
        r_empty_obj = await _post("pre019-empty-obj", b"{}")
        assert r_empty_obj.status_code == 202
        await _complete_all_runs()
        r_empty_body = await _post("pre019-empty-body", b"", "text/plain")
        assert r_empty_body.status_code == 202
        await _complete_all_runs()
        async with env.sessions.begin() as db:
            for disp_id in (
                r_empty_obj.json()["dispatch_id"],
                r_num.json()["dispatch_id"],
                r_jstr.json()["dispatch_id"],
                r_arr.json()["dispatch_id"],
            ):
                await db.execute(
                    update(AutomationDispatch).where(AutomationDispatch.id == disp_id).values(webhook_payload_sha256=None)
                )
        assert (await _post("pre019-empty-obj", b"{}")).status_code == 409
        assert (await _post("v2-num", b"1")).status_code == 409
        assert (await _post("v2-jstr", b'"hello"')).status_code == 409
        assert (await _post("v2-jstr", b"hello", "text/plain")).status_code == 409
        r_null_arr_ok = await _post("v2-arr", b'["json", 1]')
        assert r_null_arr_ok.status_code == 202 and r_null_arr_ok.json()["deduplicated"] is True
        r_null_empty_ok = await _post("pre019-empty-body", b"", "text/plain")
        assert r_null_empty_ok.status_code == 202 and r_null_empty_ok.json()["deduplicated"] is True
