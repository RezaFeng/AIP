# -*- coding: utf-8 -*-
"""阶段 1A：自动化规范化定长摘要派发键测试（覆盖 79/80/121/122/128 字符末位区分、幂等重送与无投递 ID 新事件）。"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.enums.automation import AutomationDispatchSource
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.automation import AutomationDispatch
from app.models.run import AgentRun
from app.services.automations.dispatcher import (
    derive_automation_dispatch_keys,
)
from app.services.automations.spec import (
    MAX_WEBHOOK_EXCERPT_BYTES,
    WEBHOOK_PAYLOAD_DIGEST_V1_PREFIX,
    WEBHOOK_PAYLOAD_DIGEST_V2_PREFIX,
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
