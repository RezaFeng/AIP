# -*- coding: utf-8 -*-
"""回归验证：账本历史 v4 冷明细迁移与门禁、收件箱小预算完整引用保证、穿透终态监督树取消、运维诊断冷明细与脱敏。"""

from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import (
    MAX_HOT_UNKNOWN_MODEL_OPS,
    UNKNOWN_OPS_STORAGE_LEGACY_INLINE,
    UNKNOWN_OPS_STORAGE_TIERED_V1,
    RootUsageBudgetTracker,
)
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.core.settings import ArtifactStorageSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.models.session import AgentSession, SessionInboxEvent
from app.services.runtime.attempts import (
    ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
    claim_run,
    inspect_root_budget_ledger_migration_status,
    load_root_budget_tracker,
    mark_root_model_call_unknown,
    migrate_legacy_root_budget_unknown_ops,
    reserve_root_model_call,
    settle_root_model_usage,
    transition_run_state,
)
from app.services.runtime.lifecycle import create_run
from app.services.runtime.queries import _redact_ops_audit_details, load_run_ops_diagnostics
from app.services.sessions.inbox import INBOX_STATE_PENDING, prepare_inbox_events_for_delivery
from app.services.sessions.protocol import (
    REACTIVE_WAKEUP_PUBLIC_SUMMARY,
    load_session_messages_page,
)
from app.services.sessions.service import cancel_session_supervision_tree_by_id
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine


def _build_legacy_46b10d2f_v4_payload(run_id: str, count: int = 65) -> dict:
    """构造与提交 46b10d2f 完全一致的早期扁平 v4 账本（无 unknown_ops_storage 标记，无冷审计明细）。"""
    unknown_ops = {
        f"model:primary:{run_id}:1:tokleg:{seq}": {
            "calls": 1,
            "reserved_tokens": 100,
            "role": "primary",
            "disposition": "stream_interrupted_unknown",
            "run_id": run_id,
            "updated_at": "2026-12-20T00:00:00+00:00",
        }
        for seq in range(1, count + 1)
    }
    return {
        "v": 4,
        "max_total_actions": 200,
        "settled_actions": 0,
        "settled_tool_actions": 0,
        "settled_subagent_spawns": 0,
        "settled_subagent_spawns_count": 0,
        "reserved_by_action": {},
        "unknown_pending_by_action": {},
        "action_run_ids": {},
        "max_model_calls": 1000,
        "settled_model_calls": 0,
        "settled_model_calls_by_role": {},
        "reserved_model_calls_by_op": {},
        "max_total_tokens": 100_000,
        "settled_total_tokens": 0,
        "settled_tokens_by_role": {},
        "reserved_tokens_by_op": {},
        "unknown_model_ops": unknown_ops,
        "written_off_model_calls": 0,
        "written_off_total_tokens": 0,
        "model_op_run_ids": {},
        "model_op_roles": {},
        "in_flight_model_ops": {},
        "settled_steps": 0,
        "settled_stream_watermarks": {},
        "recent_settled_ops": [],
        "compacted_settled_ops_count": 0,
        "evicted_settled_ops_count": 0,
    }


@pytest.mark.anyio
async def test_legacy_v4_65_unknown_ops_migrate_without_dropping_identity_and_settle_accurately(
    tmp_path: Path,
) -> None:
    """复现并回归验证 #41 历史 v4 账本迁移：65 笔无冷明细 UNKNOWN 结清第 1 笔 30 Token 后必须精确释放 100 占用。"""
    engine = create_test_sqlite_engine(tmp_path / "legacy_v4.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-leg", owner_id=1, agent_id=1, thread_id="t-leg", title="leg"))
                root = await create_run(
                    db,
                    1,
                    session_id="s-leg",
                    thread_id="t-leg",
                    model_id=1,
                    input_text="legacy",
                    request_key=f"leg-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                legacy_payload = _build_legacy_46b10d2f_v4_payload(root.id, count=65)
                root.root_budget_state = legacy_payload

        # 纯内存加载与序列化不得丢弃任何遗留身份
        loaded_mem = RootUsageBudgetTracker.from_dict(legacy_payload)
        assert loaded_mem.unknown_ops_storage == UNKNOWN_OPS_STORAGE_LEGACY_INLINE
        assert loaded_mem.needs_unknown_cold_backfill is True
        assert len(loaded_mem.unknown_model_ops) == 65
        assert loaded_mem.unknown_model_tokens == 6500
        reserialized_mem = loaded_mem.to_dict()
        assert len(reserialized_mem["unknown_model_ops"]) == 65
        assert "unknown_ops_storage" not in reserialized_mem

        # 盘点接口识别出遗留扁平 v4 并显式禁止 v3/v4 混写
        async with sessions() as db:
            with tenant_scope(1):
                status = await inspect_root_budget_ledger_migration_status(db, tenant_id=1)
                assert status["legacy_inline_unknown_count"] == 1
                assert root.id in status["legacy_inline_unknown_run_ids"]
                assert status["concurrent_v3_v4_writers_allowed"] is False
                assert status["cutover_migration_complete"] is False

        # 迟到真实回执结清第 1 笔（30 Token）
        op1 = f"model:primary:{root.id}:1:tokleg:1"
        async with sessions.begin() as db:
            with tenant_scope(1):
                await settle_root_model_usage(db, run_id=root.id, op_id=op1, model_calls=1, total_tokens=30, role="primary")

        # 重复提交回执严格幂等，且剩余 64 笔冷明细全部完成回填
        async with sessions.begin() as db:
            with tenant_scope(1):
                await settle_root_model_usage(db, run_id=root.id, op_id=op1, model_calls=1, total_tokens=30, role="primary")
                migrated_again = await migrate_legacy_root_budget_unknown_ops(db, run_id=root.id)
                assert migrated_again == 0

        async with sessions() as db:
            with tenant_scope(1):
                tr = await load_root_budget_tracker(db, run_id=root.id)
                assert tr is not None
                assert tr.unknown_ops_storage == UNKNOWN_OPS_STORAGE_TIERED_V1
                assert tr.unknown_model_ops_count == 64
                assert tr.unknown_model_tokens == 6400
                assert tr.settled_model_calls == 1
                assert tr.settled_total_tokens == 30
                assert tr.committed_and_reserved_tokens == 6430
                cold_rows = list(
                    (
                        await db.scalars(
                            select(AuditEvent).where(
                                AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                                AuditEvent.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                assert len(cold_rows) == 64
                # 仅连续前缀 [1, 1] 时无 gap 区间，可安全盘点
                mid_status = await inspect_root_budget_ledger_migration_status(db, tenant_id=1)
                assert mid_status["cutover_migration_complete"] is True
                assert mid_status["rollback_to_v3_safe"] is True

        # 结清第 3 笔（跳过第 2 笔形成空洞区间 [3, 3]）-> 必须阻断回退至 v3（4c0f5b42）
        op3 = f"model:primary:{root.id}:1:tokleg:3"
        async with sessions.begin() as db:
            with tenant_scope(1):
                await settle_root_model_usage(db, run_id=root.id, op_id=op3, model_calls=1, total_tokens=20, role="primary")

        async with sessions() as db:
            with tenant_scope(1):
                post_status = await inspect_root_budget_ledger_migration_status(db, tenant_id=1)
                assert post_status["active_gap_range_count"] == 1
                assert post_status["rollback_to_v3_safe"] is False
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_inbox_tiny_budget_never_consumes_without_intact_pointer(tmp_path: Path, fake_s3: Any) -> None:
    """复现并回归验证 #45 小预算下超大事件要么携带完整 artifact_id 引用，要么保持 pending 不被消费。"""
    art_settings = ArtifactStorageSettings(s3_bucket="test-inbox-tiny", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    engine = create_test_sqlite_engine(tmp_path / "inbox_tiny.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-ib", owner_id=1, agent_id=1, thread_id="t-ib", title="ib"))
                ev = SessionInboxEvent(
                    id=str(uuid4()),
                    tenant_id=1,
                    owner_id=1,
                    session_id="s-ib",
                    thread_id="t-ib",
                    source_kind="subagent_terminal",
                    state=INBOX_STATE_PENDING,
                    due_at=shanghai_now(naive=True),
                    payload={
                        "name": "供应商报价核实" * 20,
                        "answer": "报价核实详情内容" * 600,
                        "state": "completed",
                    },
                )
                db.add(ev)

        # 88 Token 预算（扣除 40 Token 头部开销后剩余 48 Token）：若投递则必须包含完整 artifact_id
        async with sessions.begin() as db:
            with tenant_scope(1):
                ev_row = await db.get(SessionInboxEvent, ev.id)
                assert ev_row is not None
                prep_88 = await prepare_inbox_events_for_delivery(
                    db,
                    events=[ev_row],
                    actor_id=1,
                    tenant_id=1,
                    session_id="s-ib",
                    max_tokens=88,
                    include_raw_json=False,
                    per_item_overhead_tokens=40,
                    artifact_settings=art_settings,
                )
                if prep_88.ready_items:
                    item = prep_88.ready_items[0]
                    assert item.overflow_artifact_id is None
                    assert f"event_id={ev.id}" in item.summary_text or "供应商报价核实" in item.summary_text
                else:
                    assert len(prep_88.deferred_events) == 1
                    assert prep_88.deferred_events[0].id == ev.id

        # 极端小预算（52 Token，扣 40 后仅 12 Token，连最小 UUID 指针都放不下）：必须暂缓且不落盘冗余对象
        async with sessions.begin() as db:
            with tenant_scope(1):
                ev_row2 = await db.get(SessionInboxEvent, ev.id)
                assert ev_row2 is not None
                prep_tiny = await prepare_inbox_events_for_delivery(
                    db,
                    events=[ev_row2],
                    actor_id=1,
                    tenant_id=1,
                    session_id="s-ib",
                    max_tokens=52,
                    include_raw_json=False,
                    per_item_overhead_tokens=40,
                    artifact_settings=art_settings,
                )
                assert prep_tiny.ready_items == ()
                assert [d.id for d in prep_tiny.deferred_events] == [ev.id]
                assert ev_row2.state == INBOX_STATE_PENDING
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_cancel_old_failed_main_traverses_completed_middle_and_cancels_running_grandchild(
    tmp_path: Path,
) -> None:
    """复现并回归验证监督树取消：旧主 A(FAILED)->A2(COMPLETED)->A2-1(RUNNING) 取消 A 时必须处理 A2-1 且不误杀新主 B。"""
    users = (
        TestUserSpec(id=1, username="sup-admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="sup-owner", role=UserRole.USER),
    )
    async with session_test_env(tmp_path, users) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "穿透终态取消"})
        assert created.status_code == 201
        sid = created.json()["id"]
        tid = created.json()["thread_id"]
        now = shanghai_now(naive=True)

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, sid)
                assert sess is not None
                old_main = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    thread_id=tid,
                    model_id=1,
                    input_text="old main A",
                    request_key=f"a-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                old_main = await claim_run(db, old_main.id, worker_id="w1")
                old_main = await transition_run_state(db, old_main, RunState.FAILED, now=now, failure_code="boom")

                child_q = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    parent_run_id=old_main.id,
                    model_id=1,
                    input_text="child A1 queued",
                    request_key=f"a1-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                child_done = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    parent_run_id=old_main.id,
                    model_id=1,
                    input_text="child A2 completed",
                    request_key=f"a2-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                child_done = await claim_run(db, child_done.id, worker_id="w1")
                child_done = await transition_run_state(db, child_done, RunState.COMPLETED, now=now)

                grandchild = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    parent_run_id=child_done.id,
                    model_id=1,
                    input_text="grandchild A2-1 running",
                    request_key=f"a21-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                grandchild = await claim_run(db, grandchild.id, worker_id="w1")

                new_main = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    thread_id=tid,
                    model_id=1,
                    input_text="new main B",
                    request_key=f"b-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                new_main = await claim_run(db, new_main.id, worker_id="w2")

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                await cancel_session_supervision_tree_by_id(
                    db,
                    sid,
                    actor_id=sess.owner_id,
                    trigger_run_id=old_main.id,
                )

        async with env.sessions() as db:
            with tenant_scope(1):
                c1_after = await db.get(AgentRun, child_q.id)
                c2_after = await db.get(AgentRun, child_done.id)
                gc_after = await db.get(AgentRun, grandchild.id)
                b_after = await db.get(AgentRun, new_main.id)
                assert c1_after is not None and c1_after.state == RunState.CANCELLED
                assert c2_after is not None and c2_after.state == RunState.COMPLETED
                assert gc_after is not None and gc_after.state in {RunState.CANCEL_REQUESTED, RunState.CANCELLED}
                assert b_after is not None and b_after.state == RunState.RUNNING


@pytest.mark.anyio
async def test_ops_diagnostics_includes_cold_unknown_ops_and_redacts_plural_tokens_and_op_lease_token(
    tmp_path: Path,
) -> None:
    """复现并回归验证运维诊断：冷明细中唯一未结清 UNKNOWN 必须可见，且复数敏感 token 与 op_id 租约令牌必须脱敏。"""
    engine = create_test_sqlite_engine(tmp_path / "ops_cold.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-ops", owner_id=1, agent_id=1, thread_id="t-ops", title="ops"))
                root = await create_run(
                    db,
                    1,
                    session_id="s-ops",
                    thread_id="t-ops",
                    model_id=1,
                    input_text="ops",
                    request_key=f"ops-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )

        # 产生 65 笔 UNKNOWN（第 1 笔溢入冷明细），再结清第 2..65 笔
        total = MAX_HOT_UNKNOWN_MODEL_OPS + 1
        async with sessions.begin() as db:
            with tenant_scope(1):
                for seq in range(1, total + 1):
                    op_id = f"model:primary:{root.id}:1:tokops:{seq}"
                    await reserve_root_model_call(
                        db,
                        run_id=root.id,
                        op_id=op_id,
                        calls=1,
                        reserve_tokens=100,
                        role="primary",
                        max_pending_unknown_model_ops=200,
                    )
                    await mark_root_model_call_unknown(
                        db,
                        run_id=root.id,
                        op_id=op_id,
                        calls=1,
                        estimated_tokens=100,
                        role="primary",
                    )
        async with sessions.begin() as db:
            with tenant_scope(1):
                for seq in range(2, total + 1):
                    op_id = f"model:primary:{root.id}:1:tokops:{seq}"
                    await settle_root_model_usage(
                        db,
                        run_id=root.id,
                        op_id=op_id,
                        model_calls=1,
                        total_tokens=20,
                        role="primary",
                    )

        async with sessions() as db:
            with tenant_scope(1):
                ops = await load_run_ops_diagnostics(db, root.id)
                assert ops["cost_and_unknown_accounting"]["unknown_model_calls"] == 1
                assert ops["cost_and_unknown_accounting"]["unknown_model_tokens"] == 100
                model_unknowns = ops["unknown_operations"]["model_calls"]
                assert len(model_unknowns) == 1
                assert model_unknowns[0]["op_id"] == f"model:primary:{root.id}:1:tokops:1"
                assert model_unknowns[0]["reserved_tokens"] == 100
                assert model_unknowns[0]["storage_tier"] == "cold"

        redacted = _redact_ops_audit_details(
            {
                "access_token": "SYNTHETIC_1",
                "access_tokens": ["SYNTHETIC_2"],
                "refresh_tokens": ["SYNTHETIC_3"],
                "total_tokens": 99,
                "reserved_tokens": 100,
                "op_id": "model:primary:run-1:2:secretleasetok:7",
            }
        )
        assert redacted["access_token"] == "***REDACTED***"
        assert redacted["access_tokens"] == "***REDACTED***"
        assert redacted["refresh_tokens"] == "***REDACTED***"
        assert redacted["total_tokens"] == 99
        assert redacted["reserved_tokens"] == 100
        assert redacted["op_id"] == "model:primary:run-1:2:***REDACTED***:7"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_reactive_wakeup_messages_expose_trigger_source_and_hide_internal_envelope(
    tmp_path: Path,
) -> None:
    """回归验证：GET /api/v2/sessions/{id}/messages 透出 trigger_source，且隐藏 reactive_wakeup 内部提示信封原文。"""
    users = (
        TestUserSpec(id=1, username="sup-admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="sup-owner", role=UserRole.USER),
    )
    raw_envelope = (
        "[系统反应式收件箱合并唤醒] 共收到 1 条已到达的异步事件，"
        "<<<UNTRUSTED_DATA:inbox:subagent_terminal>>>\n{\"secret_internal\": true}"
    )
    async with session_test_env(tmp_path, users) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "收件箱唤醒展示"})
        assert created.status_code == 201
        sid = created.json()["id"]
        tid = created.json()["thread_id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, sid)
                assert sess is not None
                sess.source_run_id = "src-run-inherited"
                sess.branch_messages = [
                    {
                        "id": "inh-w1",
                        "role": "user",
                        "content": raw_envelope,
                        "trigger_source": RunTriggerSource.REACTIVE_WAKEUP.value,
                    }
                ]
                user_run = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    thread_id=tid,
                    model_id=1,
                    input_text="帮我调研供应商报价",
                    request_key=f"u-{uuid4().hex}",
                    trigger_source=RunTriggerSource.USER.value,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                user_run = await claim_run(db, user_run.id, worker_id="w1")
                user_run = await transition_run_state(db, user_run, RunState.COMPLETED, now=shanghai_now(naive=True))
                wakeup_run = await create_run(
                    db,
                    sess.owner_id,
                    session_id=sid,
                    thread_id=tid,
                    model_id=1,
                    input_text=raw_envelope,
                    request_key=f"w-{uuid4().hex}",
                    trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                db.add(
                    AgentRunMessage(
                        run_id=wakeup_run.id,
                        owner_id=sess.owner_id,
                        role=MessageRole.ASSISTANT.value,
                        content="子代理已完成供应商报价核实，汇总结果如下。",
                    )
                )

        resp = await env.client.get(f"/api/v2/sessions/{sid}/messages", headers=owner_headers)
        assert resp.status_code == 200
        items = resp.json()["items"]
        assert len(items) == 4

        inherited_item, user_item, wakeup_user_item, wakeup_assistant_item = items
        assert inherited_item["inherited"] is True
        assert inherited_item["trigger_source"] == RunTriggerSource.REACTIVE_WAKEUP.value
        assert inherited_item["content"] == REACTIVE_WAKEUP_PUBLIC_SUMMARY

        assert user_item["run_id"] == user_run.id
        assert user_item["trigger_source"] == RunTriggerSource.USER.value
        assert user_item["content"] == "帮我调研供应商报价"

        assert wakeup_user_item["run_id"] == wakeup_run.id
        assert wakeup_user_item["role"] == MessageRole.USER.value
        assert wakeup_user_item["trigger_source"] == RunTriggerSource.REACTIVE_WAKEUP.value
        assert wakeup_user_item["content"] == REACTIVE_WAKEUP_PUBLIC_SUMMARY
        assert "<<<UNTRUSTED_DATA" not in wakeup_user_item["content"]
        assert "系统反应式收件箱合并唤醒" not in wakeup_user_item["content"]

        assert wakeup_assistant_item["run_id"] == wakeup_run.id
        assert wakeup_assistant_item["role"] == MessageRole.ASSISTANT.value
        assert wakeup_assistant_item["trigger_source"] == RunTriggerSource.REACTIVE_WAKEUP.value
        assert wakeup_assistant_item["content"] == "子代理已完成供应商报价核实，汇总结果如下。"

        # 数据库原文必须保持完整无损，保障模型执行与重放
        async with env.sessions() as db:
            with tenant_scope(1):
                sess_row = await db.get(AgentSession, sid)
                assert sess_row is not None
                page = await load_session_messages_page(db, sess_row, sess_row.owner_id)
                assert page.items[2].content == REACTIVE_WAKEUP_PUBLIC_SUMMARY
                db_user_msg = await db.scalar(
                    select(AgentRunMessage).where(
                        AgentRunMessage.run_id == wakeup_run.id,
                        AgentRunMessage.role == MessageRole.USER.value,
                    )
                )
                assert db_user_msg is not None
                assert db_user_msg.content == raw_envelope
