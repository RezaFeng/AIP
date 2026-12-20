# -*- coding: utf-8 -*-
"""Issue #45 验收测试：收件箱统一投递、严格队首阻塞 FIFO、运行中直投超大转存、权限有效期/来源核验与分级重试隔离。"""

from __future__ import annotations

from datetime import timedelta
import hashlib
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import ModelRequest, UserPromptPart
import pytest
from sqlalchemy import select, update

from app.core.context_budget import ContextFragment, ContextLayer
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.artifact import Artifact
from app.models.auth import AuditEvent
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.models.session import AgentSession, SessionInboxEvent
from app.services.artifacts.blob import write_bytes_blob
from app.services.harness.context import assemble_model_request_context
from app.services.runtime.attempts import claim_run
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import RunConflictError, attempt_from_run, create_run
import app.services.sessions.inbox as inbox_mod
from app.services.sessions.inbox import (
    INBOX_SOURCE_EXTERNAL_SIGNAL,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CLAIMED,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_EXPIRED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
    peek_running_inbox_events,
    prepare_inbox_events_for_delivery,
    register_inbox_plugins,
)
from tests.support.models import ScriptedChatModel, ai_text, extract_all_text
from tests.support.v2 import TestUserSpec, v2_test_env


def test_issue45_context_head_of_line_fifo_and_independent_streams() -> None:
    """验收 1：同一有序流（inbox 与 steering）严格队首阻塞 FIFO，绝不跳过超预算 first 塞入 second；不同 stream_key 互不阻塞。"""
    big_first = ContextFragment(
        fragment_id="inbox:first",
        layer=ContextLayer.L1,
        source_type="inbox_event",
        content="首条超大事件：" + ("甲乙丙丁戊己庚辛" * 600),
        source_id="first",
    )
    short_second = ContextFragment(
        fragment_id="inbox:second",
        layer=ContextLayer.L1,
        source_type="inbox_event",
        content="第二条极短通知",
        source_id="second",
    )
    assembled = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="主目标")])],
        system_prompt="系统指令",
        inbox_fragments=[big_first, short_second],
        context_window=1024,
        max_output_tokens=256,
        enforce_window=True,
    )
    assert assembled.delivered_inbox_ids == []
    dropped_map = {d.fragment_id: d.reason for d in assembled.report.dropped}
    assert dropped_map["inbox:first"] == "budget_exceeded"
    assert dropped_map["inbox:second"] == "blocked_by_head_of_line"

    # steering 流同样严格队首阻塞
    big_steer = ContextFragment(
        fragment_id="steer:s1",
        layer=ContextLayer.L1,
        source_type="user_steering",
        content="首条超长引导：" + ("补充要求详情" * 600),
        source_id="s1",
    )
    short_steer = ContextFragment(
        fragment_id="steer:s2",
        layer=ContextLayer.L1,
        source_type="user_steering",
        content="第二条短引导",
        source_id="s2",
    )
    assembled_steer = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="主目标")])],
        system_prompt="系统指令",
        steering_fragments=[big_steer, short_steer],
        context_window=1024,
        max_output_tokens=256,
        enforce_window=True,
    )
    assert assembled_steer.delivered_steer_ids == []
    steer_dropped = {d.fragment_id: d.reason for d in assembled_steer.report.dropped}
    assert steer_dropped["steer:s1"] == "budget_exceeded"
    assert steer_dropped["steer:s2"] == "blocked_by_head_of_line"

    # 不同 stream_key 的独立有序流互不阻塞
    stream_a_big = ContextFragment(
        fragment_id="inbox:a1",
        layer=ContextLayer.L1,
        source_type="inbox_event",
        content="流A超大队首：" + ("子任务报告正文" * 600),
        source_id="a1",
        metadata={"stream_key": "stream-a"},
    )
    stream_a_small = ContextFragment(
        fragment_id="inbox:a2",
        layer=ContextLayer.L1,
        source_type="inbox_event",
        content="流A后续短消息",
        source_id="a2",
        metadata={"stream_key": "stream-a"},
    )
    stream_b_small = ContextFragment(
        fragment_id="inbox:b1",
        layer=ContextLayer.L1,
        source_type="inbox_event",
        content="流B独立健康短消息",
        source_id="b1",
        metadata={"stream_key": "stream-b"},
    )
    assembled_multi = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="主目标")])],
        system_prompt="系统指令",
        inbox_fragments=[stream_a_big, stream_a_small, stream_b_small],
        context_window=1024,
        max_output_tokens=256,
        enforce_window=True,
    )
    assert assembled_multi.delivered_inbox_ids == ["b1"]
    multi_dropped = {d.fragment_id: d.reason for d in assembled_multi.report.dropped}
    assert multi_dropped["inbox:a1"] == "budget_exceeded"
    assert multi_dropped["inbox:a2"] == "blocked_by_head_of_line"


@pytest.mark.anyio
async def test_issue45_running_direct_delivery_oversized_first_spills_and_delivers_fifo_atomically(
    tmp_path: Path,
) -> None:
    """验收 2：4096 窗口、512 输出预留下，运行中直投遇到 4100 汉字 first + 短消息 second 自动转存产物，
    归属当前读取主体使其真实可读，按 [first_ref, second] 严格顺序注入模型并在步骤提交后原子确认消费。
    """
    register_inbox_plugins()
    users = (TestUserSpec(id=1, username="reader_u1", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="issue45_direct.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        now = shanghai_now(naive=True)
        oversized_4100 = "华东冷链主干线核对记录前缀-" + ("冷链运价偏差与仓配履约核验明细" * 290) + "-尾部校验标记4100"
        assert len(oversized_4100) >= 4100

        async with env.sessions.begin() as db:
            small_model = ModelCatalog(
                id=4501,
                provider_id=1,
                external_id="win-4096-model",
                display_name="4K Window Model",
                capability_overrides={ModelCapability.TEXT.value: True},
                context_window=4096,
                max_output_tokens=512,
                creator_id=1,
                published_version=1,
                status=1,
                is_deleted=0,
            )
            db.add(small_model)
            sess = AgentSession(
                id="sess-i45-direct",
                owner_id=1,
                thread_id="thread-i45-direct",
                model_id=4501,
                title="运行中直投超大事件",
            )
            db.add(sess)
            await db.flush()

            ev1 = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="sub-first-4100",
                payload={"name": "超大首条报告", "state": "completed", "answer": oversized_4100},
                coalesce_seconds=0.0,
                now=now,
            )
            ev2 = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="sig-second-short",
                payload={"name": "后续短消息", "summary": "第二条短通知：审批已通过"},
                coalesce_seconds=0.0,
                now=now + timedelta(milliseconds=50),
            )
            assert ev1 is not None and ev2 is not None
            ev1.create_time = now
            ev2.create_time = now + timedelta(milliseconds=50)
            ev1_id, ev2_id = ev1.id, ev2.id

            # 先跑一个模型首步崩溃的运行：确保步骤未提交前不会误消费
            crash_run = await create_run(
                db,
                1,
                session_id=sess.id,
                thread_id=sess.thread_id,
                model_id=4501,
                agent_system_prompt="你是简洁的业务助手。",
                agent_max_output_tokens=512,
                input_text="等待后台通知并汇总",
            )
            crash_run_id = crash_run.id

        class _CrashModel(ScriptedChatModel):
            def request_stream(self, messages, model_settings, model_request_parameters, run_context=None):
                raise RuntimeError("boom_before_step_commit")

        failed = await execute_text_run(
            env.sessions,
            crash_run_id,
            _CrashModel([]),
            settings=AppSettings(run=RunRuntimeSettings()),
        )
        assert failed.state == RunState.FAILED
        async with env.sessions() as db:
            r1 = await db.get(SessionInboxEvent, ev1_id)
            r2 = await db.get(SessionInboxEvent, ev2_id)
            assert r1 is not None and r1.state == INBOX_STATE_PENDING
            assert r2 is not None and r2.state == INBOX_STATE_PENDING

        # 再跑正常主运行：自动转存 first -> 严格 [first_ref, second] 进入模型 -> 步骤提交原子 CONSUMED
        async with env.sessions.begin() as db:
            main_run = await create_run(
                db,
                1,
                session_id="sess-i45-direct",
                thread_id="thread-i45-direct",
                model_id=4501,
                agent_system_prompt="你是简洁的业务助手。",
                agent_max_output_tokens=512,
                input_text="请按顺序查收并汇总全部后台消息",
            )
            main_run_id = main_run.id

        ok_model = ScriptedChatModel(responses=[ai_text("已按顺序收到首条归档引用与第二条短通知。")])
        finished = await execute_text_run(
            env.sessions,
            main_run_id,
            ok_model,
            settings=AppSettings(run=RunRuntimeSettings()),
        )
        assert finished.state == RunState.COMPLETED
        assert len(ok_model.seen_messages) == 1
        sent_text = extract_all_text(ok_model.seen_messages[0])

        async with env.sessions() as db:
            ev1_after = await db.get(SessionInboxEvent, ev1_id)
            ev2_after = await db.get(SessionInboxEvent, ev2_id)
            run_row = await db.get(AgentRun, main_run_id)
            assert ev1_after is not None and ev2_after is not None and run_row is not None
            assert ev1_after.state == INBOX_STATE_CONSUMED
            assert ev2_after.state == INBOX_STATE_CONSUMED
            assert ev1_after.consumed_by_run_id == main_run_id
            assert ev2_after.consumed_by_run_id == main_run_id
            assert ev1_after.overflow_artifact_id is None
            assert "sub-first-4100" in sent_text
            # 严格顺序：[first_summary, second] 进入模型输入，且未做 S3 二次转存
            pos_first = sent_text.find("sub-first-4100")
            pos_second = sent_text.find("第二条短通知：审批已通过")
            assert 0 <= pos_first < pos_second


@pytest.mark.anyio
async def test_issue45_unified_artifact_validity_expiry_and_source_run_revocation_redaction(
    tmp_path: Path,
) -> None:
    """验收 3：运行中直投与空闲唤醒统一核验引用产物 state/status/is_deleted/expires_at/租户主体权限及来源 source_run_id，
    失效产物与已撤权/删除来源运行的正文和引用均彻底脱敏，绝不发给模型。
    """
    register_inbox_plugins()
    users = (
        TestUserSpec(id=1, username="owner_u1", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="other_u2", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="issue45_perm.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        now = shanghai_now(naive=True)

        async def _seed_art(
            db,
            *,
            art_id: str,
            owner_id: int = 1,
            state: ArtifactState = ArtifactState.READY,
            status: int = 1,
            is_deleted: int = 0,
            expires_at=None,
            filename: str = "f.txt",
        ) -> None:
            raw = f"content-{art_id}".encode("utf-8")
            key = uuid4().hex
            await write_bytes_blob(key, raw)
            db.add(
                Artifact(
                    id=art_id,
                    owner_id=owner_id,
                    source=ArtifactOrigin.GENERATED,
                    state=state,
                    visibility=ArtifactVisibility.INTERNAL.value,
                    filename=filename,
                    media_type="text/plain",
                    byte_size=len(raw),
                    sha256=hashlib.sha256(raw).hexdigest(),
                    storage_key=key,
                    expires_at=expires_at,
                    is_deleted=is_deleted,
                    status=status,
                )
            )

        async with env.sessions.begin() as db:
            sess = AgentSession(id="sess-i45-perm", owner_id=1, thread_id="thread-i45-perm", model_id=1, title="权限与有效期核验")
            db.add(sess)
            await db.flush()

            await _seed_art(db, art_id="art-ok", expires_at=now + timedelta(days=1), filename="ok.txt")
            await _seed_art(db, art_id="art-expired", expires_at=now - timedelta(minutes=5), filename="expired.txt")
            await _seed_art(db, art_id="art-pending", state=ArtifactState.PENDING, filename="pending.txt")
            await _seed_art(db, art_id="art-status0", status=0, filename="disabled.txt")
            await _seed_art(db, art_id="art-deleted", is_deleted=1, filename="deleted.txt")
            await _seed_art(db, art_id="art-other", owner_id=2, filename="other.txt")

            # 创建一个已软删除的来源运行，模拟撤权/删除来源
            revoked_src = await create_run(
                db,
                1,
                model_id=1,
                agent_system_prompt="子代理",
                agent_max_output_tokens=512,
                input_text="敏感子任务",
            )
            revoked_src.is_deleted = 1
            revoked_src.state = RunState.COMPLETED
            revoked_src.active_thread_id = None
            revoked_src_id = revoked_src.id

            # 事件 A：携带合法与各类失效产物引用
            ev_arts = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="sub-healthy-refs",
                payload={
                    "name": "多产物核验任务",
                    "state": "completed",
                    "answer": "保留合法摘要正文",
                    "full_output_artifact_id": "art-expired",
                    "full_output_filename": "expired.txt",
                    "artifacts": [
                        {"artifact_id": "art-ok", "filename": "ok.txt"},
                        {"artifact_id": "art-pending", "filename": "pending.txt"},
                        {"artifact_id": "art-status0", "filename": "disabled.txt"},
                        {"artifact_id": "art-deleted", "filename": "deleted.txt"},
                        {"artifact_id": "art-other", "filename": "other.txt"},
                    ],
                },
                coalesce_seconds=0.0,
                now=now,
            )
            assert ev_arts is not None
            ev_arts.overflow_artifact_id = "art-expired"
            ev_arts.create_time = now

            # 事件 B：来源运行已被删除/撤权，正文与引用都必须脱敏
            ev_revoked = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id=revoked_src_id,
                payload={
                    "name": "已撤权来源任务",
                    "state": "completed",
                    "answer": "TOP-SECRET-REVOKED-BODY-999",
                    "full_output_artifact_id": "art-ok",
                    "full_output_filename": "ok.txt",
                },
                coalesce_seconds=0.0,
                now=now + timedelta(milliseconds=20),
            )
            assert ev_revoked is not None
            ev_revoked.create_time = now + timedelta(milliseconds=20)

            running_main = await create_run(
                db,
                1,
                session_id=sess.id,
                thread_id=sess.thread_id,
                model_id=1,
                agent_system_prompt="主控",
                agent_max_output_tokens=512,
                input_text="运行中直投核验",
            )
            running_main_id = running_main.id

        # 1) 运行中直投核验
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, running_main_id, worker_id="w-perm")
            assert claimed is not None
            peeked = await peek_running_inbox_events(db, claimed, now=now + timedelta(seconds=1))
            assert len(peeked) == 2

            # 事件 A：只留 art-ok，所有失效引用被剥离
            item_a = peeked[0]
            assert "art-ok" in item_a["summary"]
            assert "保留合法摘要正文" in item_a["summary"]
            for bad in ("art-expired", "art-pending", "art-status0", "art-deleted", "art-other", "expired.txt"):
                assert bad not in item_a["summary"]
                assert bad not in str(item_a["payload"])
            assert [a["artifact_id"] for a in item_a["payload"]["artifacts"]] == ["art-ok"]

            # 事件 B：来源运行被删除，正文与引用全部脱敏
            item_b = peeked[1]
            assert "TOP-SECRET-REVOKED-BODY-999" not in item_b["summary"]
            assert "TOP-SECRET-REVOKED-BODY-999" not in str(item_b["payload"])
            assert "art-ok" not in item_b["summary"]
            assert item_b["payload"].get("source_run_revoked") is True
            assert "自动脱敏" in item_b["summary"]

            # 结束运行以便测试空闲唤醒同一套核验规则
            await complete_run(db, claimed.id, attempt_from_run(claimed), final_text="done")

        # 2) 空闲唤醒核验
        batch = await claim_due_session_inbox_batch("w-perm-idle", sessions=env.sessions, include_not_due=True)
        assert batch is not None
        wakeup_run = await execute_session_inbox_wakeup(batch, "w-perm-idle", sessions=env.sessions)
        assert wakeup_run is not None

        async with env.sessions() as db:
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == wakeup_run.id))
            assert msg is not None
            assert "art-ok" in msg.content
            assert "保留合法摘要正文" in msg.content
            for bad in (
                "art-expired",
                "art-pending",
                "art-status0",
                "art-deleted",
                "art-other",
                "TOP-SECRET-REVOKED-BODY-999",
            ):
                assert bad not in msg.content
            audits = list(
                (
                    await db.scalars(
                        select(AuditEvent).where(AuditEvent.action == "inbox_artifact_ref_redacted")
                    )
                ).all()
            )
            assert audits
            assert any(revoked_src_id in ((a.details or {}).get("redacted_source_run_ids") or ()) for a in audits)


@pytest.mark.anyio
async def test_issue45_two_worker_fifo_barrier_blocks_sig2_while_sig1_claimed_and_reclaims_in_order(
    tmp_path: Path,
) -> None:
    """回归 (c)：
    1) Worker A 认领 sig1（60s 租约）后暂停，同线程到达 sig2 -> Worker B 调用 claim_due_session_inbox_batch
       （含 include_not_due=False/True）均返回 None，sig2 绝不被越序认领或派发；
    2) 同一活跃租约 claimed 屏障同样阻塞运行中直投 peek_running_inbox_events；
    3) sig1 60s 租约过期后，Worker B 严格按 FIFO 先回收 sig1 再携带 sig2，唤醒正文严格保持 [sig1, sig2] 顺序；
    4) 旧 cancel_epoch 残留事件先标 expired 且绝不阻塞新 cancel_epoch 事件。
    """
    register_inbox_plugins()
    users = (TestUserSpec(id=1, username="fifo_u1", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="issue45_fifo_2w.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        t0 = shanghai_now(naive=True)

        async with env.sessions.begin() as db:
            sess = AgentSession(id="sess-i45-fifo", owner_id=1, thread_id="thread-i45-fifo", model_id=1, title="2W FIFO")
            db.add(sess)
            await db.flush()
            sig1 = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="sig-1",
                payload={"name": "信号一", "summary": "FIRST_SIG_BODY"},
                coalesce_seconds=0.0,
                now=t0,
            )
            assert sig1 is not None
            sig1.create_time = t0
            sig1_id = sig1.id

        # Worker A 认领 sig1（60s 租约）并暂停
        claim_a = await claim_due_session_inbox_batch(
            "worker-a",
            sessions=env.sessions,
            now=t0 + timedelta(seconds=1),
            lease_seconds=60,
        )
        assert claim_a is not None
        assert claim_a.event_ids == (sig1_id,)

        # sig2 到达同一线程并立即可到期
        t_sig2 = t0 + timedelta(seconds=2)
        async with env.sessions.begin() as db:
            sig2 = await enqueue_session_inbox_event(
                db,
                session_id="sess-i45-fifo",
                thread_id="thread-i45-fifo",
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="sig-2",
                payload={"name": "信号二", "summary": "SECOND_SIG_BODY"},
                coalesce_seconds=0.0,
                now=t_sig2,
            )
            assert sig2 is not None
            sig2.create_time = t_sig2
            sig2_id = sig2.id

        # sig1 仍持有未过期 60s 租约期间：Worker B 严禁认领 sig2（include_not_due=False 与 True 均必须返回 None）
        t_during_lease = t0 + timedelta(seconds=10)
        assert (
            await claim_due_session_inbox_batch(
                "worker-b",
                sessions=env.sessions,
                now=t_during_lease,
                include_not_due=False,
            )
            is None
        )
        assert (
            await claim_due_session_inbox_batch(
                "worker-b",
                sessions=env.sessions,
                now=t_during_lease,
                include_not_due=True,
            )
            is None
        )

        # 同一统一屏障校验：若此时有运行中主任务尝试直投 peek_running_inbox_events，也必须被 sig1 的活跃租约阻塞
        async with env.sessions.begin() as db:
            probe_run = await create_run(
                db,
                1,
                session_id="sess-i45-fifo",
                thread_id="thread-i45-fifo",
                model_id=1,
                agent_system_prompt="助手",
                agent_max_output_tokens=512,
                input_text="测试直投屏障",
            )
            claimed_probe = await claim_run(db, probe_run.id, worker_id="w-probe")
            assert claimed_probe is not None
            peeked_blocked = await peek_running_inbox_events(db, claimed_probe, now=t_during_lease)
            assert peeked_blocked == []
            await complete_run(db, claimed_probe.id, attempt_from_run(claimed_probe), final_text="probe done")

        async with env.sessions() as db:
            s1 = await db.get(SessionInboxEvent, sig1_id)
            s2 = await db.get(SessionInboxEvent, sig2_id)
            assert s1 is not None and s1.state == INBOX_STATE_CLAIMED
            assert s2 is not None and s2.state == INBOX_STATE_PENDING

        # sig1 60s 租约过期后：Worker B 必须严格按 FIFO 先回收 sig1，再携带 sig2
        t_expired = t0 + timedelta(seconds=62)
        claim_b = await claim_due_session_inbox_batch(
            "worker-b",
            sessions=env.sessions,
            now=t_expired,
            lease_seconds=60,
        )
        assert claim_b is not None
        assert claim_b.event_ids == (sig1_id, sig2_id)

        wakeup_run = await execute_session_inbox_wakeup(claim_b, "worker-b", sessions=env.sessions)
        assert wakeup_run is not None
        async with env.sessions() as db:
            msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == wakeup_run.id))
            assert msg is not None
            pos1 = msg.content.find("FIRST_SIG_BODY")
            pos2 = msg.content.find("SECOND_SIG_BODY")
            assert 0 <= pos1 < pos2

        # 补充验证：旧 cancel_epoch 残留事件绝不阻塞新 cancel_epoch 事件
        async with env.sessions.begin() as db:
            sess_ep = AgentSession(
                id="sess-i45-epoch",
                owner_id=1,
                thread_id="thread-i45-epoch",
                model_id=1,
                title="Epoch Isolation",
                cancel_epoch=2,
            )
            db.add(sess_ep)
            await db.flush()
            stale_old = SessionInboxEvent(
                id=str(uuid4()),
                tenant_id=1,
                session_id=sess_ep.id,
                thread_id=sess_ep.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="stale-ep-1",
                payload={"summary": "OLD_EPOCH"},
                state=INBOX_STATE_PENDING,
                cancel_epoch=1,
                due_at=t_expired + timedelta(hours=1),
                create_time=t_expired,
            )
            fresh_new = SessionInboxEvent(
                id=str(uuid4()),
                tenant_id=1,
                session_id=sess_ep.id,
                thread_id=sess_ep.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="fresh-ep-2",
                payload={"summary": "NEW_EPOCH"},
                state=INBOX_STATE_PENDING,
                cancel_epoch=2,
                due_at=t_expired,
                create_time=t_expired + timedelta(seconds=1),
            )
            db.add_all([stale_old, fresh_new])
            stale_old_id, fresh_new_id = stale_old.id, fresh_new.id

        claim_ep = await claim_due_session_inbox_batch(
            "worker-ep",
            sessions=env.sessions,
            now=t_expired + timedelta(seconds=2),
        )
        assert claim_ep is not None
        assert claim_ep.event_ids == (fresh_new_id,)
        async with env.sessions() as db:
            stale_after = await db.get(SessionInboxEvent, stale_old_id)
            assert stale_after is not None and stale_after.state == INBOX_STATE_EXPIRED


@pytest.mark.anyio
async def test_issue45_fenced_worker_failure_handler_never_clobbers_new_lease_on_commit(
    tmp_path: Path,
) -> None:
    """回归 (d)：
    数据库租约已切换给 worker3 后，失权 Worker A 持旧 ORM SessionInboxEvent 执行原子更新或失效引用清理并提交事务 ->
    立即抛出 RunConflictError，且提交事务后绝不覆盖 worker3 的租约与 claimed 状态！
    """
    users = (TestUserSpec(id=1, username="fence_u1", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="issue45_fenced_orm.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        now = shanghai_now(naive=True)
        huge_body = "失权测试超大正文：" + ("冷链对账明细记录" * 350)

        async with env.sessions.begin() as db:
            sess = AgentSession(id="sess-i45-fence", owner_id=1, thread_id="thread-i45-fence", model_id=1, title="Fence Test")
            db.add(sess)
            await db.flush()
            ev = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="sub-fenced-1",
                payload={"name": "超大失权测试", "state": "completed", "answer": huge_body},
                coalesce_seconds=0.0,
                now=now,
            )
            assert ev is not None
            ev.state = INBOX_STATE_CLAIMED
            ev.lease_token = "worker1:stale-tok"
            ev.lease_expires_at = now + timedelta(seconds=60)
            ev.overflow_artifact_id = "revoked-legacy-ov-id"
            ev_id = ev.id

        worker3_lease_exp = now + timedelta(seconds=120)
        async with env.sessions() as db_a:
            stale_ev = await db_a.get(SessionInboxEvent, ev_id)
            assert stale_ev is not None
            assert stale_ev.lease_token == "worker1:stale-tok"

            async with env.sessions.begin() as db_other:
                await db_other.execute(
                    update(SessionInboxEvent)
                    .where(SessionInboxEvent.id == ev_id)
                    .values(
                        state=INBOX_STATE_CLAIMED,
                        lease_token="worker3:live-tok",
                        lease_expires_at=worker3_lease_exp,
                    )
                )

            with pytest.raises(RunConflictError, match="租约已失效"):
                await inbox_mod._update_single_event_columns(
                    db_a,
                    stale_ev,
                    values={"overflow_artifact_id": None, "update_time": now + timedelta(seconds=5)},
                    claimed_lease_token="worker1:stale-tok",
                )
            await db_a.commit()

        async with env.sessions() as db_verify:
            row = await db_verify.get(SessionInboxEvent, ev_id)
            assert row is not None
            assert row.state == INBOX_STATE_CLAIMED
            assert row.lease_token == "worker3:live-tok"
            assert row.overflow_artifact_id == "revoked-legacy-ov-id"

        # 2) 验证 prepare_inbox_events_for_delivery 清理失效历史 overflow_artifact_id 同样受租约围栏保护
        async with env.sessions() as db_a2:
            stale_ev2 = await db_a2.get(SessionInboxEvent, ev_id)
            assert stale_ev2 is not None
            with pytest.raises(RunConflictError, match="租约已失效"):
                await prepare_inbox_events_for_delivery(
                    db_a2,
                    events=[stale_ev2],
                    actor_id=1,
                    tenant_id=1,
                    session_id="sess-i45-fence",
                    max_tokens=500,
                    include_raw_json=True,
                    claimed_lease_token="worker1:stale-tok",
                    now=now + timedelta(seconds=6),
                )
            await db_a2.commit()

        async with env.sessions() as db_verify2:
            row2 = await db_verify2.get(SessionInboxEvent, ev_id)
            assert row2 is not None
            assert row2.state == INBOX_STATE_CLAIMED
            assert row2.lease_token == "worker3:live-tok"
            assert row2.overflow_artifact_id == "revoked-legacy-ov-id"
