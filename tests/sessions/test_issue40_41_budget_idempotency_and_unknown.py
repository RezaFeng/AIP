# -*- coding: utf-8 -*-
"""Issue #40（混合模型调用历史回执幂等与防重复计费）与 Issue #41（UNKNOWN 用量持久化、四桶守恒与迟到回执准确结清）回归及规模测试。"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.concurrency import (
    MAX_HOT_UNKNOWN_MODEL_OPS,
    ROOT_BUDGET_LEDGER_VERSION,
    RootUsageBudgetTracker,
)
from app.core.config import BaseConfig, get_config
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCallRole
from app.core.enums.run import RunExecutionMode
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin, AuditEvent
from app.models.base import Base
from app.models.session import AgentSession
from app.services.runtime.attempts import (
    ROOT_BUDGET_OP_AUDIT_ACTION,
    ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
    ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
    attempt_from_run,
    claim_run,
    initialize_root_budget,
    load_root_budget_tracker,
    mark_root_model_call_unknown,
    release_root_model_call,
    reserve_root_model_call,
    settle_root_model_usage,
    write_off_root_unknown_model_call,
)
from app.services.runtime.contracts import RunConflictError
from app.services.runtime.lifecycle import create_run
from app.services.sessions.delegation import register_delegation_plugins, transfer_pending_delivery_targets
from tests.support.v2 import create_test_sqlite_engine

_MAX_SERIALIZED_BYTES = 24 * 1024


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    return (
        parsed.set(database="postgres").render_as_string(hide_password=False),
        parsed.set(database=db_name).render_as_string(hide_password=False),
    )


def _op_audit_resource_id(root_id: str, op_id: str) -> tuple[str, str]:
    op_sha256 = hashlib.sha256(op_id.encode("utf-8")).hexdigest()
    return f"{root_id}:{op_sha256[:36]}", op_sha256


# ---------------------------------------------------------------------------
# Issue #40：混合模型调用历史回执幂等、区间集、压缩归档与 DB 精确去重
# ---------------------------------------------------------------------------


def test_issue40_repro_interleaved_primary_and_compaction_summary_400_calls_no_double_billing() -> None:
    """Issue #40 复现与根治：400 次主模型/摘要压缩交错调用（奇数 primary、偶数 compaction_summary），
    重放第 2 笔（及第 1/200/400 笔）历史回执必须保持 400 calls / 4000 tokens，绝不重复计费变成 401 / 4010。
    """
    tracker = RootUsageBudgetTracker(
        max_total_actions=1000,
        max_model_calls=1000,
        max_total_tokens=100_000,
    )
    run_id = "run-interleaved-40"
    attempt_token = "1:tokinterleaved40"

    for seq in range(1, 401):
        role = (
            ModelCallRole.PRIMARY.value
            if seq % 2 == 1
            else ModelCallRole.COMPACTION_SUMMARY.value
        )
        op_id = f"model:{role}:{run_id}:{attempt_token}:{seq}"
        ok, reason = tracker.reserve_model_call(
            op_id,
            calls=1,
            reserve_tokens=20,
            run_id=run_id,
            role=role,
        )
        assert (ok, reason) == (True, None)
        tracker.settle_model_usage(op_id, model_calls=1, total_tokens=10, role=role)

    assert tracker.settled_model_calls == 400
    assert tracker.settled_total_tokens == 4000
    assert tracker.recent_settled_ops == []
    assert tracker.settled_stream_watermarks[f"mc:model:{run_id}:{attempt_token}"] == 400
    assert tracker.settled_stream_watermarks[f"mt:model:{run_id}:{attempt_token}"] == 400
    # 兼容历史带角色键透明索引
    assert tracker.settled_stream_watermarks[f"mc:model:primary:{run_id}:{attempt_token}"] == 400

    # 重放第 2 笔（compaction_summary）及第 1、200、400 笔历史回执：严格幂等，零重复计费
    replay_ops = [
        (f"model:{ModelCallRole.COMPACTION_SUMMARY.value}:{run_id}:{attempt_token}:2", ModelCallRole.COMPACTION_SUMMARY.value),
        (f"model:{ModelCallRole.PRIMARY.value}:{run_id}:{attempt_token}:1", ModelCallRole.PRIMARY.value),
        (f"model:{ModelCallRole.COMPACTION_SUMMARY.value}:{run_id}:{attempt_token}:200", ModelCallRole.COMPACTION_SUMMARY.value),
        (f"model:{ModelCallRole.COMPACTION_SUMMARY.value}:{run_id}:{attempt_token}:400", ModelCallRole.COMPACTION_SUMMARY.value),
    ]
    for op_id, role in replay_ops:
        tracker.settle_model_usage(op_id, model_calls=1, total_tokens=10, role=role)

    assert tracker.settled_model_calls == 400
    assert tracker.settled_total_tokens == 4000
    assert tracker.settled_model_calls_by_role[ModelCallRole.PRIMARY.value] == 200
    assert tracker.settled_model_calls_by_role[ModelCallRole.COMPACTION_SUMMARY.value] == 200
    assert tracker.settled_tokens_by_role[ModelCallRole.PRIMARY.value] == 2000
    assert tracker.settled_tokens_by_role[ModelCallRole.COMPACTION_SUMMARY.value] == 2000

    # 全部 7 种已知角色（段数 >= 5）均归一化至同一尝试级流；段数 < 5 的短键不误剥离
    all_roles = ("primary", "compaction_summary", "subagent", "auxiliary", "retry", "summary", "compaction")
    tr_roles = RootUsageBudgetTracker(max_total_actions=100, max_model_calls=100, max_total_tokens=10_000)
    for idx, role in enumerate(all_roles, start=1):
        tr_roles.settle_model_usage(f"model:{role}:r-all:tokA:{idx}", model_calls=1, total_tokens=10, role=role)
    assert tr_roles.settled_stream_watermarks["mc:model:r-all:tokA"] == len(all_roles)
    assert tr_roles.recent_settled_ops == []
    # 段数 == 4（< 5）：model:primary:tokShort:1 保留原流键
    tr_roles.settle_model_usage("model:primary:tokShort:1", model_calls=1, total_tokens=10)
    assert "mc:model:primary:tokShort" in tr_roles.settled_stream_intervals

    # 往返反序列化后再次重放第 2 笔仍保持 400 / 4000
    restored = RootUsageBudgetTracker.from_dict(tracker.to_dict())
    restored.settle_model_usage(
        f"model:{ModelCallRole.COMPACTION_SUMMARY.value}:{run_id}:{attempt_token}:2",
        model_calls=1,
        total_tokens=10,
        role=ModelCallRole.COMPACTION_SUMMARY.value,
    )
    assert restored.settled_model_calls == 400
    assert restored.settled_total_tokens == 4000


def test_issue40_disjoint_interval_set_gaps_coalescing_and_v1_v2_v3_compat() -> None:
    """不相交合并区间集精确追踪缺号/UNKNOWN 空洞并自动折叠；兼容 v1/v2/v3 旧账本读取与缺明细审计标记。"""
    tracker = RootUsageBudgetTracker(max_total_actions=100, max_model_calls=200, max_total_tokens=100_000)
    run_id = "run-iv"
    tok = "1:tokiv"

    # 乱序带空洞结算：1, 3, 4, 5, 10..20（空洞为 2 与 6..9）
    for seq in (1, 5, 3, 4, *range(10, 21)):
        role = "primary" if seq % 2 == 1 else "compaction_summary"
        tracker.settle_model_usage(f"model:{role}:{run_id}:{tok}:{seq}", model_calls=1, total_tokens=10, role=role)

    stream_key = f"mc:model:{run_id}:{tok}"
    assert tracker.settled_stream_intervals[stream_key] == [(1, 1), (3, 5), (10, 20)]
    assert tracker.settled_stream_watermarks[stream_key] == 20
    assert tracker.recent_settled_ops == []
    # 空洞序号必须明确报告未结算
    assert tracker.is_model_calls_settled(f"model:compaction_summary:{run_id}:{tok}:2") is False
    assert tracker.is_model_calls_settled(f"model:primary:{run_id}:{tok}:7") is False
    # 区间内序号报告已结算
    assert tracker.is_model_calls_settled(f"model:primary:{run_id}:{tok}:15") is True
    # v4 滚动升级兼容：settled_stream_watermarks 严格仅输出连续 [1, W] 前缀整型水位线，离散空洞写入 settled_stream_gap_ranges
    raw_gapped = tracker.to_dict()
    assert raw_gapped["v"] == ROOT_BUDGET_LEDGER_VERSION == 4
    assert raw_gapped["settled_stream_watermarks"][stream_key] == 1
    assert raw_gapped["settled_stream_gap_ranges"][stream_key] == [[3, 5], [10, 20]]

    # 往返反序列化后区间集保持完全一致
    restored = RootUsageBudgetTracker.from_dict(raw_gapped)
    assert restored.settled_stream_intervals[stream_key] == [(1, 1), (3, 5), (10, 20)]
    assert restored.is_model_calls_settled(f"model:primary:{run_id}:{tok}:2") is False

    # 补齐 seq=2 -> 合并为 [(1, 5), (10, 20)]
    restored.settle_model_usage(f"model:compaction_summary:{run_id}:{tok}:2", model_calls=1, total_tokens=10)
    assert restored.settled_stream_intervals[stream_key] == [(1, 5), (10, 20)]
    raw_mid = restored.to_dict()
    assert raw_mid["settled_stream_watermarks"][stream_key] == 5
    assert raw_mid["settled_stream_gap_ranges"][stream_key] == [[10, 20]]

    # 补齐 seq=6..9 -> 自动折叠为单连续区间 [(1, 20)]，序列化紧凑单值 20 且移除 gap 键！
    for seq in (8, 6, 9, 7):
        restored.settle_model_usage(f"model:primary:{run_id}:{tok}:{seq}", model_calls=1, total_tokens=10)
    assert restored.settled_stream_intervals[stream_key] == [(1, 20)]
    raw_filled = restored.to_dict()
    assert raw_filled["settled_stream_watermarks"][stream_key] == 20
    assert stream_key not in raw_filled.get("settled_stream_gap_ranges", {})
    assert restored.settled_model_calls == 20
    assert restored.settled_total_tokens == 200

    # 兼容读取 v3 旧账本：旧单值水位线 10 跨越了仍在 unknown_model_ops 的 seq=2
    legacy_v3: dict[str, Any] = {
        "v": 3,
        "max_total_actions": 50,
        "max_model_calls": 50,
        "max_total_tokens": 10_000,
        "settled_model_calls": 9,
        "settled_total_tokens": 900,
        "unknown_model_ops": {
            "model:primary:r-v3:1:tokv3:2": {
                "calls": 1,
                "reserved_tokens": 100,
                "role": "primary",
                "disposition": "stream_interrupted_unknown",
            }
        },
        "settled_stream_watermarks": {
            "mc:model:primary:r-v3:1:tokv3": 10,
            "mt:model:primary:r-v3:1:tokv3": 10,
        },
    }
    tr_v3 = RootUsageBudgetTracker.from_dict(legacy_v3)
    assert tr_v3.settled_stream_intervals["mc:model:r-v3:1:tokv3"] == [(1, 1), (3, 10)]
    assert tr_v3.is_model_calls_settled("model:primary:r-v3:1:tokv3:2") is False
    assert tr_v3.is_model_calls_settled("model:primary:r-v3:1:tokv3:3") is True
    # 迟到回执结清 seq=2 后折叠为单值 10，再重放零双计
    tr_v3.settle_model_usage("model:primary:r-v3:1:tokv3:2", model_calls=1, total_tokens=45)
    assert tr_v3.unknown_model_ops == {}
    assert tr_v3.settled_model_calls == 10
    assert tr_v3.settled_total_tokens == 945
    assert tr_v3.to_dict()["settled_stream_watermarks"]["mc:model:r-v3:1:tokv3"] == 10
    tr_v3.settle_model_usage("model:primary:r-v3:1:tokv3:2", model_calls=1, total_tokens=45)
    assert tr_v3.settled_model_calls == 10
    assert tr_v3.settled_total_tokens == 945

    # 兼容读取历史 v1/v2 缺操作明细旧账本：生成持久可审计标记并启用 DB 回表保护
    legacy_v2_missing: dict[str, Any] = {
        "v": 2,
        "max_total_actions": 50,
        "settled_actions": 5,
        "settled_model_calls": 8,
        "settled_total_tokens": 4000,
        "settled_steps": 4,
    }
    tr_v2 = RootUsageBudgetTracker.from_dict(legacy_v2_missing)
    assert tr_v2.legacy_missing_op_details is True
    assert tr_v2.legacy_ledger_version == 2
    assert tr_v2.needs_db_dedup_fallback is True
    assert "legacy_v2_missing_model_call_details" in tr_v2.legacy_audit_markers
    assert "legacy_v2_missing_token_details" in tr_v2.legacy_audit_markers
    # 审计标记经 v4 往返序列化持久保留
    tr_v2_rt = RootUsageBudgetTracker.from_dict(tr_v2.to_dict())
    assert tr_v2_rt.legacy_missing_op_details is True
    assert tr_v2_rt.legacy_ledger_version == 2
    assert tr_v2_rt.legacy_audit_markers == tr_v2.legacy_audit_markers


@pytest.mark.anyio
async def test_issue40_over_64_streams_and_512_non_seq_eviction_db_audit_fallback_sqlite(
    tmp_path: Path,
) -> None:
    """超 64 条独立流（含 base64 归档与溢出）与超 512 项非顺序缓存淘汰后，
    通过 yp_audit_event 精确回执回表核验实现任意深度 100% 精确去重，且审计载荷严格脱敏。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue40-audit-fallback.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="i40-audit", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="Issue #40 DB 审计回表去重测试",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=5000,
                    root_max_model_calls=5000,
                    root_max_total_tokens=5_000_000,
                ),
            )
            root_id = root.id

        # 1) 写入第 1 笔非顺序 UUID 模型调用 + 1 笔被释放的 not_sent 非顺序调用 + 1 笔第 0 号顺序流调用
        first_non_seq_op = f"custom_model_op:{uuid4()}"
        released_non_seq_op = f"custom_released_op:{uuid4()}"
        first_stream_op = "model:primary:sub-stream-000:1:tok000:1"

        async with sessions.begin() as db:
            ok1, _, _ = await reserve_root_model_call(
                db, run_id=root_id, op_id=first_non_seq_op, calls=1, reserve_tokens=100
            )
            assert ok1 is True
            await settle_root_model_usage(
                db, run_id=root_id, op_id=first_non_seq_op, model_calls=1, total_tokens=42, role="primary"
            )
            ok_rel, _, _ = await reserve_root_model_call(
                db, run_id=root_id, op_id=released_non_seq_op, calls=1, reserve_tokens=50
            )
            assert ok_rel is True
            await release_root_model_call(db, run_id=root_id, op_id=released_non_seq_op)

            await settle_root_model_usage(
                db, run_id=root_id, op_id=first_stream_op, model_calls=1, total_tokens=30, role="primary"
            )

        # 2) 连续结算 560 笔非顺序 UUID 调用（挤爆 512 FIFO 环缓冲）+ 140 条独立顺序流（挤爆 64 热流 + 128 base64 归档）
        async with sessions.begin() as db:
            for i in range(560):
                op = f"custom_bulk_op:{i}:{uuid4().hex[:8]}"
                await settle_root_model_usage(
                    db, run_id=root_id, op_id=op, model_calls=1, total_tokens=10, role="auxiliary"
                )
            for s in range(1, 141):
                op = f"model:subagent:sub-stream-{s:03d}:1:tok{s:03d}:1"
                await settle_root_model_usage(
                    db, run_id=root_id, op_id=op, model_calls=1, total_tokens=10, role="subagent"
                )

        expected_calls = 1 + 1 + 560 + 140
        expected_tokens = 42 + 30 + 560 * 10 + 140 * 10

        async with sessions() as db:
            mid = await load_root_budget_tracker(db, run_id=root_id)
            assert mid is not None
            assert mid.settled_model_calls == expected_calls
            assert mid.settled_total_tokens == expected_tokens
            assert mid.evicted_settled_ops_count > 0
            assert mid.needs_db_dedup_fallback is True
            payload = mid.to_dict()
            assert "archived_stream_watermarks_b64" in payload
            assert len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) < _MAX_SERIALIZED_BYTES

            # 校验 yp_audit_event 精确落盘与脱敏约束
            res_id_1, sha_1 = _op_audit_resource_id(root_id, first_non_seq_op)
            ev1 = await db.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                    AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    AuditEvent.resource_id == res_id_1,
                )
            )
            assert ev1 is not None
            assert ev1.subject_hash == sha_1
            assert isinstance(ev1.details, dict)
            assert ev1.details["outcome"] == "settled"
            assert ev1.details["model_calls"] == 1
            assert ev1.details["total_tokens"] == 42
            for forbidden_key in ("prompt", "messages", "content", "output", "api_key", "token"):
                assert forbidden_key not in ev1.details

            res_id_rel, _ = _op_audit_resource_id(root_id, released_non_seq_op)
            ev_rel = await db.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                    AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    AuditEvent.resource_id == res_id_rel,
                )
            )
            assert ev_rel is not None and isinstance(ev_rel.details, dict)
            assert ev_rel.details["outcome"] == "released"

        # 3) 重放已被热缓存彻底淘汰的 first_non_seq_op、first_stream_op 与 released_non_seq_op：必须 100% 精确去重！
        async with sessions.begin() as db:
            await settle_root_model_usage(
                db, run_id=root_id, op_id=first_non_seq_op, model_calls=1, total_tokens=42, role="primary"
            )
            await settle_root_model_usage(
                db, run_id=root_id, op_id=first_stream_op, model_calls=1, total_tokens=30, role="primary"
            )
            await settle_root_model_usage(
                db, run_id=root_id, op_id=released_non_seq_op, model_calls=1, total_tokens=50, role="primary"
            )
            # 对已淘汰且已结算的 op 再次尝试 reserve_root_model_call 也必须幂等不占新额
            ok_re, _, tr_re = await reserve_root_model_call(
                db, run_id=root_id, op_id=first_non_seq_op, calls=1, reserve_tokens=100
            )
            assert ok_re is True
            assert tr_re is not None and tr_re.in_flight_reserved_tokens == 0

        async with sessions() as db:
            after = await load_root_budget_tracker(db, run_id=root_id)
            assert after is not None
            assert after.settled_model_calls == expected_calls
            assert after.settled_total_tokens == expected_tokens
            assert after.in_flight_model_ops == {}
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# Issue #41：UNKNOWN 用量持久化、四桶独立守恒、显式背压/核销与迟到回执结清
# ---------------------------------------------------------------------------


def test_issue41_repro_257_unknown_model_ops_never_auto_settle_and_late_receipt_reconciles() -> None:
    """Issue #41 复现与根治：257 笔 UNKNOWN（每笔预留 100 Token）必须全部保留在 unknown_model_ops 且 settled == 0；
    随后第 1 笔收到 30 Token 真实迟到回执时，settled == 30、释放 70 Token、其余 256 笔仍保持 UNKNOWN 25,600 Token，重复回执零变化。
    """
    assert not hasattr(RootUsageBudgetTracker, "_compact_overflow_unknown_model_ops")

    tracker = RootUsageBudgetTracker(
        max_total_actions=1000,
        max_model_calls=1000,
        max_total_tokens=100_000,
    )
    run_id = "run-unknown-41"
    attempt_token = "1:tokunknown41"

    for seq in range(1, 258):
        op_id = f"model:primary:{run_id}:{attempt_token}:{seq}"
        ok, reason = tracker.reserve_model_call(
            op_id,
            calls=1,
            reserve_tokens=100,
            run_id=run_id,
            role=ModelCallRole.PRIMARY.value,
        )
        assert (ok, reason) == (True, None)
        tracker.mark_model_call_unknown(
            op_id,
            calls=1,
            estimated_tokens=100,
            run_id=run_id,
            role=ModelCallRole.PRIMARY.value,
            disposition="stream_interrupted_unknown",
        )

    assert len(tracker.unknown_model_ops) == MAX_HOT_UNKNOWN_MODEL_OPS == 64
    assert tracker.spilled_unknown_model_ops_count == 257 - MAX_HOT_UNKNOWN_MODEL_OPS
    assert tracker.unknown_model_ops_count == 257
    assert tracker.settled_model_calls == 0
    assert tracker.settled_total_tokens == 0
    assert tracker.unknown_model_calls == 257
    assert tracker.unknown_model_tokens == 25_700
    assert tracker.written_off_model_calls == 0
    assert tracker.written_off_total_tokens == 0
    assert tracker.committed_and_reserved_tokens == 25_700

    # 脱敏审计视图保留最近 64 条热 UNKNOWN，必须包含 role / disposition / run_id / updated_at
    audit_view = tracker.unknown_model_ops_audit_view
    assert len(audit_view) == MAX_HOT_UNKNOWN_MODEL_OPS
    assert audit_view[0]["role"] == ModelCallRole.PRIMARY.value
    assert audit_view[0]["disposition"] == "stream_interrupted_unknown"
    assert audit_view[0]["run_id"] == run_id
    assert isinstance(audit_view[0]["updated_at"], str) and len(audit_view[0]["updated_at"]) >= 19

    # 往返序列化 257 笔 UNKNOWN 绝不发生静默溢转 settled，且热 map 封顶 64 + 冷标量守恒
    restored = RootUsageBudgetTracker.from_dict(tracker.to_dict())
    assert len(restored.unknown_model_ops) == MAX_HOT_UNKNOWN_MODEL_OPS
    assert restored.spilled_unknown_model_ops_count == 257 - MAX_HOT_UNKNOWN_MODEL_OPS
    assert restored.unknown_model_ops_count == 257
    assert restored.settled_model_calls == 0
    assert restored.settled_total_tokens == 0

    # 第 1 笔（已溢出至冷态）收到真实回执 30 Token -> 经冷明细还原后 settled=30，释放 70 Token，其余 256 笔仍为 UNKNOWN (25,600)
    first_op = f"model:primary:{run_id}:{attempt_token}:1"
    assert restored.rehydrate_spilled_unknown_model_op(
        first_op,
        calls=1,
        reserved_tokens=100,
        role=ModelCallRole.PRIMARY.value,
        run_id=run_id,
    ) is True
    restored.settle_model_usage(first_op, model_calls=1, total_tokens=30, role=ModelCallRole.PRIMARY.value)
    assert restored.settled_model_calls == 1
    assert restored.settled_total_tokens == 30
    assert len(restored.unknown_model_ops) == MAX_HOT_UNKNOWN_MODEL_OPS
    assert restored.spilled_unknown_model_ops_count == 256 - MAX_HOT_UNKNOWN_MODEL_OPS
    assert restored.unknown_model_ops_count == 256
    assert restored.unknown_model_calls == 256
    assert restored.unknown_model_tokens == 25_600
    assert restored.committed_and_reserved_tokens == 25_630
    assert restored.remaining_tokens == 100_000 - 25_630

    # 重复送达第 1 笔回执：严格幂等，零变化（且不得再次 rehydrate）
    assert restored.rehydrate_spilled_unknown_model_op(
        first_op,
        calls=1,
        reserved_tokens=100,
        role=ModelCallRole.PRIMARY.value,
        run_id=run_id,
    ) is False
    restored.settle_model_usage(first_op, model_calls=1, total_tokens=30, role=ModelCallRole.PRIMARY.value)
    assert restored.settled_model_calls == 1
    assert restored.settled_total_tokens == 30
    assert restored.unknown_model_ops_count == 256
    assert restored.unknown_model_calls == 256
    assert restored.unknown_model_tokens == 25_600


@pytest.mark.anyio
async def test_issue41_four_bucket_conservation_explicit_backpressure_and_write_off_sqlite(
    tmp_path: Path,
) -> None:
    """验证四桶独立守恒（settled / in_flight_reserved / unknown / written_off）、
    可选 max_pending_unknown_model_ops 显式背压，以及 DB 层 write_off_root_unknown_model_call 审计落盘与幂等。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue41-four-buckets.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="i41-buckets", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="四桶独立核算与背压核销测试",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=100,
                    root_max_model_calls=20,
                    root_max_total_tokens=1000,
                ),
            )
            await initialize_root_budget(
                db,
                root.id,
                max_total_actions=100,
                max_model_calls=20,
                max_total_tokens=1000,
                max_pending_unknown_model_ops=2,
            )
            root_id = root.id

        # 构造四桶并存状态：
        # op1 -> settled (calls=1, tokens=120)
        # op2 -> in_flight_reserved (calls=1, tokens=150)
        # op3, op4 -> unknown (各 calls=1, tokens=100 -> 触达 max_pending_unknown_model_ops=2)
        async with sessions.begin() as db:
            for seq, tok in ((1, 200), (2, 150), (3, 100), (4, 100)):
                ok, reason, _ = await reserve_root_model_call(
                    db,
                    run_id=root_id,
                    op_id=f"model:primary:{root_id}:1:tok:{seq}",
                    calls=1,
                    reserve_tokens=tok,
                )
                assert (ok, reason) == (True, None)
            await settle_root_model_usage(
                db,
                run_id=root_id,
                op_id=f"model:primary:{root_id}:1:tok:1",
                model_calls=1,
                total_tokens=120,
            )
            await mark_root_model_call_unknown(
                db,
                run_id=root_id,
                op_id=f"model:primary:{root_id}:1:tok:3",
                calls=1,
                estimated_tokens=100,
            )
            await mark_root_model_call_unknown(
                db,
                run_id=root_id,
                op_id=f"model:primary:{root_id}:1:tok:4",
                calls=1,
                estimated_tokens=100,
            )

            # 达到 max_pending_unknown_model_ops=2 显式背压 -> 拒绝新预留，且绝不静默转 settled
            ok_bp, reason_bp, tr_bp = await reserve_root_model_call(
                db,
                run_id=root_id,
                op_id=f"model:primary:{root_id}:1:tok:5",
                calls=1,
                reserve_tokens=50,
            )
            assert ok_bp is False
            assert reason_bp == "root_unknown_model_ops_backpressure_exceeded"
            assert tr_bp is not None
            assert tr_bp.settled_model_calls == 1
            assert tr_bp.settled_total_tokens == 120
            assert tr_bp.unknown_model_calls == 2
            assert tr_bp.unknown_model_tokens == 200

            # 显式核销 op3（估算核销 60 Token，释放 40 Token）-> 仅进入 written_off_*，绝不污染 settled_*！
            op3 = f"model:primary:{root_id}:1:tok:3"
            wo_ok, tr_wo = await write_off_root_unknown_model_call(
                db,
                run_id=root_id,
                op_id=op3,
                calls=1,
                tokens=60,
                reason="provider_billing_unavailable",
                actor_id=1,
            )
            assert wo_ok is True
            assert tr_wo is not None
            assert tr_wo.budget_buckets == {
                "settled": {"calls": 1, "tokens": 120},
                "in_flight_reserved": {"calls": 1, "tokens": 150},
                "unknown": {"calls": 1, "tokens": 100},
                "written_off": {"calls": 1, "tokens": 60},
            }
            assert tr_wo.committed_and_reserved_model_calls == 4
            assert tr_wo.committed_and_reserved_tokens == 430
            assert tr_wo.remaining_tokens == 1000 - 430

            # 重复核销 op3 严格幂等返回 False；对已核销 op3 送达迟到回执也绝不双计入 settled_*
            wo_dup, _ = await write_off_root_unknown_model_call(db, run_id=root_id, op_id=op3, calls=1, tokens=60)
            assert wo_dup is False
            await settle_root_model_usage(db, run_id=root_id, op_id=op3, model_calls=1, total_tokens=90)

            # 核销后 UNKNOWN 降为 1 < 2，背压自动解除，op5 可以正常预留
            ok_unblocked, reason_unblocked, _ = await reserve_root_model_call(
                db,
                run_id=root_id,
                op_id=f"model:primary:{root_id}:1:tok:5",
                calls=1,
                reserve_tokens=50,
            )
            assert (ok_unblocked, reason_unblocked) == (True, None)

        async with sessions() as db:
            final_tr = await load_root_budget_tracker(db, run_id=root_id)
            assert final_tr is not None
            assert final_tr.settled_model_calls == 1
            assert final_tr.settled_total_tokens == 120
            assert final_tr.written_off_model_calls == 1
            assert final_tr.written_off_total_tokens == 60
            assert final_tr.unknown_model_calls == 1
            assert final_tr.unknown_model_tokens == 100
            assert final_tr.in_flight_reserved_model_calls == 2
            assert final_tr.in_flight_reserved_tokens == 200
            assert final_tr.committed_and_reserved_tokens == 480

            res_id_wo, sha_wo = _op_audit_resource_id(root_id, op3)
            ev_wo = await db.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                    AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    AuditEvent.resource_id == res_id_wo,
                )
            )
            assert ev_wo is not None and ev_wo.subject_hash == sha_wo
            assert isinstance(ev_wo.details, dict)
            assert ev_wo.details["outcome"] == "written_off"
            assert ev_wo.details["written_off_calls"] == 1
            assert ev_wo.details["written_off_tokens"] == 60
            assert ev_wo.details["reason"] == "provider_billing_unavailable"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue41_late_real_receipt_across_attempt_takeover_and_subtree_handoff_sqlite(
    tmp_path: Path,
) -> None:
    """跨 Attempt 接管与子树转交后：
    1) 失权旧 Attempt 尝试预留新 op_id 必须继续被 RunConflictError 拒绝；
    2) 失权旧 Attempt 对当前仍在 unknown_model_ops 的既有 op_id 递交真实回执（30 Token）必须精准结清一次并释放 70 Token；
    3) 重复递交或伪造未预留 op_id 必须零变化。
    """
    register_delegation_plugins()
    engine = create_test_sqlite_engine(tmp_path / "issue41-late-takeover-handoff.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="i41-handoff", password="x", role=UserRole.ADMIN))
            sess_a = AgentSession(id="i41-sess-a", owner_id=1, thread_id="i41-th-a", title="旧根A", cancel_epoch=0)
            sess_b = AgentSession(id="i41-sess-b", owner_id=1, thread_id="i41-th-b", title="新根B", cancel_epoch=0)
            db.add_all([sess_a, sess_b])
            await db.flush()

            root_a = await create_run(
                db,
                1,
                session_id=sess_a.id,
                thread_id=sess_a.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="旧根A",
                run_settings=RunRuntimeSettings(root_max_total_actions=50, root_max_model_calls=500, root_max_total_tokens=100_000),
            )
            root_b = await create_run(
                db,
                1,
                session_id=sess_b.id,
                thread_id=sess_b.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="新根B",
                run_settings=RunRuntimeSettings(root_max_total_actions=50, root_max_model_calls=500, root_max_total_tokens=100_000),
            )
            await initialize_root_budget(db, root_a.id, max_pending_unknown_model_ops=512)
            await initialize_root_budget(db, root_b.id, max_pending_unknown_model_ops=512)
            child = await create_run(
                db,
                1,
                session_id=sess_a.id,
                parent_run_id=root_a.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="转交子任务",
            )
            claimed1 = await claim_run(db, child.id, worker_id="w-old")
            attempt1 = attempt_from_run(claimed1)

            # 旧 Worker (Attempt 1) 产生 257 笔 UNKNOWN（每笔 100 Token）
            op_first = f"model:subagent:{child.id}:{attempt1.token}:1"
            for seq in range(1, 258):
                op_id = f"model:subagent:{child.id}:{attempt1.token}:{seq}"
                ok, _, _ = await reserve_root_model_call(
                    db, run_id=child.id, op_id=op_id, calls=1, reserve_tokens=100, role="subagent", attempt=attempt1
                )
                assert ok is True
                await mark_root_model_call_unknown(
                    db, run_id=child.id, op_id=op_id, calls=1, estimated_tokens=100, role="subagent", attempt=attempt1
                )

            # 新 Worker (Attempt 2) 接管 child，并将子树从 root_a 转交至 root_b
            claimed1.lease_epoch = attempt1.epoch + 1
            claimed1.lease_token = f"{claimed1.lease_epoch}:newtokenb"
            claimed1.worker_id = "w-new"
            await db.flush()

            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=root_a.id,
                target_session_id=sess_b.id,
                target_thread_id=sess_b.thread_id,
                target_run_id=root_b.id,
            )
            assert moved == 1
            root_a_id, root_b_id, child_id = root_a.id, root_b.id, child.id

        # 1) 旧 Attempt 1 尝试预留新 op_id -> 必须继续抛出 RunConflictError 围栏拦截
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await reserve_root_model_call(
                    db,
                    run_id=child_id,
                    op_id=f"model:subagent:{child_id}:{attempt1.token}:999",
                    calls=1,
                    reserve_tokens=100,
                    attempt=attempt1,
                )

        # 2) 旧 Attempt 1 对已迁移到 root_b 的既有 UNKNOWN op_first 送达 30 Token 真实回执 -> 精准结清一次！
        async with sessions.begin() as db:
            await settle_root_model_usage(
                db,
                run_id=child_id,
                op_id=op_first,
                model_calls=1,
                total_tokens=30,
                role="subagent",
                attempt=attempt1,
            )
            # 重复回执 + 伪造未预留旧 op 均零变化
            await settle_root_model_usage(
                db,
                run_id=child_id,
                op_id=op_first,
                model_calls=1,
                total_tokens=30,
                role="subagent",
                attempt=attempt1,
            )
            await settle_root_model_usage(
                db,
                run_id=child_id,
                op_id=f"model:subagent:{child_id}:{attempt1.token}:888",
                model_calls=1,
                total_tokens=500,
                role="subagent",
                attempt=attempt1,
            )

        async with sessions() as db:
            tr_a = await load_root_budget_tracker(db, run_id=root_a_id)
            tr_b = await load_root_budget_tracker(db, run_id=root_b_id)
            assert tr_a is not None and tr_b is not None
            assert tr_a.unknown_model_ops == {}
            assert tr_a.spilled_unknown_model_ops_count == 0
            assert tr_a.unknown_model_ops_count == 0
            assert tr_a.settled_total_tokens == 0
            assert tr_b.settled_model_calls == 1
            assert tr_b.settled_total_tokens == 30
            assert len(tr_b.unknown_model_ops) == MAX_HOT_UNKNOWN_MODEL_OPS
            assert tr_b.unknown_model_ops_count == 256
            assert tr_b.unknown_model_calls == 256
            assert tr_b.unknown_model_tokens == 25_600
            assert tr_b.committed_and_reserved_tokens == 25_630
    finally:
        await engine.dispose()


def test_issue40_v4_rolling_upgrade_compat_with_4c0f5b42_v3_parser_and_gap_coalescing() -> None:
    """Batch 3 #40 滚动升级兼容回归：
    1) v4 账本存在 seq=2 空洞（1 与 3 已结清）及仅 seq=3 已结清（缺 seq=1）两条流时，
       `settled_stream_watermarks` 严格只输出 int（连续 [1, W] 前缀），空洞区间独立写入 `settled_stream_gap_ranges`；
    2) 用 commit `4c0f5b42` 的精确 v3 `int(v)` 水位解析逻辑反序列化 v4 账本 -> 零 TypeError 且不误判空洞已结清；
    3) v4 重载精确去重 1 与 3、放行 2；补齐 seq=2 后自动合并进整型水位线 3 并清除 gap 键；
    4) v4 兼容读取过渡期 list 编码水位线。
    """
    tracker = RootUsageBudgetTracker(max_total_actions=100, max_model_calls=100, max_total_tokens=100_000)
    run_id = "run-roll-v4"
    tok_gap2 = "1:tokgap2"
    tok_no1 = "1:tokno1"
    k_gap2_mc = f"mc:model:{run_id}:{tok_gap2}"
    k_gap2_mt = f"mt:model:{run_id}:{tok_gap2}"
    k_no1_mc = f"mc:model:{run_id}:{tok_no1}"
    k_no1_mt = f"mt:model:{run_id}:{tok_no1}"

    # 流 1：seq 1 与 seq 3 已结算，seq 2 为 UNKNOWN/空洞
    tracker.settle_model_usage(f"model:primary:{run_id}:{tok_gap2}:1", model_calls=1, total_tokens=10, role="primary")
    tracker.mark_model_call_unknown(
        f"model:compaction_summary:{run_id}:{tok_gap2}:2", calls=1, estimated_tokens=100, run_id=run_id, role="compaction_summary"
    )
    tracker.settle_model_usage(f"model:primary:{run_id}:{tok_gap2}:3", model_calls=1, total_tokens=10, role="primary")

    # 流 2：seq 1 缺失，仅 seq 3 已结算
    tracker.settle_model_usage(f"model:primary:{run_id}:{tok_no1}:3", model_calls=1, total_tokens=10, role="primary")

    payload = tracker.to_dict()
    assert payload["v"] == ROOT_BUDGET_LEDGER_VERSION == 4
    wm_map = payload["settled_stream_watermarks"]
    gap_map = payload["settled_stream_gap_ranges"]

    # 严格不变量：settled_stream_watermarks 的所有值均为 strictly int >= 1
    assert wm_map
    for k, v in wm_map.items():
        assert isinstance(k, str)
        assert isinstance(v, int) and not isinstance(v, bool) and v >= 1
    assert wm_map[k_gap2_mc] == 1
    assert wm_map[k_gap2_mt] == 1
    assert k_no1_mc not in wm_map
    assert k_no1_mt not in wm_map
    assert gap_map[k_gap2_mc] == [[3, 3]]
    assert gap_map[k_gap2_mt] == [[3, 3]]
    assert gap_map[k_no1_mc] == [[3, 3]]
    assert gap_map[k_no1_mt] == [[3, 3]]

    # 使用 commit 4c0f5b42 的精确 v3 反序列化表达式校验前向兼容（零 TypeError）
    watermarks_raw = payload.get("settled_stream_watermarks")
    v3_parsed_watermarks = (
        {str(k): max(0, int(v)) for k, v in watermarks_raw.items() if isinstance(k, str) and int(v) > 0}
        if isinstance(watermarks_raw, dict)
        else {}
    )
    assert v3_parsed_watermarks == {k_gap2_mc: 1, k_gap2_mt: 1}
    # v3 视图下 seq=1 已在水位线内，seq=2（空洞）绝不会被误标已结算
    assert 1 <= v3_parsed_watermarks[k_gap2_mc]
    assert not (2 <= v3_parsed_watermarks[k_gap2_mc])

    # v4 重载：精确去重 1 与 3，接受 2
    reloaded = RootUsageBudgetTracker.from_dict(payload)
    assert reloaded.is_model_calls_settled(f"model:primary:{run_id}:{tok_gap2}:1") is True
    assert reloaded.is_model_calls_settled(f"model:compaction_summary:{run_id}:{tok_gap2}:2") is False
    assert reloaded.is_model_calls_settled(f"model:primary:{run_id}:{tok_gap2}:3") is True
    assert reloaded.is_model_calls_settled(f"model:primary:{run_id}:{tok_no1}:1") is False
    assert reloaded.is_model_calls_settled(f"model:primary:{run_id}:{tok_no1}:3") is True

    # 重放 1 和 3 零双计
    reloaded.settle_model_usage(f"model:primary:{run_id}:{tok_gap2}:1", model_calls=1, total_tokens=10, role="primary")
    reloaded.settle_model_usage(f"model:primary:{run_id}:{tok_gap2}:3", model_calls=1, total_tokens=10, role="primary")
    assert reloaded.settled_model_calls == 3
    assert reloaded.settled_total_tokens == 30

    # 结清 seq=2 -> 自动合并 [1, 3] 至整型水位线 3 并从 settled_stream_gap_ranges 移除 k_gap2_*
    reloaded.settle_model_usage(
        f"model:compaction_summary:{run_id}:{tok_gap2}:2", model_calls=1, total_tokens=25, role="compaction_summary"
    )
    assert reloaded.settled_model_calls == 4
    assert reloaded.settled_total_tokens == 55
    merged_payload = reloaded.to_dict()
    assert merged_payload["settled_stream_watermarks"][k_gap2_mc] == 3
    assert merged_payload["settled_stream_watermarks"][k_gap2_mt] == 3
    assert k_gap2_mc not in merged_payload.get("settled_stream_gap_ranges", {})
    assert k_gap2_mt not in merged_payload.get("settled_stream_gap_ranges", {})

    # 过渡期兼容：v4 from_dict 仍可无损读取曾写出的 list 编码水位线并标准化为 v4 输出
    transient_list_payload: dict[str, Any] = {
        "v": 4,
        "max_total_actions": 100,
        "settled_model_calls": 2,
        "settled_total_tokens": 20,
        "settled_stream_watermarks": {
            k_gap2_mc: [[1, 1], [3, 3]],
            k_gap2_mt: [[1, 1], [3, 3]],
        },
    }
    tr_transient = RootUsageBudgetTracker.from_dict(transient_list_payload)
    assert tr_transient.is_model_calls_settled(f"model:primary:{run_id}:{tok_gap2}:1") is True
    assert tr_transient.is_model_calls_settled(f"model:primary:{run_id}:{tok_gap2}:2") is False
    assert tr_transient.is_model_calls_settled(f"model:primary:{run_id}:{tok_gap2}:3") is True
    normalized = tr_transient.to_dict()
    assert normalized["settled_stream_watermarks"][k_gap2_mc] == 1
    assert normalized["settled_stream_gap_ranges"][k_gap2_mc] == [[3, 3]]


@pytest.mark.anyio
async def test_issue41_1000_unknown_ops_bounded_hot_json_and_db_cold_rehydration_sqlite(
    tmp_path: Path,
) -> None:
    """Batch 3 #41 规模与冷热分层验证：
    1) 1,000 笔 UNKNOWN（每笔 100 Token）全流程落盘 -> settled_total_tokens == 0，
       紧凑 JSON 体积严格 < 25,000 字节（热 map 封顶 64 + 936 溢出至 O(1) 标量 + yp_audit_event 冷明细）；
    2) 对已溢出至冷表的第 1 笔 op 送达 30 Token 迟到回执 -> 从 yp_audit_event 无损还原，
       settled_total_tokens == 30、unknown_model_tokens == 99,900、unknown_model_ops_count == 999，
       再次重放第 1 笔严格幂等零变化；
    3) 对已溢出至冷表的第 2 笔 op 执行显式核销（40 Token）-> 仅进 written_off_*，不污染 settled_*，重放幂等。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue41-1000-unknown-cold.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="i41-1000", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="1000 UNKNOWN 冷热分层测试",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=5000,
                    root_max_model_calls=2000,
                    root_max_total_tokens=500_000,
                ),
            )
            await initialize_root_budget(
                db,
                root.id,
                max_total_actions=5000,
                max_model_calls=2000,
                max_total_tokens=500_000,
                max_pending_unknown_model_ops=2000,
            )
            root_id = root.id

        async with sessions.begin() as db:
            for seq in range(1, 1001):
                op_id = f"model:primary:{root_id}:1:tok1k:{seq}"
                ok, reason, _ = await reserve_root_model_call(
                    db,
                    run_id=root_id,
                    op_id=op_id,
                    calls=1,
                    reserve_tokens=100,
                    role=ModelCallRole.PRIMARY.value,
                )
                assert (ok, reason) == (True, None)
                await mark_root_model_call_unknown(
                    db,
                    run_id=root_id,
                    op_id=op_id,
                    calls=1,
                    estimated_tokens=100,
                    role=ModelCallRole.PRIMARY.value,
                )

        async with sessions() as db:
            mid = await load_root_budget_tracker(db, run_id=root_id)
            assert mid is not None
            assert mid.settled_model_calls == 0
            assert mid.settled_total_tokens == 0
            assert len(mid.unknown_model_ops) == MAX_HOT_UNKNOWN_MODEL_OPS == 64
            assert mid.spilled_unknown_model_ops_count == 936
            assert mid.unknown_model_ops_count == 1000
            assert mid.unknown_model_calls == 1000
            assert mid.unknown_model_tokens == 100_000
            assert mid.remaining_model_calls == 1000
            assert mid.remaining_tokens == 400_000

            compact_json = json.dumps(mid.to_dict(), separators=(",", ":"), ensure_ascii=False)
            assert len(compact_json.encode("utf-8")) < 25_000, f"1000 UNKNOWN JSON too large: {len(compact_json)} bytes"

            # 校验第 1 笔冷明细已持久化至 yp_audit_event (action='root_budget_op_unknown') 且严格脱敏
            op1 = f"model:primary:{root_id}:1:tok1k:1"
            assert op1 not in mid.unknown_model_ops
            res_id_1, sha_1 = _op_audit_resource_id(root_id, op1)
            unk_ev1 = await db.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                    AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    AuditEvent.resource_id == res_id_1,
                )
            )
            assert unk_ev1 is not None and unk_ev1.subject_hash == sha_1
            assert isinstance(unk_ev1.details, dict)
            assert unk_ev1.details["op_id"] == op1
            assert unk_ev1.details["calls"] == 1
            assert unk_ev1.details["reserved_tokens"] == 100
            assert unk_ev1.details["role"] == ModelCallRole.PRIMARY.value
            for forbidden_key in ("prompt", "messages", "content", "output", "api_key", "token"):
                assert forbidden_key not in unk_ev1.details

        # 迟到回执：已溢出冷表的 op #1 实际仅消耗 30 Token -> 结算 30，退还 70，余 999 UNKNOWN (99,900)
        op1 = f"model:primary:{root_id}:1:tok1k:1"
        async with sessions.begin() as db:
            await settle_root_model_usage(
                db,
                run_id=root_id,
                op_id=op1,
                model_calls=1,
                total_tokens=30,
                role=ModelCallRole.PRIMARY.value,
            )

        async with sessions() as db:
            after_settle = await load_root_budget_tracker(db, run_id=root_id)
            assert after_settle is not None
            assert after_settle.settled_model_calls == 1
            assert after_settle.settled_total_tokens == 30
            assert after_settle.unknown_model_ops_count == 999
            assert after_settle.unknown_model_calls == 999
            assert after_settle.unknown_model_tokens == 99_900
            assert after_settle.spilled_unknown_model_ops_count == 935
            assert after_settle.committed_and_reserved_tokens == 99_930
            assert after_settle.remaining_tokens == 500_000 - 99_930

        # 重放 op #1 迟到回执 -> 严格幂等零变化
        async with sessions.begin() as db:
            await settle_root_model_usage(
                db,
                run_id=root_id,
                op_id=op1,
                model_calls=1,
                total_tokens=30,
                role=ModelCallRole.PRIMARY.value,
            )

        async with sessions() as db:
            after_replay = await load_root_budget_tracker(db, run_id=root_id)
            assert after_replay is not None
            assert after_replay.settled_model_calls == 1
            assert after_replay.settled_total_tokens == 30
            assert after_replay.unknown_model_ops_count == 999
            assert after_replay.unknown_model_tokens == 99_900
            assert after_replay.spilled_unknown_model_ops_count == 935

        # 显式核销冷表 op #2（40 Token）-> 仅进入 written_off_*，重放与迟到回执均幂等
        op2 = f"model:primary:{root_id}:1:tok1k:2"
        async with sessions.begin() as db:
            wo_ok, _ = await write_off_root_unknown_model_call(
                db,
                run_id=root_id,
                op_id=op2,
                calls=1,
                tokens=40,
                reason="cold_op_write_off",
                actor_id=1,
            )
            assert wo_ok is True
            wo_dup, _ = await write_off_root_unknown_model_call(
                db, run_id=root_id, op_id=op2, calls=1, tokens=40, reason="cold_op_write_off", actor_id=1
            )
            assert wo_dup is False
            await settle_root_model_usage(
                db, run_id=root_id, op_id=op2, model_calls=1, total_tokens=90, role=ModelCallRole.PRIMARY.value
            )

        async with sessions() as db:
            final_tr = await load_root_budget_tracker(db, run_id=root_id)
            assert final_tr is not None
            assert final_tr.settled_model_calls == 1
            assert final_tr.settled_total_tokens == 30
            assert final_tr.written_off_model_calls == 1
            assert final_tr.written_off_total_tokens == 40
            assert final_tr.unknown_model_ops_count == 998
            assert final_tr.unknown_model_tokens == 99_800
            assert final_tr.spilled_unknown_model_ops_count == 934
            assert final_tr.committed_and_reserved_tokens == 99_870
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue41_production_settings_max_pending_unknown_backpressure_sqlite(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch 3 #41 生产配置 SSOT 背压验证：
    1) `BaseConfig.RUN_MAX_PENDING_UNKNOWN_MODEL_OPS`（默认 256，校验 [1, 100000]）经 `to_run_runtime_settings()`
       映射至 `RunRuntimeSettings.max_pending_unknown_model_ops`（`settings.py` 零直接 `os.getenv`）；
    2) `create_run(..., run_settings=...)` 自动持久化 `max_pending_unknown_model_ops`，无需手调 `initialize_root_budget`，
       生产 `reserve_root_model_call` 达到阈值后直接拒绝新预留，结清后自动解除；
    3) `_load_spilled_unknown_ops_for_runs` 对含 `_` 的非 UUID `root_id` 严格精确前缀匹配，防止 SQL `LIKE` 通配符跨根串扰。
    """
    from pydantic import ValidationError

    from app.services.runtime.attempts import _load_spilled_unknown_ops_for_runs

    monkeypatch.delenv("RUN_MAX_PENDING_UNKNOWN_MODEL_OPS", raising=False)
    default_cfg = BaseConfig(_env_file=None)  # type: ignore[call-arg]
    assert default_cfg.RUN_MAX_PENDING_UNKNOWN_MODEL_OPS == 256
    assert default_cfg.to_run_runtime_settings().max_pending_unknown_model_ops == 256
    assert RunRuntimeSettings().max_pending_unknown_model_ops == 256

    for bad_val in (0, -5, 100_001, True):
        with pytest.raises(ValueError):
            RunRuntimeSettings(max_pending_unknown_model_ops=bad_val)  # type: ignore[arg-type]
    for bad_cfg_val in (0, 100_001):
        with pytest.raises(ValidationError):
            BaseConfig(_env_file=None, RUN_MAX_PENDING_UNKNOWN_MODEL_OPS=bad_cfg_val)  # type: ignore[call-arg]

    monkeypatch.setenv("RUN_MAX_PENDING_UNKNOWN_MODEL_OPS", "3")
    env_cfg = BaseConfig(_env_file=None)  # type: ignore[call-arg]
    assert env_cfg.RUN_MAX_PENDING_UNKNOWN_MODEL_OPS == 3
    run_settings_from_cfg = env_cfg.to_run_runtime_settings()
    assert run_settings_from_cfg.max_pending_unknown_model_ops == 3

    engine = create_test_sqlite_engine(tmp_path / "issue41-prod-backpressure.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="i41-prod-bp", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="生产背压配置校验",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=100,
                    root_max_model_calls=50,
                    root_max_total_tokens=10_000,
                    max_pending_unknown_model_ops=run_settings_from_cfg.max_pending_unknown_model_ops,
                ),
            )
            root_id = root.id

        # 产生 3 笔 UNKNOWN（触达 create_run 经 BaseConfig -> RunRuntimeSettings 注入的 max_pending_unknown_model_ops=3）
        async with sessions.begin() as db:
            for seq in range(1, 4):
                op_id = f"model:primary:{root_id}:1:tokbp:{seq}"
                ok, reason, _ = await reserve_root_model_call(
                    db, run_id=root_id, op_id=op_id, calls=1, reserve_tokens=100
                )
                assert (ok, reason) == (True, None)
                await mark_root_model_call_unknown(
                    db, run_id=root_id, op_id=op_id, calls=1, estimated_tokens=100
                )

            # 第 4 笔必须被生产配置背压拦截，且绝不转入 settled
            ok4, reason4, tr4 = await reserve_root_model_call(
                db, run_id=root_id, op_id=f"model:primary:{root_id}:1:tokbp:4", calls=1, reserve_tokens=100
            )
            assert ok4 is False
            assert reason4 == "root_unknown_model_ops_backpressure_exceeded"
            assert tr4 is not None
            assert tr4.settled_total_tokens == 0
            assert tr4.unknown_model_ops_count == 3

            # 结清第 1 笔后背压自动解除，第 4 笔放行
            await settle_root_model_usage(
                db, run_id=root_id, op_id=f"model:primary:{root_id}:1:tokbp:1", model_calls=1, total_tokens=20
            )
            ok4_after, reason4_after, _ = await reserve_root_model_call(
                db, run_id=root_id, op_id=f"model:primary:{root_id}:1:tokbp:4", calls=1, reserve_tokens=100
            )
            assert (ok4_after, reason4_after) == (True, None)

        # 验证 SQL LIKE `_` 通配符防御：root_id="root_a" 绝不误命中 "rootXa:..." 的冷 UNKNOWN 审计行
        async with sessions.begin() as db:
            other_op = "model:subagent:child-shared:1:tokx:1"
            other_res_id, other_sha = _op_audit_resource_id("rootXa", other_op)
            db.add(
                AuditEvent(
                    tenant_id=1,
                    actor_id=1,
                    target_id=None,
                    action=ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                    subject_hash=other_sha,
                    resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                    resource_id=other_res_id,
                    details={
                        "op_id": other_op,
                        "root_run_id": "rootXa",
                        "run_id": "child-shared",
                        "calls": 1,
                        "reserved_tokens": 100,
                        "role": "subagent",
                        "disposition": "stream_interrupted_unknown",
                        "active": True,
                    },
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            probe_tracker = RootUsageBudgetTracker(
                max_total_actions=100,
                spilled_unknown_model_ops_count=1,
                spilled_unknown_model_calls=1,
                spilled_unknown_model_tokens=100,
            )
            leaked = await _load_spilled_unknown_ops_for_runs(
                db,
                tenant_id=1,
                root_id="root_a",
                run_ids=["child-shared"],
                exclude_hot_op_ids=set(),
                tracker=probe_tracker,
            )
            assert leaked == {}
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# 规模基准（10,000 次混合调用 < 24 KiB）与真实隔离 PG16 双 Worker 并发验证
# ---------------------------------------------------------------------------


@pytest.mark.slow
def test_issue40_10k_mixed_calls_scale_benchmark_under_24kib() -> None:
    """10,000 次混合角色/多流/非顺序调用规模基准：热 JSON 严格 < 24 KiB，标量精确守恒，历史回执幂等。"""
    tracker = RootUsageBudgetTracker(
        max_total_actions=50_000,
        max_model_calls=50_000,
        max_total_tokens=50_000_000,
    )
    roles = ("primary", "compaction_summary", "subagent", "auxiliary", "retry", "summary", "compaction")

    # 1) 主运行 6,000 次跨 7 角色交错调用
    for seq in range(1, 6_001):
        role = roles[seq % len(roles)]
        op_id = f"model:{role}:run-main-10k:1:tokmain:{seq}"
        ok, reason = tracker.reserve_model_call(op_id, calls=1, reserve_tokens=50, run_id="run-main-10k", role=role)
        assert (ok, reason) == (True, None)
        tracker.settle_model_usage(op_id, model_calls=1, total_tokens=25, role=role)

    # 2) 170 个独立子代理流，每个流 20 次混合角色调用（共 3,400 次，触发热 64 流 -> 128 base64 归档 -> 溢出标记）
    for s in range(170):
        rid = f"sub-10k-{s:03d}"
        for seq in range(1, 21):
            role = "subagent" if seq % 3 else "compaction_summary"
            op_id = f"model:{role}:{rid}:1:t{s:03d}:{seq}"
            tracker.settle_model_usage(op_id, model_calls=1, total_tokens=20, role=role)

    # 3) 600 次非顺序 UUID 调用（共 10,000 次模型调用，同时打满 512 非顺序环缓冲）
    for i in range(600):
        op_id = f"nonseq_10k:{i}:{uuid4().hex}"
        tracker.settle_model_usage(op_id, model_calls=1, total_tokens=15, role="auxiliary")

    expected_calls = 6_000 + 3_400 + 600
    expected_tokens = 6_000 * 25 + 3_400 * 20 + 600 * 15
    assert expected_calls == 10_000
    assert tracker.settled_model_calls == expected_calls
    assert tracker.settled_total_tokens == expected_tokens

    payload = tracker.to_dict()
    raw_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    assert raw_bytes < _MAX_SERIALIZED_BYTES, f"10k mixed calls serialized to {raw_bytes} bytes (>= 24 KiB)"
    assert "archived_stream_watermarks_b64" in payload
    assert tracker.evicted_settled_ops_count > 0

    # 往返反序列化后重放主运行任意历史交错调用（含第 2 笔、第 3000 笔、第 6000 笔）与已归档子流调用：零双计
    restored = RootUsageBudgetTracker.from_dict(payload)
    for probe_seq in (1, 2, 1234, 3000, 6000):
        role = roles[probe_seq % len(roles)]
        restored.settle_model_usage(f"model:{role}:run-main-10k:1:tokmain:{probe_seq}", model_calls=1, total_tokens=25, role=role)
    # 倒数第 100 号子流（在 128 项 base64 归档摘要中）：无 DB 也必须精确幂等
    restored.settle_model_usage("model:subagent:sub-10k-120:1:t120:10", model_calls=1, total_tokens=20, role="subagent")

    assert restored.settled_model_calls == expected_calls
    assert restored.settled_total_tokens == expected_tokens


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_issue40_41_dual_worker_concurrent_receipt_takeover_and_handoff() -> None:
    """隔离本地 PG16（127.0.0.1:15433）双 Worker 并发实测：
    1) 257 笔 UNKNOWN 存在时，双连接通过 Barrier 同时提交第 1 笔 30 Token 真实回执 -> 严格仅结算一次
       （settled=30、释放 70、余 256 笔 UNKNOWN），yp_audit_event 仅 1 条；
    2) 超 512 非顺序调用淘汰后，双连接同时重放第 1 笔被淘汰 op -> 通过 yp_audit_event 回表核验 100% 精确零双计；
    3) 接管（Attempt 1 -> Attempt 2）+ 子树转交（旧根 -> 新根）后，双连接竞争迟到回执与显式核销 ->
       严格串行守恒（settled+written_off == 1），且失权旧 Attempt 预留新 op 被拒绝。
    """
    register_delegation_plugins()
    db_name = f"yp_i4041_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 Issue #40/#41 双 Worker 并发验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG16 Issue #40/#41 双 Worker 并发验证: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        async with sessions.begin() as db:
            db.add(Admin(id=1, username="pg-i4041", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))

        # --- 场景 1：257 笔 UNKNOWN + 双 Worker 同时提交第 1 笔 30 Token 真实回执 ---
        async with sessions.begin() as db:
            r_unk = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="PG16-257-UNKNOWN",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=1000,
                    root_max_model_calls=1000,
                    root_max_total_tokens=100_000,
                ),
            )
            r_unk_id = r_unk.id
            tracker_seed = RootUsageBudgetTracker(
                max_total_actions=1000,
                max_model_calls=1000,
                max_total_tokens=100_000,
            )
            for seq in range(1, 258):
                op = f"model:primary:{r_unk_id}:1:pgunk:{seq}"
                tracker_seed.reserve_model_call(op, calls=1, reserve_tokens=100, run_id=r_unk_id, role="primary")
                tracker_seed.mark_model_call_unknown(op, calls=1, estimated_tokens=100, run_id=r_unk_id, role="primary")
                res_id_seed, sha_seed = _op_audit_resource_id(r_unk_id, op)
                db.add(
                    AuditEvent(
                        tenant_id=int(r_unk.tenant_id),
                        actor_id=int(r_unk.owner_id),
                        target_id=None,
                        action=ROOT_BUDGET_OP_UNKNOWN_AUDIT_ACTION,
                        subject_hash=sha_seed,
                        resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                        resource_id=res_id_seed,
                        details={
                            "op_id": op,
                            "root_run_id": r_unk_id,
                            "run_id": r_unk_id,
                            "calls": 1,
                            "reserved_tokens": 100,
                            "role": "primary",
                            "disposition": "stream_interrupted_unknown",
                            "active": True,
                        },
                        is_deleted=0,
                        status=1,
                    )
                )
            r_unk.root_budget_state = tracker_seed.to_dict()
            await db.flush()

        target_unk_op = f"model:primary:{r_unk_id}:1:pgunk:1"
        b1 = asyncio.Barrier(2)

        async def _submit_late_receipt() -> None:
            await b1.wait()
            async with sessions.begin() as db:
                await settle_root_model_usage(
                    db,
                    run_id=r_unk_id,
                    op_id=target_unk_op,
                    model_calls=1,
                    total_tokens=30,
                    role="primary",
                )

        await asyncio.gather(_submit_late_receipt(), _submit_late_receipt())

        async with sessions() as db:
            tr1 = await load_root_budget_tracker(db, run_id=r_unk_id)
            assert tr1 is not None
            assert tr1.settled_model_calls == 1
            assert tr1.settled_total_tokens == 30
            assert tr1.unknown_model_calls == 256
            assert tr1.unknown_model_tokens == 25_600
            assert tr1.committed_and_reserved_tokens == 25_630

            res_id_unk, _ = _op_audit_resource_id(r_unk_id, target_unk_op)
            evs = list(
                (
                    await db.scalars(
                        select(AuditEvent).where(
                            AuditEvent.action == ROOT_BUDGET_OP_AUDIT_ACTION,
                            AuditEvent.resource_type == ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                            AuditEvent.resource_id == res_id_unk,
                        )
                    )
                ).all()
            )
            assert len(evs) == 1

        # --- 场景 2：超 512 非顺序淘汰 + 双 Worker 同时重放第 1 笔被淘汰 op ---
        async with sessions.begin() as db:
            r_evict = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="PG16-evict-dedup",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=5000,
                    root_max_model_calls=5000,
                    root_max_total_tokens=5_000_000,
                ),
            )
            r_evict_id = r_evict.id
            evicted_op = f"pg_nonseq_first:{uuid4()}"
            await settle_root_model_usage(
                db, run_id=r_evict_id, op_id=evicted_op, model_calls=1, total_tokens=77, role="primary"
            )
            # 灌入 550 笔其他非顺序 op 挤出 evicted_op（保留 evicted_op 的 yp_audit_event 精确记录）
            tr_bulk = RootUsageBudgetTracker.from_dict(r_evict.root_budget_state)
            for i in range(550):
                tr_bulk.settle_model_usage(f"pg_nonseq_bulk:{i}:{uuid4().hex[:8]}", model_calls=1, total_tokens=10, role="auxiliary")
            r_evict.root_budget_state = tr_bulk.to_dict()
            await db.flush()

        b2 = asyncio.Barrier(2)

        async def _replay_evicted() -> None:
            await b2.wait()
            async with sessions.begin() as db:
                await settle_root_model_usage(
                    db,
                    run_id=r_evict_id,
                    op_id=evicted_op,
                    model_calls=1,
                    total_tokens=77,
                    role="primary",
                )

        await asyncio.gather(_replay_evicted(), _replay_evicted())

        async with sessions() as db:
            tr2 = await load_root_budget_tracker(db, run_id=r_evict_id)
            assert tr2 is not None
            assert tr2.evicted_settled_ops_count > 0
            assert tr2.settled_model_calls == 551
            assert tr2.settled_total_tokens == 77 + 550 * 10

        # --- 场景 3：接管 + 子树转交 + 双 Worker 竞争迟到回执与显式核销 ---
        async with sessions.begin() as db:
            sess_old = AgentSession(id="pg-i41-sess-old", owner_id=1, thread_id="pg-th-old", title="旧根", cancel_epoch=0)
            sess_new = AgentSession(id="pg-i41-sess-new", owner_id=1, thread_id="pg-th-new", title="新根", cancel_epoch=0)
            db.add_all([sess_old, sess_new])
            await db.flush()

            root_old = await create_run(
                db,
                1,
                session_id=sess_old.id,
                thread_id=sess_old.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="PG16旧根",
                run_settings=RunRuntimeSettings(root_max_total_actions=50, root_max_model_calls=50, root_max_total_tokens=10_000),
            )
            root_new = await create_run(
                db,
                1,
                session_id=sess_new.id,
                thread_id=sess_new.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="PG16新根",
                run_settings=RunRuntimeSettings(root_max_total_actions=50, root_max_model_calls=50, root_max_total_tokens=10_000),
            )
            child = await create_run(
                db,
                1,
                session_id=sess_old.id,
                parent_run_id=root_old.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="PG16转交子任务",
            )
            claimed_old = await claim_run(db, child.id, worker_id="w-pg-old")
            old_attempt = attempt_from_run(claimed_old)
            migrated_op = f"model:subagent:{child.id}:{old_attempt.token}:1"
            ok_m, _, _ = await reserve_root_model_call(
                db, run_id=child.id, op_id=migrated_op, calls=1, reserve_tokens=100, role="subagent", attempt=old_attempt
            )
            assert ok_m is True
            await mark_root_model_call_unknown(
                db, run_id=child.id, op_id=migrated_op, calls=1, estimated_tokens=100, role="subagent", attempt=old_attempt
            )

            # 模拟新 Worker 接管 + 子树转交至新根
            claimed_old.lease_epoch = old_attempt.epoch + 1
            claimed_old.lease_token = f"{claimed_old.lease_epoch}:pgnewtok"
            claimed_old.worker_id = "w-pg-new"
            await db.flush()
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=root_old.id,
                target_session_id=sess_new.id,
                target_thread_id=sess_new.thread_id,
                target_run_id=root_new.id,
            )
            assert moved == 1
            root_old_id, root_new_id, child_id = root_old.id, root_new.id, child.id

        # 失权旧 Attempt 尝试预留新 op 必须继续被拒绝
        async with sessions.begin() as db:
            with pytest.raises(RunConflictError):
                await reserve_root_model_call(
                    db,
                    run_id=child_id,
                    op_id=f"model:subagent:{child_id}:{old_attempt.token}:2",
                    calls=1,
                    reserve_tokens=50,
                    attempt=old_attempt,
                )

        # 双 Worker 同时对同一笔已迁入新根的 UNKNOWN 发起“迟到真实回执（30 Token）”与“显式核销（60 Token）”
        b3 = asyncio.Barrier(2)

        async def _worker_settle() -> None:
            await b3.wait()
            async with sessions.begin() as db:
                await settle_root_model_usage(
                    db,
                    run_id=child_id,
                    op_id=migrated_op,
                    model_calls=1,
                    total_tokens=30,
                    role="subagent",
                    attempt=old_attempt,
                )

        async def _worker_write_off() -> bool:
            await b3.wait()
            async with sessions.begin() as db:
                ok_wo, _ = await write_off_root_unknown_model_call(
                    db,
                    run_id=child_id,
                    op_id=migrated_op,
                    calls=1,
                    tokens=60,
                    reason="concurrent_race_write_off",
                    actor_id=1,
                )
                return ok_wo

        _, wo_won = await asyncio.gather(_worker_settle(), _worker_write_off())

        async with sessions() as db:
            tr_old = await load_root_budget_tracker(db, run_id=root_old_id)
            tr_new = await load_root_budget_tracker(db, run_id=root_new_id)
            assert tr_old is not None and tr_new is not None
            assert tr_old.unknown_model_ops == {}
            assert tr_old.committed_and_reserved_tokens == 0
            assert tr_new.unknown_model_ops == {}
            # 严格互斥守恒：只能有一方生效（要么 settled=30/written_off=0，要么 settled=0/written_off=60）
            assert tr_new.settled_model_calls + tr_new.written_off_model_calls == 1
            if wo_won:
                assert tr_new.settled_model_calls == 0
                assert tr_new.settled_total_tokens == 0
                assert tr_new.written_off_model_calls == 1
                assert tr_new.written_off_total_tokens == 60
            else:
                assert tr_new.settled_model_calls == 1
                assert tr_new.settled_total_tokens == 30
                assert tr_new.written_off_model_calls == 0
                assert tr_new.written_off_total_tokens == 0
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
