# -*- coding: utf-8 -*-
"""A2 回归与基准测试：有界根预算账本（10,000 Op < 24 KiB）、流式中断 UNKNOWN 计费区分、Attempt 围栏与并发子代理守恒。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ModelResponseStreamEvent,
    TextPart,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.usage import RequestUsage
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import RootUsageBudgetTracker
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCallRole
from app.core.enums.run import RunExecutionMode, RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import (
    attempt_from_run,
    claim_run,
    load_root_budget_tracker,
    reserve_root_budget_action,
    reserve_root_model_call,
    settle_root_budget_action,
    settle_root_model_usage,
    settle_root_step,
)
from app.services.runtime.contracts import RunConflictError
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import commit_run_step, save_step_snapshot
from app.services.sessions.delegation import register_delegation_plugins, transfer_pending_delivery_targets
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    complete_action_dispatch,
    prepare_planned_tool_actions,
)
from tests.support.v2 import create_test_sqlite_engine

_MAX_SERIALIZED_BYTES = 24 * 1024


def test_a2_repro_10k_sequential_ops_stay_under_24kib_and_idempotent() -> None:
    """Issue #39 复现与基准：100 / 1,000 / 10,000 次顺序模型调用与步骤结算后，序列化体积必须始终 < 24 KiB 且严格幂等。"""
    for count in (100, 1_000, 10_000):
        tracker = RootUsageBudgetTracker(
            max_total_actions=count * 2,
            max_model_calls=count * 2,
            max_total_tokens=count * 500,
        )
        run_id = "run-long-horizon-0001"
        attempt = "1:deadbeefcafe0001"
        for i in range(1, count + 1):
            model_op = f"model:primary:{run_id}:{attempt}:{i}"
            step_op = f"step:{run_id}:{attempt}:{i}"
            ok, reason = tracker.reserve_model_call(
                model_op,
                calls=1,
                reserve_tokens=200,
                run_id=run_id,
                role=ModelCallRole.PRIMARY.value,
            )
            assert (ok, reason) == (True, None)
            tracker.settle_model_usage(model_op, model_calls=1, total_tokens=150, role=ModelCallRole.PRIMARY.value)
            tracker.settle_step(step_op, steps=1)

        payload = tracker.to_dict()
        raw_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        assert raw_bytes < _MAX_SERIALIZED_BYTES, f"count={count} serialized to {raw_bytes} bytes (>= 24 KiB)"
        assert tracker.settled_model_calls == count
        assert tracker.settled_total_tokens == count * 150
        assert tracker.settled_steps == count
        assert tracker.settled_model_calls_by_role[ModelCallRole.PRIMARY.value] == count
        assert tracker.settled_tokens_by_role[ModelCallRole.PRIMARY.value] == count * 150
        assert tracker.in_flight_model_ops == {}
        assert tracker.in_flight_reserved_tokens == 0

        # 序列化往返后，重放首/中/尾任意历史 op 必须严格幂等（零重复计费）
        restored = RootUsageBudgetTracker.from_dict(payload)
        for probe in (1, max(1, count // 2), count):
            restored.settle_model_usage(
                f"model:primary:{run_id}:{attempt}:{probe}",
                model_calls=1,
                total_tokens=150,
                role=ModelCallRole.PRIMARY.value,
            )
            restored.settle_step(f"step:{run_id}:{attempt}:{probe}", steps=1)
        assert restored.settled_model_calls == count
        assert restored.settled_total_tokens == count * 150
        assert restored.settled_steps == count


def test_a2_non_sequential_10k_ops_and_many_streams_stay_under_24kib() -> None:
    """10,000 次非顺序 UUID 动作 + 120 个多子代理历史流结算后，体积仍必须 < 24 KiB 且精确守恒标量总计。"""
    tracker = RootUsageBudgetTracker(max_total_actions=50_000, max_model_calls=50_000, max_total_tokens=50_000_000)

    # 1) 10,000 条非顺序 UUID 工具/子代理动作
    for i in range(10_000):
        prefix = "subagent" if i % 10 == 0 else "tool_action"
        action_id = f"{prefix}:{uuid4()}"
        assert tracker.reserve(action_id, 1, run_id=f"r-{i % 16}") is True
        tracker.settle(action_id, actual_units=1, unknown=False)

    # 2) 120 个不同子代理尝试流，每个流 25 次调用 + 25 步
    for s in range(120):
        rid = f"sub-run-{s:04d}-{uuid4().hex[:8]}"
        for seq in range(1, 26):
            op_id = f"model:subagent:{rid}:1:tok{s}:{seq}"
            tracker.reserve_model_call(op_id, calls=1, reserve_tokens=50, run_id=rid, role=ModelCallRole.SUBAGENT.value)
            tracker.settle_model_usage(op_id, model_calls=1, total_tokens=40, role=ModelCallRole.SUBAGENT.value)
            tracker.settle_step(f"step:{rid}:1:tok{s}:{seq}", steps=1)

    # 保留 1 个活跃在途流，验证裁剪旧流时不会破坏活跃流
    active_op = "model:primary:active-run:2:live:1"
    assert tracker.reserve_model_call(active_op, calls=1, reserve_tokens=100, run_id="active-run") == (True, None)

    payload = tracker.to_dict()
    raw_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    assert raw_bytes < _MAX_SERIALIZED_BYTES, f"mixed 10k ops serialized to {raw_bytes} bytes (>= 24 KiB)"
    assert tracker.settled_actions == 10_000
    assert tracker.settled_subagent_spawns == 1_000
    assert tracker.settled_tool_actions == 9_000
    assert tracker.settled_model_calls == 120 * 25
    assert tracker.settled_total_tokens == 120 * 25 * 40
    assert tracker.settled_steps == 120 * 25
    assert tracker.in_flight_model_ops == {
        active_op: {"calls": 1, "reserved_tokens": 100, "run_id": "active-run"}
    }

    roundtrip = RootUsageBudgetTracker.from_dict(payload)
    assert roundtrip.settled_actions == 10_000
    assert roundtrip.settled_subagent_spawns == 1_000
    assert roundtrip.settled_tool_actions == 9_000
    assert roundtrip.settled_model_calls == 120 * 25
    assert roundtrip.settled_total_tokens == 120 * 25 * 40
    assert roundtrip.settled_steps == 120 * 25
    assert roundtrip.in_flight_model_ops == tracker.in_flight_model_ops


def test_a2_out_of_order_watermarks_and_legacy_v2_snapshot_backward_compatibility() -> None:
    """验证乱序到达的顺序操作最终折叠为连续水位线，且旧版 v2 快照可 100% 无损反序列化并自动压缩。"""
    tracker = RootUsageBudgetTracker(max_total_actions=100, max_model_calls=100, max_total_tokens=100_000)
    # 乱序结算 seq 3, 1, 4, 2 -> 最终水位线应归并为 4 且近期缓冲清空
    for seq in (3, 1, 4, 2):
        op_id = f"model:primary:r-ooo:1:tok:{seq}"
        tracker.settle_model_usage(op_id, model_calls=1, total_tokens=100, role=ModelCallRole.PRIMARY.value)
        tracker.settle_step(f"step:r-ooo:1:tok:{seq}", steps=1)

    assert tracker.settled_model_calls == 4
    assert tracker.settled_total_tokens == 400
    assert tracker.settled_steps == 4
    assert tracker.recent_settled_ops == []

    # 重放所有 seq 1..4 严格幂等
    for seq in (1, 2, 3, 4):
        tracker.settle_model_usage(f"model:primary:r-ooo:1:tok:{seq}", model_calls=1, total_tokens=100)
        tracker.settle_step(f"step:r-ooo:1:tok:{seq}", steps=1)
    assert tracker.settled_model_calls == 4
    assert tracker.settled_total_tokens == 400
    assert tracker.settled_steps == 4

    # 旧版 v2 持久化快照向后兼容（含旧字段 settled_by_action / settled_*_by_op / in_flight_model_ops）
    legacy_v2: dict[str, Any] = {
        "v": 2,
        "max_total_actions": 50,
        "settled_actions": 3,
        "settled_subagent_spawns": 1,
        "reserved_by_action": {"tool_action:act-live": 1},
        "unknown_pending_by_action": {"tool_action:act-unk": 1},
        "settled_by_action": {
            "subagent:child-1": 1,
            "tool_action:act-1": 1,
            "tool_action:act-2": 1,
        },
        "action_run_ids": {"tool_action:act-live": "r1", "tool_action:act-unk": "r1"},
        "max_model_calls": 20,
        "settled_model_calls": 2,
        "settled_model_calls_by_role": {"primary": 2},
        "reserved_model_calls_by_op": {"model:primary:r1:1:tok:3": 1},
        "settled_model_calls_by_op": {
            "model:primary:r1:1:tok:1": 1,
            "model:primary:r1:1:tok:2": 1,
        },
        "max_total_tokens": 10_000,
        "settled_total_tokens": 500,
        "settled_tokens_by_role": {"primary": 500},
        "reserved_tokens_by_op": {"model:primary:r1:1:tok:3": 300},
        "settled_tokens_by_op": {
            "model:primary:r1:1:tok:1": 200,
            "model:primary:r1:1:tok:2": 300,
        },
        "model_op_run_ids": {"model:primary:r1:1:tok:3": "r1"},
        "model_op_roles": {"model:primary:r1:1:tok:3": "primary"},
        "in_flight_model_ops": {
            "model:primary:r1:1:tok:3": {"calls": 1, "reserved_tokens": 300, "run_id": "r1"}
        },
        "settled_steps": 2,
        "settled_steps_by_op": {
            "step:r1:1:tok:1": 1,
            "step:r1:1:tok:2": 1,
        },
    }
    migrated = RootUsageBudgetTracker.from_dict(legacy_v2)
    assert migrated.settled_actions == 3
    assert migrated.settled_subagent_spawns == 1
    assert migrated.settled_tool_actions == 2
    assert migrated.settled_model_calls == 2
    assert migrated.settled_total_tokens == 500
    assert migrated.settled_steps == 2
    assert migrated.in_flight_model_ops == {
        "model:primary:r1:1:tok:3": {"calls": 1, "reserved_tokens": 300, "run_id": "r1"}
    }
    # 重复结算旧快照里的已结项严格幂等
    migrated.settle("subagent:child-1", actual_units=1)
    migrated.settle("tool_action:act-1", actual_units=1)
    migrated.settle_model_usage("model:primary:r1:1:tok:1", model_calls=1, total_tokens=200)
    migrated.settle_step("step:r1:1:tok:2", steps=1)
    assert migrated.settled_actions == 3
    assert migrated.settled_subagent_spawns == 1
    assert migrated.settled_model_calls == 2
    assert migrated.settled_total_tokens == 500
    assert migrated.settled_steps == 2


@pytest.mark.anyio
async def test_a2_evicted_tool_action_uses_db_fallback_for_late_idempotency(tmp_path: Path) -> None:
    """超过 512 近期环缓冲被淘汰的 RunToolAction，收到迟到重复 settle_root_budget_action 时必须通过 DB 回查保持幂等不重复计费。"""
    engine = create_test_sqlite_engine(tmp_path / "a2-db-ring-fallback.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="a2-u1", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="测试环淘汰回查DB",
                run_settings=RunRuntimeSettings(root_max_total_actions=2000),
            )
            claimed = await claim_run(db, root.id, worker_id="w-a2-1")
            attempt = attempt_from_run(claimed)
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=attempt.tenant_id,
                run_id=root.id,
                committed_step_id="step-evict-1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-evict-1",
                        tool_name="write_ledger",
                        tool_version=None,
                        args_digest="digest-evict-1",
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    )
                ],
            )
            first_action_id = actions[0].id
            await acquire_action_dispatch(db, first_action_id, attempt=attempt, auth_ref="policy:allow")
            await complete_action_dispatch(
                db,
                first_action_id,
                attempt=attempt,
                outcome=ToolActionState.SUCCEEDED,
            )
            root_id = root.id

        # 再结算 600 个其他非顺序动作，确保 tool_action:{first_action_id} 被挤出 512 长度的 FIFO 环缓冲
        async with sessions.begin() as db:
            for idx in range(600):
                aid = f"tool_action:{uuid4()}"
                ok, _ = await reserve_root_budget_action(db, run_id=root_id, action_id=aid, units=1)
                assert ok is True
                await settle_root_budget_action(db, run_id=root_id, action_id=aid, actual_units=1)

        async with sessions() as db:
            mid = await load_root_budget_tracker(db, run_id=root_id)
            assert mid is not None
            assert mid.settled_actions == 601
            assert mid.compacted_settled_ops_count > 0
            assert len(json.dumps(mid.to_dict()).encode("utf-8")) < _MAX_SERIALIZED_BYTES

        # 迟到重复结算 first_action_id：虽然已不在 512 环内，但 DB RunToolAction 已终态，绝不得重复累加！
        async with sessions.begin() as db:
            await settle_root_budget_action(
                db,
                run_id=root_id,
                action_id=f"tool_action:{first_action_id}",
                actual_units=1,
                unknown=False,
            )

        async with sessions() as db:
            after = await load_root_budget_tracker(db, run_id=root_id)
            assert after is not None
            assert after.settled_actions == 601
    finally:
        await engine.dispose()


@dataclass
class _FaultyStreamedResponse(StreamedResponse):
    """可编程流式响应：支持在已产出部分文本后抛出流中断异常或触发取消。"""

    _model_name: str
    _chunks: list[str]
    _fail_after_chunks: int | None = None
    _fail_exc: BaseException | None = None
    _final_usage: RequestUsage = field(default_factory=RequestUsage)
    _timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        for idx, chunk in enumerate(self._chunks):
            for ev in self._parts_manager.handle_text_delta(vendor_part_id="text", content=chunk):
                yield ev
            if self._fail_after_chunks is not None and idx + 1 >= self._fail_after_chunks:
                assert self._fail_exc is not None
                raise self._fail_exc
        self._usage = self._final_usage

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def provider_name(self) -> str:
        return "test"

    @property
    def provider_url(self) -> str | None:
        return None

    @property
    def timestamp(self) -> datetime:
        return self._timestamp


class _StreamAccountingTestModel(Model):
    """区分 pre_send_fail / stream_crash / stream_cancel / billed 的测试模型。"""

    def __init__(self, modes: list[str]) -> None:
        super().__init__()
        self._modes = list(modes)
        self.stream_calls = 0

    @property
    def model_name(self) -> str:
        return "stream-accounting-test-model"

    @property
    def system(self) -> str:
        return "test"

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: Any,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        return ModelResponse(parts=[TextPart(content="ok")], usage=RequestUsage(input_tokens=20, output_tokens=10))

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: Any,
        model_request_parameters: ModelRequestParameters,
        run_context: Any = None,
    ):
        idx = self.stream_calls
        self.stream_calls += 1
        mode = self._modes[idx] if idx < len(self._modes) else "billed"
        if mode == "pre_send_fail":
            raise ConnectionError("simulated_pre_send_connect_error")
        if mode == "stream_crash":
            yield _FaultyStreamedResponse(
                model_request_parameters=model_request_parameters,
                _model_name=self.model_name,
                _chunks=["这是流式生成的部分内容" * 4, "第二段"],
                _fail_after_chunks=1,
                _fail_exc=RuntimeError("simulated_mid_stream_reset"),
            )
            return
        if mode == "stream_cancel":
            yield _FaultyStreamedResponse(
                model_request_parameters=model_request_parameters,
                _model_name=self.model_name,
                _chunks=["取消前已输出的部分中文内容" * 3, "未到达"],
                _fail_after_chunks=1,
                _fail_exc=asyncio.CancelledError("simulated_mid_stream_cancel"),
            )
            return
        yield _FaultyStreamedResponse(
            model_request_parameters=model_request_parameters,
            _model_name=self.model_name,
            _chunks=["最终完整回答"],
            _fail_after_chunks=None,
            _final_usage=RequestUsage(input_tokens=30, output_tokens=15),
        )


@pytest.mark.anyio
async def test_a2_distinguish_not_sent_vs_billed_vs_stream_interrupted_unknown_and_prevent_bypass(
    tmp_path: Path,
) -> None:
    """区分 not_sent / billed / stream_interrupted_unknown：
    1) 发包前连接失败（not_sent）-> 干净释放预留，0 结算 0 unknown；
    2) 流打开后中途崩溃或取消（stream_interrupted_unknown）-> 保留保守入参+部分输出 Token 与 1 次模型调用占用，
       使后续请求无法绕过 max_model_calls / max_total_tokens 预算；
    3) 正常完成（billed）-> 精确结算实际调用与 Token，无 unknown 残留。
    """
    engine = create_test_sqlite_engine(tmp_path / "a2-stream-accounting.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="a2-stream", password="x", role=UserRole.ADMIN))

        # 1) pre_send_fail -> not_sent -> 释放预留零占用
        async with sessions.begin() as db:
            r_pre = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="测试发包前失败",
                run_settings=RunRuntimeSettings(
                    root_max_model_calls=1,
                    root_max_total_tokens=10_000,
                    model_retry_max_attempts=0,
                ),
            )
            r_pre_id = r_pre.id

        res_pre = await execute_text_run(
            sessions,
            r_pre_id,
            _StreamAccountingTestModel(["pre_send_fail"]),
            settings=AppSettings(run=RunRuntimeSettings(model_retry_max_attempts=0)),
        )
        assert res_pre.state == RunState.FAILED
        async with sessions() as db:
            tr_pre = await load_root_budget_tracker(db, run_id=r_pre_id)
            assert tr_pre is not None
            assert tr_pre.settled_model_calls == 0
            assert tr_pre.settled_total_tokens == 0
            assert tr_pre.in_flight_model_ops == {}
            assert tr_pre.unknown_model_ops == {}
            assert tr_pre.remaining_model_calls == 1
            assert tr_pre.remaining_tokens == 10_000

        # 2) stream_crash（流已打开并输出部分文本后断链）-> unknown_model_ops 留额，阻止同根子任务绕过 max_model_calls=1
        async with sessions.begin() as db:
            r_crash = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="测试流中途崩溃留额" * 5,
                run_settings=RunRuntimeSettings(
                    root_max_model_calls=1,
                    root_max_total_tokens=10_000,
                    model_retry_max_attempts=0,
                ),
            )
            c_bypass = await create_run(
                db,
                1,
                parent_run_id=r_crash.id,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="尝试绕过预算的子任务",
            )
            r_crash_id, c_bypass_id = r_crash.id, c_bypass.id

        res_crash = await execute_text_run(
            sessions,
            r_crash_id,
            _StreamAccountingTestModel(["stream_crash"]),
            settings=AppSettings(run=RunRuntimeSettings(model_retry_max_attempts=0)),
        )
        assert res_crash.state == RunState.FAILED
        async with sessions() as db:
            tr_crash = await load_root_budget_tracker(db, run_id=r_crash_id)
            assert tr_crash is not None
            assert len(tr_crash.unknown_model_ops) == 1
            unk_op_id, unk_entry = next(iter(tr_crash.unknown_model_ops.items()))
            assert unk_entry["calls"] == 1
            assert unk_entry["reserved_tokens"] > 0
            assert unk_entry["disposition"] == "stream_interrupted_unknown"
            assert tr_crash.committed_and_reserved_model_calls == 1
            assert tr_crash.remaining_model_calls == 0
            assert tr_crash.remaining_tokens is not None and tr_crash.remaining_tokens < 10_000

        # 同根子任务再次请求模型必须因 unknown_model_ops 占满 1/1 而在发包前被拦截（底层模型 0 次收到请求）
        probe_model = _StreamAccountingTestModel(["billed"])
        res_bypass = await execute_text_run(
            sessions,
            c_bypass_id,
            probe_model,
            settings=AppSettings(run=RunRuntimeSettings(model_retry_max_attempts=0)),
        )
        assert res_bypass.state == RunState.FAILED
        assert probe_model.stream_calls == 0

        # 若后续收到该 op 的真实对账回执，结算实际用量并清除 unknown_model_ops，绝不双计
        async with sessions.begin() as db:
            await settle_root_model_usage(db, run_id=r_crash_id, op_id=unk_op_id, model_calls=1, total_tokens=88)
        async with sessions() as db:
            tr_reconciled = await load_root_budget_tracker(db, run_id=r_crash_id)
            assert tr_reconciled is not None
            assert tr_reconciled.unknown_model_ops == {}
            assert tr_reconciled.settled_model_calls == 1
            assert tr_reconciled.settled_total_tokens == 88
            assert tr_reconciled.committed_and_reserved_model_calls == 1

        # 3) stream_cancel（流已打开后 CancelledError）-> 同样落盘 unknown_model_ops，不可通过反复取消白嫖模型额度
        async with sessions.begin() as db:
            r_cancel = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="测试流中途取消留额" * 5,
                run_settings=RunRuntimeSettings(
                    root_max_model_calls=1,
                    root_max_total_tokens=10_000,
                    model_retry_max_attempts=0,
                ),
            )
            r_cancel_id = r_cancel.id

        with pytest.raises(asyncio.CancelledError):
            await execute_text_run(
                sessions,
                r_cancel_id,
                _StreamAccountingTestModel(["stream_cancel"]),
                settings=AppSettings(run=RunRuntimeSettings(model_retry_max_attempts=0)),
            )
        async with sessions() as db:
            tr_cancel = await load_root_budget_tracker(db, run_id=r_cancel_id)
            assert tr_cancel is not None
            assert len(tr_cancel.unknown_model_ops) == 1
            assert tr_cancel.committed_and_reserved_model_calls == 1
            assert tr_cancel.remaining_model_calls == 0

        # 4) billed（正常流完成）-> 精确结算实际用量，无 unknown 残留
        async with sessions.begin() as db:
            r_ok = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="正常流式计费",
                run_settings=RunRuntimeSettings(root_max_model_calls=5, root_max_total_tokens=10_000),
            )
            r_ok_id = r_ok.id

        res_ok = await execute_text_run(
            sessions,
            r_ok_id,
            _StreamAccountingTestModel(["billed"]),
            settings=AppSettings(),
        )
        assert res_ok.state == RunState.COMPLETED
        async with sessions() as db:
            tr_ok = await load_root_budget_tracker(db, run_id=r_ok_id)
            assert tr_ok is not None
            assert tr_ok.unknown_model_ops == {}
            assert tr_ok.in_flight_model_ops == {}
            assert tr_ok.settled_model_calls == 1
            assert tr_ok.settled_total_tokens == 45
            assert tr_ok.settled_steps == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_a2_checkpoint_step_replay_attempt_fencing_and_concurrent_subagent_handoff_conservation(
    tmp_path: Path,
) -> None:
    """验证：
    1) 检查点步骤重放绝不重复计数 settled_steps；
    2) 已被新 Attempt 取代的旧 Attempt 迟到预留必须被围栏拒绝，迟到非在途回执绝不重复计费或破坏活跃 Attempt 预算；
    3) 并发子代理预留、未知中断留额与转交在旧根与新根之间严格守恒。
    """
    register_delegation_plugins()
    engine = create_test_sqlite_engine(tmp_path / "a2-fencing-handoff.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="a2-fence", password="x", role=UserRole.ADMIN))
            run = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="围栏与重放测试",
                run_settings=RunRuntimeSettings(root_max_model_calls=10, root_max_total_tokens=1000),
            )
            claimed1 = await claim_run(db, run.id, worker_id="w-1")
            attempt1 = attempt_from_run(claimed1)
            snap1 = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="step1")])]),
                tenant_id=attempt1.tenant_id,
            )
            await commit_run_step(
                db,
                attempt1,
                snapshot_id=snap1.id,
                expected_prev_checkpoint_id=None,
                reasoning_steps_delta=1,
                step_seq=1,
            )
            # 重放同一步骤（无论走 step_seq 还是 snapshot_id）绝不双计
            await settle_root_step(
                db,
                run_id=run.id,
                step_op_id=f"step:{run.id}:{attempt1.token}:1",
                steps=1,
            )
            tr1 = await load_root_budget_tracker(db, run_id=run.id)
            assert tr1 is not None and tr1.settled_steps == 1

            # Attempt 1 先预留 op1；随后模拟接管进入 Attempt 2（epoch=2, 新 token）
            op1 = f"model:primary:{run.id}:{attempt1.token}:1"
            ok_r1, _, _ = await reserve_root_model_call(
                db,
                run_id=run.id,
                op_id=op1,
                calls=1,
                reserve_tokens=100,
                attempt=attempt1,
            )
            assert ok_r1 is True

            # 模拟新 Attempt 2 接管执行权
            claimed1.lease_epoch = attempt1.epoch + 1
            claimed1.lease_token = f"{claimed1.lease_epoch}:newattempt2token"
            claimed1.worker_id = "w-2"
            await db.flush()
            attempt2 = attempt_from_run(claimed1)

            # 旧 Attempt 1 尝试发起新预留 -> 必须抛出 RunConflictError 围栏拦截
            with pytest.raises(RunConflictError):
                await reserve_root_model_call(
                    db,
                    run_id=run.id,
                    op_id=f"model:primary:{run.id}:{attempt1.token}:2",
                    calls=1,
                    reserve_tokens=100,
                    attempt=attempt1,
                )

            # 新 Attempt 2 预留活跃 op2
            op2 = f"model:primary:{run.id}:{attempt2.token}:1"
            ok_r2, _, _ = await reserve_root_model_call(
                db,
                run_id=run.id,
                op_id=op2,
                calls=1,
                reserve_tokens=200,
                attempt=attempt2,
            )
            assert ok_r2 is True

            # 旧 Attempt 1 的迟到回执：
            # (a) 对先前已预留的 op1 精准结清一次，且不影响 Attempt 2 的活跃预留 op2；
            await settle_root_model_usage(
                db,
                run_id=run.id,
                op_id=op1,
                model_calls=1,
                total_tokens=90,
                attempt=attempt1,
            )
            # (b) 再次重复送达 op1 或伪造未预留的旧 op99 -> 绝不双计也不破坏 op2
            await settle_root_model_usage(
                db,
                run_id=run.id,
                op_id=op1,
                model_calls=1,
                total_tokens=90,
                attempt=attempt1,
            )
            await settle_root_model_usage(
                db,
                run_id=run.id,
                op_id=f"model:primary:{run.id}:{attempt1.token}:99",
                model_calls=1,
                total_tokens=500,
                attempt=attempt1,
            )

            tr_fenced = await load_root_budget_tracker(db, run_id=run.id)
            assert tr_fenced is not None
            assert tr_fenced.settled_model_calls == 1
            assert tr_fenced.settled_total_tokens == 90
            assert op2 in tr_fenced.in_flight_model_ops
            assert tr_fenced.in_flight_reserved_tokens == 200

        # 3) 并发子代理预留 + 流中断 UNKNOWN + 转交至新根：旧根与新根总额严格守恒
        async with sessions.begin() as db:
            sess_old = AgentSession(id="a2-sess-old", owner_id=1, thread_id="a2-th-old", title="旧根", cancel_epoch=0)
            sess_new = AgentSession(id="a2-sess-new", owner_id=1, thread_id="a2-th-new", title="新根", cancel_epoch=0)
            db.add_all([sess_old, sess_new])
            await db.flush()
            old_root = await create_run(
                db,
                1,
                session_id=sess_old.id,
                thread_id=sess_old.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="旧根任务",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=10,
                    root_max_model_calls=10,
                    root_max_total_tokens=300,
                ),
            )
            new_root = await create_run(
                db,
                1,
                session_id=sess_new.id,
                thread_id=sess_new.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="新根任务",
                run_settings=RunRuntimeSettings(
                    root_max_total_actions=10,
                    root_max_model_calls=10,
                    root_max_total_tokens=300,
                ),
            )
            children = [
                await create_run(
                    db,
                    1,
                    session_id=sess_old.id,
                    parent_run_id=old_root.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text=f"并发子代理-{idx}",
                )
                for idx in range(4)
            ]
            old_root_id, new_root_id = old_root.id, new_root.id
            child_ids = [c.id for c in children]

        # 4 个子代理并发争抢 300 Token 预算，每人申请 120 Token -> 严格 2 胜 2 拒（240 <= 300）
        async def _reserve_child(cid: str) -> bool:
            async with sessions.begin() as db:
                ok_a, _ = await reserve_root_budget_action(db, run_id=cid, action_id=f"subagent:{cid}", units=1)
                if not ok_a:
                    return False
                ok_m, _, _ = await reserve_root_model_call(
                    db,
                    run_id=cid,
                    op_id=f"model:subagent:{cid}:1:tok:1",
                    calls=1,
                    reserve_tokens=120,
                    role=ModelCallRole.SUBAGENT.value,
                )
                return ok_m

        results = await asyncio.gather(*(_reserve_child(cid) for cid in child_ids))
        assert sum(1 for ok in results if ok) == 2
        winners = [cid for cid, ok in zip(child_ids, results, strict=True) if ok]

        # 其中 1 个胜出子代理的流中途中断转为 unknown（保留 75 Token），另 1 个保持在途预留 120 Token
        async with sessions.begin() as db:
            old_row = await db.get(AgentRun, old_root_id)
            assert old_row is not None
            tr_mod = RootUsageBudgetTracker.from_dict(old_row.root_budget_state)
            tr_mod.mark_model_call_unknown(
                f"model:subagent:{winners[0]}:1:tok:1",
                calls=1,
                estimated_tokens=75,
                run_id=winners[0],
                role=ModelCallRole.SUBAGENT.value,
            )
            old_row.root_budget_state = tr_mod.to_dict()

        # 转交全部后台子代理到新根 -> 旧根全部在途与 unknown 归零，新根完整承接 120 in_flight + 75 unknown = 195
        async with sessions.begin() as db:
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=old_root_id,
                target_session_id="a2-sess-new",
                target_thread_id="a2-th-new",
                target_run_id=new_root_id,
            )
            assert moved == 4

        async with sessions() as db:
            old_after = await load_root_budget_tracker(db, run_id=old_root_id)
            new_after = await load_root_budget_tracker(db, run_id=new_root_id)
            assert old_after is not None and new_after is not None
            assert old_after.in_flight_model_ops == {}
            assert old_after.unknown_model_ops == {}
            assert old_after.committed_and_reserved == 0
            assert new_after.in_flight_reserved_tokens == 120
            assert new_after.unknown_model_tokens == 75
            assert new_after.committed_and_reserved_tokens == 195
            assert new_after.committed_and_reserved_model_calls == 2
            assert new_after.committed_and_reserved == 4
    finally:
        await engine.dispose()


def test_a2_watermark_advances_across_not_sent_zero_token_and_unknown_gaps() -> None:
    """反例回归：单点空洞（not_sent 释放、total_tokens=0 缺失用量、unknown_model_ops 挂起）均不得冻结水位线或导致 600+ ops 溢出双计。"""
    run_id = "r-gap"
    tok = "1:tokgap"
    prefix = f"model:primary:{run_id}:{tok}"

    # Repro A: seq=2 走 release_model_call (not_sent)，随后 seq=3..600 结算
    tr_a = RootUsageBudgetTracker(max_total_actions=1000, max_model_calls=2000, max_total_tokens=200_000)
    tr_a.reserve_model_call(f"{prefix}:1", calls=1, reserve_tokens=100, run_id=run_id)
    tr_a.settle_model_usage(f"{prefix}:1", model_calls=1, total_tokens=100)
    tr_a.reserve_model_call(f"{prefix}:2", calls=1, reserve_tokens=100, run_id=run_id)
    tr_a.release_model_call(f"{prefix}:2")
    for seq in range(3, 601):
        tr_a.reserve_model_call(f"{prefix}:{seq}", calls=1, reserve_tokens=100, run_id=run_id)
        tr_a.settle_model_usage(f"{prefix}:{seq}", model_calls=1, total_tokens=100)
    assert tr_a.settled_stream_watermarks[f"mc:{prefix}"] == 600
    assert tr_a.settled_stream_watermarks[f"mt:{prefix}"] == 600
    assert tr_a.recent_settled_ops == []
    assert tr_a.settled_model_calls == 599
    assert tr_a.settled_total_tokens == 59_900
    # 重放 seq=3 绝不双计
    tr_a.settle_model_usage(f"{prefix}:3", model_calls=1, total_tokens=100)
    assert tr_a.settled_model_calls == 599
    assert tr_a.settled_total_tokens == 59_900

    # Repro B: seq=2 结算 (calls=1, total_tokens=0)，随后 seq=3..600 结算 (1, 100)
    tr_b = RootUsageBudgetTracker(max_total_actions=1000, max_model_calls=2000, max_total_tokens=200_000)
    tr_b.settle_model_usage(f"{prefix}:1", model_calls=1, total_tokens=100)
    tr_b.settle_model_usage(f"{prefix}:2", model_calls=1, total_tokens=0)
    for seq in range(3, 601):
        tr_b.settle_model_usage(f"{prefix}:{seq}", model_calls=1, total_tokens=100)
    assert tr_b.settled_stream_watermarks[f"mc:{prefix}"] == 600
    assert tr_b.settled_stream_watermarks[f"mt:{prefix}"] == 600
    assert tr_b.recent_settled_ops == []
    assert tr_b.settled_model_calls == 600
    assert tr_b.settled_total_tokens == 59_900
    tr_b.settle_model_usage(f"{prefix}:3", model_calls=1, total_tokens=100)
    assert tr_b.settled_model_calls == 600
    assert tr_b.settled_total_tokens == 59_900

    # Repro C: seq=2 进入 unknown_model_ops 长期未核对，同时 seq=3..600 结算（含乱序 seq=3 先于 seq=2 unknown）
    for out_of_order in (False, True):
        tr_c = RootUsageBudgetTracker(max_total_actions=1000, max_model_calls=2000, max_total_tokens=200_000)
        tr_c.settle_model_usage(f"{prefix}:1", model_calls=1, total_tokens=100)
        if out_of_order:
            tr_c.settle_model_usage(f"{prefix}:3", model_calls=1, total_tokens=100)
            tr_c.mark_model_call_unknown(f"{prefix}:2", calls=1, estimated_tokens=70, run_id=run_id)
            start_seq = 4
        else:
            tr_c.mark_model_call_unknown(f"{prefix}:2", calls=1, estimated_tokens=70, run_id=run_id)
            start_seq = 3
        for seq in range(start_seq, 601):
            tr_c.settle_model_usage(f"{prefix}:{seq}", model_calls=1, total_tokens=100)

        assert tr_c.settled_stream_watermarks[f"mc:{prefix}"] == 600
        assert tr_c.settled_stream_watermarks[f"mt:{prefix}"] == 600
        assert tr_c.recent_settled_ops == []
        assert f"{prefix}:2" in tr_c.unknown_model_ops
        assert tr_c.settled_model_calls == 599
        assert tr_c.committed_and_reserved_model_calls == 600
        # 重放 seq=3 绝不双计
        tr_c.settle_model_usage(f"{prefix}:3", model_calls=1, total_tokens=100)
        assert tr_c.settled_model_calls == 599
        assert tr_c.settled_total_tokens == 59_900
        # 迟到对账 seq=2 必须精准结算一次并清除 unknown_model_ops
        tr_c.settle_model_usage(f"{prefix}:2", model_calls=1, total_tokens=85)
        assert tr_c.unknown_model_ops == {}
        assert tr_c.settled_model_calls == 600
        assert tr_c.settled_total_tokens == 59_985
        # 再次重放 seq=2 必须严格幂等（零双计）
        tr_c.settle_model_usage(f"{prefix}:2", model_calls=1, total_tokens=85)
        assert tr_c.settled_model_calls == 600
        assert tr_c.settled_total_tokens == 59_985


@pytest.mark.anyio
async def test_a2_resumed_run_harness_loop_without_on_model_step_keeps_contiguous_step_watermarks(
    tmp_path: Path,
) -> None:
    """反例回归：initial_step_index > 0 且 on_model_step=None 时，run_harness_loop 必须按每 Attempt 连续 1,2,3... 提交步骤水位线。"""
    from app.services.harness.decisions import StepDecision, StepDecisionKind
    from app.services.harness.driver import RecordedAgentDriver
    from app.services.harness.state import RuntimeRunConfig
    from app.services.runtime.contracts import CursorPhase
    from app.services.runtime.steps import HarnessDeps, run_harness_loop
    from tests.support.models import ScriptedChatModel, resolved_toolset

    engine = create_test_sqlite_engine(tmp_path / "a2-contiguous-step-wm.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="a2-step-wm", password="x", role=UserRole.ADMIN))
            run = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=100,
                input_text="续跑步骤水位线测试",
                run_settings=RunRuntimeSettings(root_max_model_calls=10, root_max_total_tokens=10_000),
            )
            claimed = await claim_run(db, run.id, worker_id="w-step-wm")
            attempt = attempt_from_run(claimed)
            run_id = run.id
            thread_id = run.thread_id

        initial_msg = [ModelRequest(parts=[UserPromptPart(content="续跑步骤水位线测试")])]
        decisions = [
            StepDecision(
                kind=StepDecisionKind.TOOL_REQUEST,
                messages=[*initial_msg, ModelResponse(parts=[TextPart(content="step-1")])],
                cursor_phase=CursorPhase.TOOL_PLANNED,
                commit_node_name="model",
            ),
            StepDecision(
                kind=StepDecisionKind.MODEL_REQUEST,
                messages=[*initial_msg, ModelResponse(parts=[TextPart(content="step-1")]), ModelRequest(parts=[UserPromptPart(content="tool-ret")])],
                cursor_phase=CursorPhase.BEFORE_MODEL,
                commit_node_name="action",
            ),
            StepDecision(
                kind=StepDecisionKind.PROPOSE_COMPLETE,
                messages=[*initial_msg, ModelResponse(parts=[TextPart(content="step-2-done")])],
                cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
                commit_node_name="model",
                guard_checked=True,
                final_text="step-2-done",
            ),
        ]
        deps = HarnessDeps(
            run_config=RuntimeRunConfig(
                run_id=run_id,
                thread_id=thread_id,
                owner_id=1,
                session_id=None,
                agent_id=None,
                parent_run_id=None,
                automation_id=None,
                model_id=None,
                model_name="test",
                model_external_id="test",
                system_prompt="",
                project_instructions=None,
                tool_names=(),
                tool_prompt_groups=(),
                tool_prompt_fragments=(),
                context_window=8192,
                max_output_tokens=100,
                request_limit=10,
                trace_id="trace-step-wm",
            ),
            sessions=sessions,
            attempt=attempt,
            resolved_toolset=resolved_toolset([]),
            session_allowed_names=frozenset(),
            state=HarnessState(messages=list(initial_msg)),
            settings=AppSettings(),
            tool_timeout_seconds=30,
        )
        await run_harness_loop(
            deps=deps,
            model=ScriptedChatModel([]),
            parent_checkpoint_id=None,
            initial_step_index=10,
            on_model_step=None,
            driver_override=RecordedAgentDriver(decisions),
        )
        async with sessions() as db:
            tracker = await load_root_budget_tracker(db, run_id=run_id)
            assert tracker is not None
            assert tracker.settled_steps == 2
            assert tracker.settled_stream_watermarks.get(f"st:step:{run_id}:{attempt.token}") == 2
            assert tracker.recent_settled_ops == []
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_a2_non_streaming_request_timeout_and_cancel_mark_unknown_while_connect_error_releases(
    tmp_path: Path,
) -> None:
    """反例回归：AccountingWireBudgetEnforcingModel.request()（如摘要压缩模型）在 TimeoutError/CancelledError 时必须落盘 unknown_model_ops，
    而在发包前连接异常时必须以 not_sent 干净释放预留。
    """
    from app.services.harness.context import estimate_wire_request_input_tokens
    from app.services.runtime.attempts import mark_root_model_call_unknown, release_root_model_call
    from app.services.runtime.steps import AccountingWireBudgetEnforcingModel

    class _NonStreamingFaultModel(Model):
        def __init__(self, exc: BaseException) -> None:
            super().__init__()
            self._exc = exc

        @property
        def model_name(self) -> str:
            return "non-streaming-fault"

        @property
        def system(self) -> str:
            return "test"

        async def request(
            self,
            messages: list[ModelMessage],
            model_settings: Any,
            model_request_parameters: ModelRequestParameters,
        ) -> ModelResponse:
            raise self._exc

    engine = create_test_sqlite_engine(tmp_path / "a2-non-streaming-req.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="a2-nonstream", password="x", role=UserRole.ADMIN))

        prompt = [ModelRequest(parts=[UserPromptPart(content="非流式摘要请求测试内容" * 10)])]

        async def _run_case(exc: BaseException, label: str) -> RootUsageBudgetTracker:
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    agent_system_prompt="",
                    agent_max_output_tokens=100,
                    input_text=label,
                    run_settings=RunRuntimeSettings(root_max_model_calls=2, root_max_total_tokens=1000),
                )
                run_id = run.id
            op_id = f"model:compaction_summary:{run_id}:1:tok:1"

            async def _before(est_in: int, req_out: int | None) -> tuple[str | None, int | None]:
                async with sessions.begin() as db:
                    ok, _, tr = await reserve_root_model_call(
                        db,
                        run_id=run_id,
                        op_id=op_id,
                        calls=1,
                        estimated_input_tokens=est_in,
                        requested_max_output_tokens=req_out,
                        role=ModelCallRole.COMPACTION_SUMMARY.value,
                    )
                    assert ok is True
                    clamped = max(1, int(tr.reserved_tokens_by_op.get(op_id, 0)) - est_in) if tr is not None else None
                    return op_id, clamped

            async def _after(oid: str, tok: int) -> None:
                async with sessions.begin() as db:
                    await settle_root_model_usage(
                        db, run_id=run_id, op_id=oid, model_calls=1, total_tokens=tok, role=ModelCallRole.COMPACTION_SUMMARY.value
                    )

            async def _failed(oid: str) -> None:
                async with sessions.begin() as db:
                    await release_root_model_call(db, run_id=run_id, op_id=oid)

            async def _unknown(oid: str, est_in: int, cons_tok: int) -> None:
                async with sessions.begin() as db:
                    await mark_root_model_call_unknown(
                        db,
                        run_id=run_id,
                        op_id=oid,
                        calls=1,
                        estimated_tokens=max(est_in, cons_tok),
                        role=ModelCallRole.COMPACTION_SUMMARY.value,
                    )

            wrapper = AccountingWireBudgetEnforcingModel(
                _NonStreamingFaultModel(exc),
                assemble_wire=lambda msgs: asyncio.sleep(0, result=msgs),
                estimate_input_tokens=lambda msgs, params: estimate_wire_request_input_tokens(
                    msgs, model_request_parameters=params
                ),
                on_before_request=_before,
                on_after_request=_after,
                on_request_failed=_failed,
                on_stream_interrupted_unknown=_unknown,
            )
            with pytest.raises(type(exc)):
                await wrapper.request(prompt, {"max_tokens": 100}, ModelRequestParameters())
            async with sessions() as db:
                tr = await load_root_budget_tracker(db, run_id=run_id)
                assert tr is not None
                return tr

        # 1) TimeoutError -> unknown_model_ops 保守留额
        tr_timeout = await _run_case(TimeoutError("upstream_read_timeout"), "timeout-case")
        assert len(tr_timeout.unknown_model_ops) == 1
        assert tr_timeout.committed_and_reserved_model_calls == 1
        assert tr_timeout.unknown_model_tokens > 0
        assert tr_timeout.in_flight_model_ops == {}

        # 2) asyncio.CancelledError -> cancellation-safe 落盘 unknown_model_ops
        tr_cancel = await _run_case(asyncio.CancelledError("summary_cancelled"), "cancel-case")
        assert len(tr_cancel.unknown_model_ops) == 1
        assert tr_cancel.committed_and_reserved_model_calls == 1
        assert tr_cancel.unknown_model_tokens > 0
        assert tr_cancel.in_flight_model_ops == {}

        # 3) ConnectionError (pre-send / not_sent) -> 干净释放预留，0 unknown 0 settled
        tr_conn = await _run_case(ConnectionError("connect_refused"), "conn-case")
        assert tr_conn.unknown_model_ops == {}
        assert tr_conn.in_flight_model_ops == {}
        assert tr_conn.settled_model_calls == 0
        assert tr_conn.settled_total_tokens == 0
    finally:
        await engine.dispose()
