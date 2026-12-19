# -*- coding: utf-8 -*-
"""Stage 4A 验收测试：AgentDriver 与 StepDecision 隔离 SDK 节点访问、统一外层提交、预览防执行与恢复契约。"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart, UserPromptPart
from pydantic_ai.usage import RunUsage
import pytest
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunModelFailureReason, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.run import RunInterrupt, RunStepSnapshot, RunToolAction
from app.services.runtime.steps import (
    CursorPhase,
    HarnessState,
    RuntimeRunConfig,
    load_snapshot_messages,
)
from app.services.runtime.execution import execute_text_run
import app.services.runtime.steps as loop_mod
from app.services.harness.driver import order_tool_return_parts as _order_tool_return_parts
from app.services.harness.decisions import (
    PreviewToolExecutionBlockedError,
    SDKAdapterContractError,
    StepBudget,
    StepDecision,
    StepDecisionKind,
)
from app.services.harness.driver import (
    RecordedAgentDriver,
    resolve_sdk_next_node,
    verify_pydantic_ai_driver_contract,
)
from app.services.runtime.steps import HarnessDeps, run_harness_loop
from app.services.runtime.interrupts import resolve_interrupt_by_id
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
)
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import TestUserSpec, v2_test_env


class _ItemArgs(BaseModel):
    item: str


def test_sdk_driver_contract_and_no_private_next_node_access() -> None:
    """固定版本 SDK 驱动契约校验通过；app/services/harness/ 内严禁残留 _next_node 私有访问。"""
    verify_pydantic_ai_driver_contract()

    harness_dir = Path(__file__).resolve().parents[2] / "app" / "services" / "harness"
    py_files = sorted(p.name for p in harness_dir.glob("*.py"))
    assert py_files == ["__init__.py", "context.py", "decisions.py", "driver.py", "prompts.py", "state.py"]

    hits: list[str] = []
    for path in harness_dir.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr == "_next_node":
                hits.append(f"{path.name}:{node.lineno}")
    assert not hits, f"检测到未隔离的私有 SDK 属性 _next_node: {hits}"


@pytest.mark.anyio
async def test_resolve_sdk_next_node_raises_diagnostic_error_when_missing_public_api() -> None:
    class _IncompatibleRun:
        pass

    with pytest.raises(SDKAdapterContractError, match="AgentRun.next"):
        await resolve_sdk_next_node(_IncompatibleRun(), object())


def test_step_budget_and_tool_return_order_preservation() -> None:
    budget = StepBudget(remaining_requests=3, remaining_timeout_seconds=12.5, model_timeout_seconds=30)
    assert budget.effective_model_timeout() == 12.5
    assert StepBudget(model_timeout_seconds=30).effective_model_timeout() == 30.0

    planned = [
        ToolCallPart(tool_name="t_a", args={"item": "a"}, tool_call_id="call-1"),
        ToolCallPart(tool_name="t_b", args={"item": "b"}, tool_call_id="call-2"),
        ToolCallPart(tool_name="t_c", args={"item": "c"}, tool_call_id="call-3"),
    ]
    out_of_order_req = ModelRequest(
        parts=[
            ToolReturnPart(tool_name="t_c", content="3", tool_call_id="call-3"),
            ToolReturnPart(tool_name="t_a", content="1", tool_call_id="call-1"),
            ToolReturnPart(tool_name="t_b", content="2", tool_call_id="call-2"),
        ]
    )
    ordered = _order_tool_return_parts(out_of_order_req, planned)
    assert [p.tool_call_id for p in ordered.parts if isinstance(p, ToolReturnPart)] == ["call-1", "call-2", "call-3"]


@pytest.mark.anyio
async def test_stage4a_plain_text_multi_tool_control_and_partial_approval(tmp_path: Path) -> None:
    """覆盖纯文本、混合多工具（控制工具 + 动作工具保序）、部分审批与恢复零重放。"""
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4a", UserRole.USER),)) as env:
        executed: list[str] = []

        async def _ctrl_note(item: str) -> str:
            executed.append(f"ctrl:{item}")
            return f"ctrl-ok:{item}"

        async def _read_a(item: str) -> str:
            executed.append(f"a:{item}")
            return f"a-ok:{item}"

        async def _write_b(item: str) -> str:
            executed.append(f"b:{item}")
            return f"b-ok:{item}"

        t_ctrl = make_test_tool("ctrl_note", _ctrl_note, args_model=_ItemArgs, control_plane=True, effect=ToolEffect.READ, recovery=RecoveryPolicy.SAFE)
        t_a = make_test_tool("read_a", _read_a, args_model=_ItemArgs, effect=ToolEffect.READ, recovery=RecoveryPolicy.SAFE)
        t_b = make_test_tool(
            "write_b",
            _write_b,
            args_model=_ItemArgs,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def _resolve_tools(_db, _run):
            return resolved_toolset([t_ctrl, t_a, t_b])

        # 1) 纯文本完成
        async with env.sessions.begin() as db:
            r_text = await create_run(db, 1, input_text="纯文本问候")
        finished_text = await execute_text_run(
            env.sessions,
            r_text.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="你好，纯文本完成")])]),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert finished_text.state == RunState.COMPLETED
        assert finished_text.checkpoint_id is not None
        async with env.sessions() as db:
            text_snap = await db.get(RunStepSnapshot, finished_text.checkpoint_id)
            assert text_snap is not None
            text_msgs = await load_snapshot_messages(db, text_snap)
        assert isinstance(text_msgs[-1], ModelResponse) and text_msgs[-1].text == "你好，纯文本完成"
        assert finished_text.model_call_count == 1

        # 2) 仅控制工具（提交 control 快照，不写 yp_run_tool_action 台账）
        async with env.sessions.begin() as db:
            r_ctrl = await create_run(db, 1, input_text="仅调用控制工具")
        finished_ctrl = await execute_text_run(
            env.sessions,
            r_ctrl.id,
            ScriptedChatModel(
                [
                    ModelResponse(parts=[ToolCallPart(tool_name="ctrl_note", args={"item": "plan"}, tool_call_id="c-ctrl-1")]),
                    ModelResponse(parts=[TextPart(content="控制工具完成")]),
                ]
            ),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert finished_ctrl.state == RunState.COMPLETED
        async with env.sessions() as db:
            snaps = list((await db.scalars(select(RunStepSnapshot).where(RunStepSnapshot.run_id == r_ctrl.id).order_by(RunStepSnapshot.step_index))).all())
            actions = list((await db.scalars(select(RunToolAction).where(RunToolAction.run_id == r_ctrl.id))).all())
        assert "control" in [s.node_name for s in snaps]
        assert actions == []

        # 3) 混合多工具（先只读 + 后写需审批）：暂停后批准恢复，保持计划顺序且不重放
        executed.clear()
        async with env.sessions.begin() as db:
            r_mix = await create_run(db, 1, input_text="混合调用读与写")
        paused_mix = await execute_text_run(
            env.sessions,
            r_mix.id,
            ScriptedChatModel(
                [
                    ModelResponse(
                        parts=[
                            ToolCallPart(tool_name="ctrl_note", args={"item": "k1"}, tool_call_id="m-1"),
                            ToolCallPart(tool_name="read_a", args={"item": "k2"}, tool_call_id="m-2"),
                            ToolCallPart(tool_name="write_b", args={"item": "k3"}, tool_call_id="m-3"),
                        ]
                    ),
                ]
            ),
            resolve_tools=_resolve_tools,
            settings=AppSettings(),
        )
        assert paused_mix.state == RunState.INTERRUPTED
        assert executed == ["ctrl:k1"]

        async with env.sessions.begin() as db:
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == r_mix.id))
            assert intr is not None and intr.kind == InterruptKind.TOOL_APPROVAL
            await resolve_interrupt_by_id(
                db,
                run_id=r_mix.id,
                interrupt_id=intr.id,
                owner_id=1,
                kind=InterruptKind.TOOL_APPROVAL.value,
                decision="approve",
            )

        resumed_mix = await execute_text_run(
            env.sessions,
            r_mix.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="混合审批完成")])]),
            resolve_tools=_resolve_tools,
            resume=True,
            settings=AppSettings(),
        )
        assert resumed_mix.state == RunState.COMPLETED
        assert executed == ["ctrl:k1", "a:k2", "b:k3"]

        async with env.sessions() as db:
            last_snap = await db.get(RunStepSnapshot, resumed_mix.checkpoint_id)
            assert last_snap is not None
            msgs = await load_snapshot_messages(db, last_snap)
        tool_return_ids = [
            p.tool_call_id
            for m in msgs
            if isinstance(m, ModelRequest)
            for p in m.parts
            if isinstance(p, ToolReturnPart)
        ]
        assert tool_return_ids == ["m-1", "m-2", "m-3"]


@pytest.mark.anyio
async def test_stage4a_truncation_empty_reply_stream_abort_and_commit_crash_boundaries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """覆盖截断、空回复、流中断，以及 1C 提交前后崩溃不重复已确认动作。"""
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4a-err", UserRole.USER),)) as env:
        # 1) 输出截断
        async with env.sessions.begin() as db:
            r_trunc = await create_run(db, 1, input_text="触发截断")
        trunc_res = await execute_text_run(
            env.sessions,
            r_trunc.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="半截回复")], finish_reason="length")]),
            settings=AppSettings(),
        )
        assert trunc_res.state == RunState.FAILED

        # 2) 空回复
        async with env.sessions.begin() as db:
            r_empty = await create_run(db, 1, input_text="触发空回复")
        empty_res = await execute_text_run(
            env.sessions,
            r_empty.id,
            ScriptedChatModel([ModelResponse(parts=[TextPart(content="   ")])]),
            settings=AppSettings(),
        )
        assert empty_res.state == RunState.FAILED
        assert empty_res.failure_code == RunModelFailureReason.EMPTY.value

        # 3) 流中断（不推进检查点）
        async with env.sessions.begin() as db:
            r_abort = await create_run(db, 1, input_text="触发流中断")
        abort_res = await execute_text_run(
            env.sessions,
            r_abort.id,
            ScriptedChatModel([ConnectionResetError("模拟上游流异常中断")]),
            settings=AppSettings(),
        )
        assert abort_res.state == RunState.FAILED
        assert abort_res.model_call_count == 0

        # 4) 1C 提交发生 RunConflictError（失权围栏）后立刻停止且不继续发起后续工具/模型请求
        calls = 0

        async def _side_write(item: str) -> str:
            nonlocal calls
            calls += 1
            return f"wrote:{item}"

        tool_w = make_test_tool("side_write", _side_write, args_model=_ItemArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)

        async def _resolve_w(_db, _run):
            return resolved_toolset([tool_w])

        orig_commit = loop_mod.commit_run_step

        async def _fail_first_commit(*args: Any, **kwargs: Any) -> int:
            raise RunConflictError("模拟 1C 提交时租约已失权")

        async with env.sessions.begin() as db:
            r_fence = await create_run(db, 1, input_text="提交前失权不执行工具")
        monkeypatch.setattr(loop_mod, "commit_run_step", _fail_first_commit)
        try:
            fenced_res = await execute_text_run(
                env.sessions,
                r_fence.id,
                ScriptedChatModel(
                    [
                        ModelResponse(parts=[ToolCallPart(tool_name="side_write", args={"item": "x"}, tool_call_id="fc-1")]),
                        ModelResponse(parts=[TextPart(content="不应到达")]),
                    ]
                ),
                resolve_tools=_resolve_w,
                settings=AppSettings(),
            )
            assert fenced_res.state != RunState.COMPLETED
            assert calls == 0
        finally:
            monkeypatch.setattr(loop_mod, "commit_run_step", orig_commit)


@pytest.mark.anyio
async def test_stage4a_recorded_driver_replay_and_preview_blocks_real_tools(tmp_path: Path) -> None:
    """录制序列回放复用统一外层提交循环，且 preview_only 硬阻止真实工具调用。"""
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4a-rep", UserRole.USER),)) as env:
        invoked = 0

        async def _danger(item: str) -> str:
            nonlocal invoked
            invoked += 1
            return f"executed:{item}"

        t_danger = make_test_tool("danger_tool", _danger, args_model=_ItemArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)
        tb = resolved_toolset([t_danger])

        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="回放测试")
            claimed = await claim_run(db, run.id)
        attempt = attempt_from_run(claimed)
        cfg = RuntimeRunConfig.from_run(claimed, tools=tb.tools)
        initial_msgs = [ModelRequest(parts=[UserPromptPart(content="回放测试")])]
        resp = ModelResponse(parts=[TextPart(content="来自脱敏录制的回复")])
        state = HarnessState(messages=list(initial_msgs))
        deps = HarnessDeps(
            run_config=cfg,
            sessions=env.sessions,
            attempt=attempt,
            resolved_toolset=tb,
            session_allowed_names=frozenset(),
            state=state,
            settings=AppSettings(),
            tool_timeout_seconds=30,
            model_timeout_seconds=30,
        )
        recorded = RecordedAgentDriver(
            [
                StepDecision(
                    kind=StepDecisionKind.PROPOSE_COMPLETE,
                    messages=[*initial_msgs, resp],
                    cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
                    commit_node_name="model",
                    model_response=resp,
                    final_text="来自脱敏录制的回复",
                    guard_checked=False,
                    usage=RunUsage(requests=1, input_tokens=10, output_tokens=5),
                    reset_stream_preview=True,
                ),
                StepDecision(
                    kind=StepDecisionKind.PROPOSE_COMPLETE,
                    messages=[*initial_msgs, resp],
                    cursor_phase=CursorPhase.CANDIDATE_OUTPUT,
                    guard_checked=True,
                    final_text="来自脱敏录制的回复",
                    usage=RunUsage(requests=1, input_tokens=10, output_tokens=5),
                ),
            ]
        )
        outcome = await run_harness_loop(
            deps=deps,
            model=ScriptedChatModel([]),
            parent_checkpoint_id=None,
            initial_run_checkpoint_id=claimed.checkpoint_id,
            driver_override=recorded,
        )
        assert deps.preview_only is True
        assert outcome.checkpoint_id is not None
        assert outcome.messages[-1].text == "来自脱敏录制的回复"
        assert invoked == 0

        # 验证 preview_only 模式下即使模型请求真实工具也会被硬拦截，绝不调用底层工具函数
        async with env.sessions.begin() as db:
            run2 = await create_run(db, 1, input_text="预览防执行")
            claimed2 = await claim_run(db, run2.id)
        deps2 = HarnessDeps(
            run_config=RuntimeRunConfig.from_run(claimed2, tools=tb.tools),
            sessions=env.sessions,
            attempt=attempt_from_run(claimed2),
            resolved_toolset=tb,
            session_allowed_names=frozenset(),
            state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="预览防执行")])]),
            settings=AppSettings(),
            tool_timeout_seconds=30,
            model_timeout_seconds=30,
            preview_only=True,
        )
        with pytest.raises(PreviewToolExecutionBlockedError):
            await run_harness_loop(
                deps=deps2,
                model=ScriptedChatModel(
                    [ModelResponse(parts=[ToolCallPart(tool_name="danger_tool", args={"item": "boom"}, tool_call_id="p-1")])]
                ),
                parent_checkpoint_id=None,
                initial_run_checkpoint_id=claimed2.checkpoint_id,
            )
        assert invoked == 0
