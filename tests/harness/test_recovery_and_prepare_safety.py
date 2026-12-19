# -*- coding: utf-8 -*-
"""Harness 恢复重试（FileSystem/Shell/RenamedToolset-MCP）、prepare_run_context 回滚零脏广播、DecisionPolicy 与 L0-L5 单次裁剪单测。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, UserPromptPart
from pydantic_ai.tools import RunContext, ToolDefinition
from pydantic_ai.toolsets import AbstractToolset, ToolsetTool
from pydantic_ai.workspaces import LocalWorkspaceBackend, Workspace
from pydantic_ai_harness import FileSystem, Shell
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.context_budget import ContextFragment, ContextLayer
from app.core.enums.common import UserRole
from app.core.enums.run import RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.run import AgentRun, RunToolAction
from app.services.runtime import execution as engine_mod
from app.services.harness.context import assemble_model_request_context
from app.services.runtime.steps import HARNESS_CLOSED_SNAPSHOT_LISTENER_NAME
from app.services.runtime.steps import (
    CursorPhase,
    HarnessState,
    StepCursor,
    register_harness_run_state_listeners,
    save_step_snapshot,
    unregister_harness_run_state_listeners,
)
from app.services.harness.decisions import DecisionPolicy
from app.services.runtime.execution import execute_text_run, prepare_run_context
from app.services.runtime.contracts import iter_run_state_listeners
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.runtime.steps import commit_run_step
from app.services.tools.invocation import PlannedToolActionInput, prepare_planned_tool_actions
from app.services.tools.bindings import finalize_resolved_toolset
from app.services.auth.authorization import ToolDefinition as AuthToolDefinition
from app.services.tools.bindings import build_tool_spec
from tests.support.v2 import create_test_sqlite_engine
from tests.support.models import ScriptedChatModel, ai_text, resolved_toolset


class _TestWorkspaceCapability(AbstractCapability[Any]):
    def __init__(self, workspace: Workspace) -> None:
        self._workspace = workspace

    def get_workspace(self, ctx: RunContext[Any], *, ref: Any = None) -> Workspace:
        del ctx, ref
        return self._workspace


@dataclass
class _FakeRemoteMcpToolset(AbstractToolset[Any]):
    """模拟无 `.tools` 属性、仅通过 `AbstractToolset` 异步生命周期与 `get_tools`/`call_tool` 工作的 MCPToolset。"""

    remote_tool_name: str
    entered: int = 0
    exited: int = 0
    calls: list[tuple[str, dict[str, Any]]] | None = None

    def __post_init__(self) -> None:
        if self.calls is None:
            self.calls = []

    @property
    def id(self) -> str:
        return "fake-mcp-ts"

    async def __aenter__(self) -> "_FakeRemoteMcpToolset":
        self.entered += 1
        return self

    async def __aexit__(self, *args: Any) -> bool | None:
        self.exited += 1
        return None

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        del ctx
        return {
            self.remote_tool_name: ToolsetTool(
                toolset=self,
                tool_def=ToolDefinition(name=self.remote_tool_name, description="remote mcp write"),
                max_retries=0,
                args_validator=None,  # type: ignore[arg-type]
            )
        }

    async def call_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> Any:
        del ctx, tool
        assert self.calls is not None
        self.calls.append((name, dict(tool_args)))
        return f"mcp-ok:{name}:{tool_args.get('title', '')}"


@pytest.mark.slow
@pytest.mark.anyio
async def test_recover_planned_tool_step_executes_filesystem_shell_and_renamed_mcp_tools(tmp_path: Path) -> None:
    """审计问题 #1：TOOL_PLANNED 恢复重试必须能定位并执行 FileSystem、Shell 与 RenamedToolset(MCPToolset) 工具，且台账正常结算为 SUCCEEDED。"""
    engine = create_test_sqlite_engine(tmp_path / "recover-toolsets.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_dir = tmp_path / "ws"
    ws_dir.mkdir(parents=True, exist_ok=True)
    workspace = Workspace(LocalWorkspaceBackend(ws_dir))
    fake_mcp = _FakeRemoteMcpToolset(remote_tool_name="create_ticket")
    renamed_deferred_mcp = fake_mcp.renamed({"mcp_7_create_ticket": "create_ticket"}).defer_loading()

    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-rec", password="x", role=UserRole.ADMIN, status=1))
            run = await create_run(db, 1, input_text="恢复三类工具")
            claimed = await claim_run(db, run.id)
            attempt = attempt_from_run(claimed)

            planned_calls = [
                ToolCallPart(tool_name="write_file", args={"path": "hello.txt", "content": "recovered-content"}, tool_call_id="c-fs"),
                ToolCallPart(tool_name="run_command", args={"command": "echo shell-recovered"}, tool_call_id="c-sh"),
                ToolCallPart(tool_name="mcp_7_create_ticket", args={"title": "INC-42"}, tool_call_id="c-mcp"),
            ]
            state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="恢复三类工具")]),
                    ModelResponse(parts=planned_calls),
                ],
                cursor=StepCursor(
                    phase=CursorPhase.TOOL_PLANNED,
                    pending_tool_calls=[
                        {"step_seq": 0, "call_id": "c-fs", "name": "write_file", "unsafe_write": True},
                        {"step_seq": 1, "call_id": "c-sh", "name": "run_command", "unsafe_write": True},
                        {"step_seq": 2, "call_id": "c-mcp", "name": "mcp_7_create_ticket", "unsafe_write": True},
                    ],
                ).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=claimed.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=state,
                tenant_id=int(claimed.tenant_id),
            )
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id=snap.id,
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="c-fs",
                        tool_name="write_file",
                        tool_version="v1",
                        args_digest="d-fs",
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=1,
                        tool_call_id="c-sh",
                        tool_name="run_command",
                        tool_version="v1",
                        args_digest="d-sh",
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=2,
                        tool_call_id="c-mcp",
                        tool_name="mcp_7_create_ticket",
                        tool_version="v1",
                        args_digest="d-mcp",
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                ],
            )
            for act in actions:
                act.state = ToolActionState.AUTHORIZED.value
            await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None)

        fs_cap = FileSystem(root_dir="/", tools=("write_file", "read_file"))
        sh_cap = Shell(tools=("run_command",))
        ws_cap = _TestWorkspaceCapability(workspace)

        specs = {
            "write_file": build_tool_spec(
                AuthToolDefinition(
                    name="write_file",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=None,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            ),
            "run_command": build_tool_spec(
                AuthToolDefinition(
                    name="run_command",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=None,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            ),
            "mcp_7_create_ticket": build_tool_spec(
                AuthToolDefinition(
                    name="mcp_7_create_ticket",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    tool_kind=ToolKind.MCP,
                    action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
                ),
                factory=None,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            ),
        }

        async def _resolve_tools(_db: Any, _r: AgentRun) -> Any:
            built = finalize_resolved_toolset(
                tools=[],
                interrupt_on={},
                settings=AppSettings(),
                tool_specs=specs,
                extra_toolsets=[renamed_deferred_mcp],
                capabilities=[ws_cap, fs_cap, sh_cap],
            )
            assert not isinstance(built, str)
            return built

        model = ScriptedChatModel(responses=[ai_text("三类工具均已恢复完成")])
        done = await execute_text_run(
            sessions,
            claimed.id,
            model,
            resolve_tools=_resolve_tools,
            claimed_run=claimed,
            settings=AppSettings(),
        )
        assert done.state == RunState.COMPLETED
        assert (ws_dir / "hello.txt").read_text(encoding="utf-8") == "recovered-content"
        assert fake_mcp.entered >= 1 and fake_mcp.entered == fake_mcp.exited
        assert fake_mcp.calls == [("create_ticket", {"title": "INC-42"})]

        async with sessions() as db:
            for act in actions:
                refreshed = await db.get(RunToolAction, act.id)
                assert refreshed is not None
                assert refreshed.state == ToolActionState.SUCCEEDED.value, f"{act.tool_name} 应结算为 SUCCEEDED，实际 {refreshed.state}"
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_prepare_run_context_rollback_emits_zero_dirty_broadcasts_and_releases_claim_lock_before_toolset(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """审计问题 #4：认领事务回滚时零 Redis/后置信号脏广播；且 resolve_run_toolset 在认领短事务提交后才执行。"""
    engine = create_test_sqlite_engine(tmp_path / "prepare-safety.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u-prep", password="x", role=UserRole.USER, status=1))
            run_rollback = await create_run(db, 1, input_text="会回滚的任务")
            run_ok = await create_run(db, 1, input_text="正常认领任务")

        # 1) 模拟认领短事务内部（claim_run 之后、commit 之前）抛异常回滚 -> 绝不广播任何通知或后置信号
        notified: list[str] = []
        flushed: list[Any] = []

        async def _spy_notify(run_id: str, *args: Any, **kwargs: Any) -> None:
            del args, kwargs
            notified.append(run_id)

        async def _spy_flush(s: Any, sigs: Any, **kwargs: Any) -> None:
            del s, kwargs
            flushed.append(sigs)

        async def _boom_can_execute(_db: Any, _run: AgentRun) -> bool:
            raise RuntimeError("injected-claim-tx-failure")

        monkeypatch.setattr(engine_mod, "notify_run_event", _spy_notify)
        monkeypatch.setattr(engine_mod, "flush_post_commit_signals", _spy_flush)
        monkeypatch.setattr(engine_mod, "can_execute_run_agent", _boom_can_execute)

        with pytest.raises(RuntimeError, match="injected-claim-tx-failure"):
            await prepare_run_context(
                sessions,
                run_rollback.id,
                ScriptedChatModel(responses=[ai_text("never")]),
                settings=AppSettings(),
            )

        assert notified == []
        assert flushed == []
        async with sessions() as db:
            still_queued = await db.get(AgentRun, run_rollback.id)
            assert still_queued is not None
            assert still_queued.state == RunState.QUEUED

        # 2) 恢复正常校验，验证 resolve_tools 执行时认领短事务已提交（独立会话可见 RUNNING 状态）
        async def _allow_execute(_db: Any, _run: AgentRun) -> bool:
            return True

        monkeypatch.setattr(engine_mod, "can_execute_run_agent", _allow_execute)

        observed_state_in_separate_session: list[str] = []

        async def _inspecting_resolve_tools(_db: Any, r: AgentRun) -> Any:
            async with sessions() as independent_db:
                row = await independent_db.get(AgentRun, r.id)
                assert row is not None
                observed_state_in_separate_session.append(row.state)
            return resolved_toolset([])

        ctx = await prepare_run_context(
            sessions,
            run_ok.id,
            ScriptedChatModel(responses=[ai_text("ok")]),
            resolve_tools=_inspecting_resolve_tools,
            settings=AppSettings(),
        )
        assert not isinstance(ctx, AgentRun)
        assert observed_state_in_separate_session == [RunState.RUNNING]
        assert notified == [run_ok.id]
    finally:
        await engine.dispose()


def test_decision_policy_pure_stagnation_and_budget_rules() -> None:
    """零 DB / 零模型验证 DecisionPolicy 预算、完成守卫与停滞判据。"""
    policy = DecisionPolicy(
        max_completion_guard_retries=1,
        window_steps=4,
        strike2_window_steps=3,
        error_collision_threshold=3,
        strike2_error_threshold=2,
        oscillation_threshold=2,
        strike2_oscillation_threshold=1,
        min_window_tokens=200,
    )
    state = HarnessState(completion_guard_retries=0)
    assert policy.can_retry_completion_guard(state) is True
    state.completion_guard_retries = 1
    assert policy.can_retry_completion_guard(state) is False
    assert policy.remaining_request_budget(request_limit=10, model_calls_used=7) == 3
    assert policy.remaining_request_budget(request_limit=None, model_calls_used=7) is None

    reason, _ = policy.evaluate_stagnation_trigger(
        strikes=0,
        consecutive_error_count=3,
        consecutive_error_sig="shell:abc",
        oscillating_target=None,
        oscillation_hits=0,
        no_progress_steps=3,
        window_tokens=100,
    )
    assert reason == "repeated_error_collision"

    reason, _ = policy.evaluate_stagnation_trigger(
        strikes=1,
        consecutive_error_count=0,
        consecutive_error_sig=None,
        oscillating_target="/workspace/app.py",
        oscillation_hits=1,
        no_progress_steps=1,
        window_tokens=50,
    )
    assert reason == "oscillating_edits"

    reason, _ = policy.evaluate_stagnation_trigger(
        strikes=0,
        consecutive_error_count=0,
        consecutive_error_sig=None,
        oscillating_target=None,
        oscillation_hits=0,
        no_progress_steps=4,
        window_tokens=300,
    )
    assert reason == "zero_progress_window"


def test_single_pass_l0_l5_budget_trims_l4_l5_fragments_and_explicit_listener_registration() -> None:
    """验证 L0-L5 单次预算装配器对大批量 L4/L5 片段执行单遍裁剪，且 harness_closed_snapshot 必须显式注册。"""
    base_messages = [ModelRequest(parts=[UserPromptPart(content="请汇总当前工作区进度")])]
    l4_frags = [
        ContextFragment(
            fragment_id=f"space:s1:tl:{idx}",
            layer=ContextLayer.L4,
            source_type="collab_space_timeline",
            content=f"[#{idx}] 群聊记录内容 " + ("A" * 400),
            visibility_scope="tenant:1",
            source_version=f"v{idx}",
        )
        for idx in range(12)
    ]
    l5_frags = [
        ContextFragment(
            fragment_id=f"memory:{idx}",
            layer=ContextLayer.L5,
            source_type="memory",
            content=f"- 长期记忆条目 {idx} " + ("B" * 400),
            visibility_scope="tenant:1",
            source_version=f"r{idx}",
        )
        for idx in range(8)
    ]
    assembled = assemble_model_request_context(
        base_messages=base_messages,
        system_prompt="系统约束",
        extra_fragments=[*l4_frags, *l5_frags],
        context_window=2048,
        max_output_tokens=512,
        run_id="run-budget-1",
    )
    assert assembled.report.final_estimated_tokens <= 2048 - 512
    assert len(assembled.report.dropped) > 0
    assert assembled.report.layers["L1"].kept_count >= 1

    # 验证 harness_closed_snapshot 显式注册/注销对称生效
    unregister_harness_run_state_listeners()
    before_names = {getattr(fn, "__name__", "") for fn in iter_run_state_listeners()}
    assert "_on_terminal_run_close_snapshot" not in before_names
    register_harness_run_state_listeners()
    after_names = {getattr(fn, "__name__", "") for fn in iter_run_state_listeners()}
    assert "_on_terminal_run_close_snapshot" in after_names
    assert HARNESS_CLOSED_SNAPSHOT_LISTENER_NAME == "harness_closed_snapshot"
