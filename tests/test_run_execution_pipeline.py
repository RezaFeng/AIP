# -*- coding: utf-8 -*-
"""验证执行上下文、阶段拆分函数、轮后插件协议与统一异常映射表。"""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from langchain_core.messages import AIMessage
from langgraph.errors import GraphRecursionError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import MessageRole
from app.core.enums.run import RunModelFailureReason, RunRuntimeFailureReason, RunState, RunTimeoutReason
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.base import Base
from app.services.runtime.call_failures import ToolExecutionError
from app.services.runtime.execution_context import (
    FinalizeCheckResult,
    LoopOutcome,
    PostTurnDecision,
    RunAuthorizationSnapshot,
    RunBudgets,
    RunContext,
    RunExecutionContext,
)
from app.services.runtime.executor import (
    AuthorizedToolsMiddleware,
    CostUsageUnavailableError,
    EXECUTION_EXCEPTION_POLICIES,
    LeaseMonitorError,
    ModelExecutionTimeout,
    ModelOutputLimitExceeded,
    ModelProviderTimeout,
    SummaryModelError,
    TokenUsageUnavailableError,
    ToolExecutionTimeoutError,
    _handle_execution_exception,
    finalize_run,
    prepare_run_context,
    reconcile_checkpoint,
    run_loop,
)
from app.services.runtime.manager import (
    CostBudgetExceeded,
    ModelCallBudgetExceeded,
    RunConflictError,
    TokenBudgetExceeded,
    ToolCallBudgetExceeded,
    claim_run,
    create_run,
    get_owned_messages,
    request_cancel,
)
from app.services.runtime.adapter import RuntimeRunConfig
from app.services.tools.execution import ToolCapacityError


async def _init_db(tmp_path: Path, name: str, *, active_user: bool = True):
    """创建隔离库和可测 Run。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / name}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="pipe-user", password="x", role="user", status=1 if active_user else 0, is_deleted=0))
        run = await create_run(db, 1, input_text="hello")
    return engine, sessions, run.id


def _make_context(sessions, run: AgentRun, lease_token: str) -> RunExecutionContext:
    """构造最小化可测 RunExecutionContext。"""
    model = SimpleNamespace(ainvoke=AsyncMock())
    runtime_config = RuntimeRunConfig.from_run(run, [], context_window=8192, model_name="m", model_external_id="m")
    context = RunContext(
        run_id=run.id,
        owner_id=run.owner_id,
        lease_token=lease_token,
        thread_id=run.thread_id or run.id,
        session_id=run.session_id,
        agent_id=run.agent_id,
        budgets=RunBudgets(tool_timeout_seconds=run.tool_timeout_seconds),
    )
    return RunExecutionContext(
        context=context,
        sessions=sessions,
        run=run,
        model=model,
        catalog_model=None,
        tools=[],
        interrupt_on={},
        skill_files={},
        approval=None,
        denied_names=set(),
        original_calls=set(),
        session_allowed_names=set(),
        knowledge_question="hello",
        required_report_ids=[],
        required_artifact_suffixes=None,
        input_content="hello",
        runtime_config=runtime_config,
        resume=False,
        resolve_tools=None,
    )


def test_run_context_initializes_middleware_cleanly(tmp_path: Path) -> None:
    """RunContext 替代长参数列表并保持不可变与默认值契约。"""

    async def exercise() -> None:
        engine, sessions, run_id = await _init_db(tmp_path, "cfg.db")
        try:
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_id)
            context = RunContext(
                run_id=claimed.id,
                owner_id=claimed.owner_id,
                lease_token=claimed.lease_token,
                thread_id=claimed.thread_id or claimed.id,
                budgets=RunBudgets(tool_timeout_seconds=15),
                authorization=RunAuthorizationSnapshot(
                    allowed_names=frozenset({"t1"}),
                    tool_aliases={"alias_t1": "t1", "ignored": "missing"},
                ),
            )
            middleware = AuthorizedToolsMiddleware(context, sessions=sessions)
            assert middleware.allowed_names == frozenset({"t1"})
            assert middleware.tool_aliases == {"alias_t1": "t1"}
            assert middleware.tool_timeout_seconds == 15
            assert middleware.deferred_tools == {}
            assert middleware.session_allowed_names == set()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("exc_factory", "expected_code"),
    [
        (lambda: ModelCallBudgetExceeded("budget"), "model_call_budget_exceeded"),
        (lambda: ModelOutputLimitExceeded("truncated"), RunModelFailureReason.OUTPUT_LIMIT),
        (lambda: GraphRecursionError("steps"), RunRuntimeFailureReason.GRAPH_STEP_LIMIT),
        (lambda: SummaryModelError("summary"), RunModelFailureReason.SUMMARY),
        (lambda: TokenBudgetExceeded("tokens"), "token_budget_exceeded"),
        (lambda: TokenUsageUnavailableError("no usage"), "token_usage_unavailable"),
        (lambda: CostBudgetExceeded("cost"), "cost_budget_exceeded"),
        (lambda: CostUsageUnavailableError("no cost"), "cost_usage_unavailable"),
        (lambda: ToolCallBudgetExceeded("tools"), "tool_call_budget_exceeded"),
        (lambda: ToolCapacityError("capacity"), RunRuntimeFailureReason.TOOL_CAPACITY),
        (lambda: ToolExecutionError("tool_error", "bad"), RunRuntimeFailureReason.TOOL),
        (lambda: ToolExecutionTimeoutError("tool timeout"), RunTimeoutReason.TOOL),
        (lambda: LeaseMonitorError("lease"), "lease_monitor_error"),
        (lambda: ModelProviderTimeout("provider"), RunTimeoutReason.PROVIDER),
        (lambda: httpx.ReadTimeout("http"), RunTimeoutReason.PROVIDER),
        (lambda: ModelExecutionTimeout("model"), RunTimeoutReason.MODEL),
        (lambda: TimeoutError("exec"), RunTimeoutReason.EXECUTION),
    ],
)
def test_execution_exception_policies_map_all_categories(tmp_path: Path, exc_factory, expected_code: str) -> None:
    """统一异常映射表能将全部执行异常精确收敛到对应故障码，且超时子类优先于通用 TimeoutError。"""
    assert len(EXECUTION_EXCEPTION_POLICIES) == 16

    async def exercise() -> None:
        engine, sessions, run_id = await _init_db(tmp_path, "exc.db")
        try:
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_id)
            ctx = _make_context(sessions, claimed, claimed.lease_token)
            ctx.model_usage.append(AIMessage(content="partial"))
            result = await _handle_execution_exception(ctx, exc_factory())
            assert result.failure_code == expected_code
            expected_state = RunState.TIMED_OUT if expected_code in set(RunTimeoutReason) else RunState.FAILED
            assert result.state == expected_state
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_handle_execution_exception_handles_conflict_cancel_and_cancelled_error(tmp_path: Path) -> None:
    """CancelledError 与 RunConflictError 根据取消标记决定收敛为 CANCELLED 或原样抛出。"""

    async def exercise() -> None:
        engine, sessions, run_id = await _init_db(tmp_path, "cancel.db")
        try:
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_id)
                await request_cancel(db, run_id, 1)
            ctx = _make_context(sessions, claimed, claimed.lease_token)
            cancelled = await _handle_execution_exception(ctx, RunConflictError("lost"))
            assert cancelled.state == RunState.CANCELLED

            async with sessions.begin() as db:
                run2 = await create_run(db, 1, input_text="r2")
                claimed2 = await claim_run(db, run2.id)
            ctx2 = _make_context(sessions, claimed2, claimed2.lease_token)
            with pytest.raises(asyncio.CancelledError):
                await _handle_execution_exception(ctx2, asyncio.CancelledError())
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_prepare_and_reconcile_stages_fail_fast_independently(tmp_path: Path) -> None:
    """prepare_run_context 与 reconcile_checkpoint 可独立运行并收敛早期失败或检查点失配。"""

    async def exercise() -> None:
        engine, sessions, run_id = await _init_db(tmp_path, "revoked.db", active_user=False)
        try:
            model = SimpleNamespace(ainvoke=AsyncMock())
            early = await prepare_run_context(sessions, run_id, model)
            assert isinstance(early, AgentRun)
            assert early.state == RunState.FAILED and early.failure_code == "runtime_error"

            async with sessions.begin() as db:
                db.add(Admin(id=2, username="active", password="x", role="user", status=1, is_deleted=0))
                run2 = await create_run(db, 2, input_text="ckpt")
            ctx = await prepare_run_context(sessions, run2.id, model)
            assert isinstance(ctx, RunExecutionContext)
            runtime = SimpleNamespace(
                state=AsyncMock(return_value=SimpleNamespace(config={"configurable": {"checkpoint_id": "unexpected"}}, metadata={}, values={})),
                config={"configurable": {}},
                rewind_to_empty_start=AsyncMock(return_value=False),
            )
            mismatch = await reconcile_checkpoint(ctx, runtime)
            assert isinstance(mismatch, AgentRun)
            assert mismatch.state == RunState.FAILED and mismatch.failure_code == "checkpoint_mismatch"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_run_loop_and_finalize_support_pluggable_post_turn_processors(tmp_path: Path, monkeypatch) -> None:
    """可插拔 PostTurnProcessor 能触发轮后一次重试、改写终态文本并独立拦截交付失败。"""
    import app.services.runtime.executor as executor_module

    class CustomRetryAndRewriteProcessor:
        """首轮要求重试，终态改写助手答复或按标记阻断交付。"""

        def __init__(self, *, reject_finalize: bool = False) -> None:
            self.before_attempts: list[int] = []
            self.reject_finalize = reject_finalize

        def allow_empty_final_text(self, _ctx: RunExecutionContext) -> bool:
            return False

        async def before_finalize(self, _ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None:
            self.before_attempts.append(attempt)
            if attempt == 0:
                return PostTurnDecision(retry_invocation={"messages": [{"role": "user", "content": "retry"}]})
            return None

        async def on_finalize(self, _db, _ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult:
            if self.reject_finalize:
                return FinalizeCheckResult(final_text=final_text, failure_code="artifact_required")
            return FinalizeCheckResult(final_text=final_text + " [verified]")

    async def exercise() -> None:
        engine, sessions, run_id = await _init_db(tmp_path, "post_turn.db")
        try:
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_id)
            ctx = _make_context(sessions, claimed, claimed.lease_token)
            monkeypatch.setattr(executor_module, "_await_stream_with_watcher", AsyncMock())
            snapshots = [
                SimpleNamespace(config={"configurable": {"checkpoint_id": "cp-1"}}, values={"messages": [AIMessage(content="draft")]}, next=()),
                SimpleNamespace(config={"configurable": {"checkpoint_id": "cp-2"}}, values={"messages": [AIMessage(content="final")]}, next=()),
            ]
            runtime = SimpleNamespace(
                state=AsyncMock(side_effect=snapshots),
                config={"configurable": {}, "metadata": {}},
            )
            processor = CustomRetryAndRewriteProcessor()
            outcome = await run_loop(
                ctx,
                runtime,
                lambda: runtime,
                prepared=SimpleNamespace(invocation={"messages": []}, previous_message_count=0),
                processors=(processor,),
            )
            assert isinstance(outcome, LoopOutcome)
            assert processor.before_attempts == [0, 1]
            completed = await finalize_run(ctx, outcome, (processor,))
            async with sessions() as db:
                msgs = await get_owned_messages(db, claimed.id, 1)
            assistant_msgs = [m for m in msgs if m.role == MessageRole.ASSISTANT]
            assert completed.state == RunState.COMPLETED and assistant_msgs[-1].content == "final [verified]"

            async with sessions.begin() as db:
                run2 = await create_run(db, 1, input_text="reject")
                claimed2 = await claim_run(db, run2.id)
            ctx2 = _make_context(sessions, claimed2, claimed2.lease_token)
            outcome2 = LoopOutcome(checkpoint_id="cp-x", messages=[AIMessage(content="answer")], new_messages=[AIMessage(content="answer")])
            failed = await finalize_run(ctx2, outcome2, (CustomRetryAndRewriteProcessor(reject_finalize=True),))
            assert failed.state == RunState.FAILED and failed.failure_code == "artifact_required"
        finally:
            await engine.dispose()

    asyncio.run(exercise())
