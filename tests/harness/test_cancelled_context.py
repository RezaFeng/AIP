# -*- coding: utf-8 -*-
"""验证单库 ACID 闭合 RunStepSnapshot：取消、流式异常、工具中断与排队取消的上下文无缝继承。"""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, UserPromptPart
from pydantic_ai.models.function import DeltaThinkingPart
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import RunState
from app.models.auth import Admin
from app.models.run import RunStepSnapshot
from app.services.harness.context import (
    CANCELLED_CONTEXT_NOTE,
    HarnessState,
    close_interrupted_messages,
    load_snapshot_messages,
    persist_closed_interrupted_snapshot,
)
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run, get_owned_messages, request_cancel
from app.services.worker.lease import make_single_run_lease_watcher
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    extract_tool_returns,
    extract_user_texts,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine


@asynccontextmanager
async def _cancelled_env(tmp_path: Path):
    from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant

    engine = create_test_sqlite_engine(tmp_path / "cancelled-context.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            tenant, root_org = await ensure_default_tenant(db)
            db.add_all([Admin(id=owner, username=f"cancelled-{owner}", password="unused", role=UserRole.USER) for owner in (1, 2)])
            await db.flush()
            for owner in (1, 2):
                await enroll_tenant_member(db, tenant_id=tenant.id, user_id=owner, primary_org_unit_id=root_org.id)
        yield sessions
    finally:
        await engine.dispose()


def test_close_interrupted_messages_closes_dangling_calls_and_appends_state_notes() -> None:
    """close_interrupted_messages 闭合未完成工具调用并按终态写入取消/失败/转后台收尾说明。"""
    base = [
        ModelRequest(parts=[UserPromptPart(content="请分析报告")]),
        ModelResponse(parts=[TextPart(content="先调用工具。"), ToolCallPart("lookup", {}, "tc-1")]),
    ]

    # 1) 取消态闭合：注入 failed ToolReturnPart + CANCELLED_CONTEXT_NOTE
    cancelled = close_interrupted_messages(base, state=RunState.CANCELLED, partial_text="部分已流式正文")
    returns = extract_tool_returns(cancelled)
    assert len(returns) == 1 and returns[0].tool_call_id == "tc-1" and returns[0].outcome == "failed"
    assert isinstance(cancelled[-1], ModelResponse)
    assert "部分已流式正文" in (cancelled[-1].text or "")
    assert CANCELLED_CONTEXT_NOTE in (cancelled[-1].text or "")

    # 2) 失败态闭合：注入 failure_code 提示
    failed = close_interrupted_messages(base, state=RunState.FAILED, failure_code="model_error")
    assert isinstance(failed[-1], ModelResponse)
    assert "model_error" in (failed[-1].text or "")

    # 3) 子代理转后台：闭合为 outcome="success" 并保留 detached_text
    detached = close_interrupted_messages(base, state=RunState.COMPLETED, detached_text="已转为后台异步执行")
    det_returns = extract_tool_returns(detached)
    assert len(det_returns) == 1 and det_returns[0].outcome == "success"
    assert isinstance(detached[-1], ModelResponse) and detached[-1].text == "已转为后台异步执行"


@pytest.mark.parametrize("mode", ["cancel", "error"])
@pytest.mark.anyio
async def test_cancelled_or_failed_stream_persists_closed_snapshot_and_continues(tmp_path: Path, mode: str) -> None:
    """流式输出中途取消或报错时，单库 ACID 闭合 RunStepSnapshot 保留已公开正文、剥离思考，下一轮无缝衔接。"""
    started = asyncio.Event()
    partial = "甲方案成本较低，但建设周期较长。乙方案"
    reasoning = "独立思考内容不能作为历史回答"

    async def _stream(_messages, _info):
        yield {0: DeltaThinkingPart(content=reasoning)}
        yield partial
        started.set()
        if mode == "error":
            await asyncio.sleep(0.05)
            raise RuntimeError("upstream stream interrupted")
        await asyncio.Event().wait()

    streaming_model = ScriptedChatModel(stream_factory=_stream)
    followup_model = ScriptedChatModel(responses=[ai_text("接着比较乙方案")])

    async with _cancelled_env(tmp_path) as sessions:
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="请比较甲乙两种方案")
        task = asyncio.create_task(
            execute_text_run(
                sessions,
                run.id,
                streaming_model,
                lease_seconds=2,
                poll_seconds=0.05,
                lease_watcher=make_single_run_lease_watcher,
            ),
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        if mode == "cancel":
            await asyncio.sleep(0.05)
            async with sessions.begin() as db:
                await request_cancel(db, run.id, 1)
        result = await asyncio.wait_for(task, timeout=5)
        assert result.state == (RunState.CANCELLED if mode == "cancel" else RunState.FAILED)
        assert result.checkpoint_id is not None

        async with sessions() as db:
            assert [m.role for m in await get_owned_messages(db, run.id, 1)] == [MessageRole.USER]
            snap = await db.get(RunStepSnapshot, result.checkpoint_id)
            assert snap is not None and snap.node_name == "interrupted"
            saved_msgs = await load_snapshot_messages(db, snap)
            assert isinstance(saved_msgs[-1], ModelResponse)

        async with sessions.begin() as db:
            followup = await create_run(db, 1, thread_id=run.thread_id, input_text="继续")
        resumed = await execute_text_run(sessions, followup.id, followup_model)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        captured = followup_model.seen_messages[0]
        context = extract_all_text(captured)
        assert "请比较甲乙两种方案" in context
        assert partial in context
        assert reasoning not in context
        if mode == "cancel":
            assert CANCELLED_CONTEXT_NOTE in context
        else:
            assert "上一轮运行未正常结束" in context
        assert not extract_tool_returns(captured)
        assert not any(isinstance(m, ModelResponse) and m.tool_calls for m in captured)


@pytest.mark.anyio
async def test_cancelled_mid_tool_closes_dangling_call_without_replay(tmp_path: Path) -> None:
    """工具执行中途取消时，闭合快照为悬空调用写入 failed ToolReturnPart，续跑绝不重放旧调用。"""
    started = asyncio.Event()
    executions: list[str] = []

    async def interrupted_tool() -> str:
        executions.append("external_write")
        started.set()
        await asyncio.Event().wait()
        return "unreachable"

    bound_tool = make_test_tool("external_write", interrupted_tool)

    async def resolve_tools(_db, _run):
        return resolved_toolset([bound_tool])

    followup_model = ScriptedChatModel(responses=[ai_text("接着比较成本")])

    async with _cancelled_env(tmp_path) as sessions:
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="请整理两种方案的比较")
        task = asyncio.create_task(
            execute_text_run(
                sessions,
                run.id,
                ScriptedChatModel(
                    responses=[
                        ai_tool_calls(
                            [{"name": "external_write", "args": {}, "id": "unclosed-tool-call"}],
                            text="我先整理已有资料，再比较成本。",
                        ),
                    ],
                ),
                resolve_tools=resolve_tools,
                lease_seconds=2,
                poll_seconds=0.05,
                lease_watcher=make_single_run_lease_watcher,
            ),
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        async with sessions.begin() as db:
            await request_cancel(db, run.id, 1)
        cancelled_run = await asyncio.wait_for(task, timeout=5)
        assert cancelled_run.state == RunState.CANCELLED
        assert cancelled_run.checkpoint_id is not None

        async with sessions.begin() as db:
            followup = await create_run(db, 1, thread_id=run.thread_id, input_text="继续")
        resumed = await execute_text_run(sessions, followup.id, followup_model, resolve_tools=resolve_tools)
        assert executions == ["external_write"]
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        captured = followup_model.seen_messages[0]
        assert "请整理两种方案的比较" in extract_user_texts(captured)
        assert "我先整理已有资料，再比较成本。" in extract_all_text(captured)
        healed = [p for p in extract_tool_returns(captured) if p.tool_call_id == "unclosed-tool-call"]
        assert len(healed) == 1 and healed[0].outcome == "failed"


@pytest.mark.parametrize("previous_success", [False, True])
@pytest.mark.anyio
async def test_queued_cancel_persists_closed_snapshot_and_preserves_question(tmp_path: Path, previous_success: bool) -> None:
    """排队期间即被取消时，终态监听器自动持久化闭合 RunStepSnapshot，后续轮次继承原提问且幂等。"""
    followup_model = ScriptedChatModel(responses=[ai_text("继续处理原问题")])

    async with _cancelled_env(tmp_path) as sessions:
        async with sessions.begin() as db:
            first = await create_run(db, 1, input_text="已完成的问题" if previous_success else "排队时提出的问题")
        if previous_success:
            await execute_text_run(sessions, first.id, ScriptedChatModel(responses=[ai_text("已完成的回答")]))
            async with sessions.begin() as db:
                cancelled = await create_run(db, 1, thread_id=first.thread_id, input_text="排队时提出的问题")
        else:
            cancelled = first

        async with sessions.begin() as db:
            done_cancel = await request_cancel(db, cancelled.id, 1)
            assert done_cancel.state == RunState.CANCELLED
            assert done_cancel.checkpoint_id is not None
            # 重复调用 persist_closed_interrupted_snapshot 幂等返回同一快照
            again = await persist_closed_interrupted_snapshot(db, done_cancel, state=HarnessState())
            assert again is not None and again.id == done_cancel.checkpoint_id

            snaps = list((await db.scalars(select(RunStepSnapshot).where(RunStepSnapshot.run_id == done_cancel.id))).all())
            assert len(snaps) == 1 and snaps[0].node_name == "interrupted"

            followup = await create_run(db, 1, thread_id=first.thread_id, input_text="继续")

        result = await execute_text_run(sessions, followup.id, followup_model)
        assert result.state == RunState.COMPLETED, result.failure_code
        captured = followup_model.seen_messages[0]
        assert "排队时提出的问题" in extract_user_texts(captured)
        assert CANCELLED_CONTEXT_NOTE in extract_all_text(captured)
