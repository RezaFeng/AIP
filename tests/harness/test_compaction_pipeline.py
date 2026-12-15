# -*- coding: utf-8 -*-
"""5 层上下文压缩流水线、零失忆 ClearToolResults(keep_turns=0)、原生溢出自愈与 CompactOnRequest 单测。"""

from pathlib import Path

import pytest
from pydantic_ai.messages import (
    ModelRequest,
    ModelResponse,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai_harness.compaction import ClearToolResults

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.services.harness.context import RuntimeRunConfig
from app.services.harness.engine import execute_text_run
from app.services.providers.dialects import ProviderContextOverflowError
from app.services.runs.lifecycle import create_run
from app.services.tools.assembly import finalize_resolved_toolset
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_tool,
)
from tests.support.v2 import TestUserSpec, v2_test_env


def test_unknown_context_window_does_not_guess_64k_threshold() -> None:
    cfg = RuntimeRunConfig(
        run_id="r1",
        owner_id=1,
        thread_id="t1",
        model_id=1,
        tool_names=(),
        context_window=None,
    )
    assert cfg.compaction_thresholds() == (None, None)
    assert cfg.compaction_keep_tokens() == 16_000


def test_clear_tool_results_keep_turns_zero_never_wipes_current_turn() -> None:
    """验证 keep_turns=0 只清理已完成历史轮次的旧工具结果，绝不清空当前轮正在精读的 read_file 结果。"""
    messages = [
        # 历史第 1 轮（已完成）
        ModelRequest(parts=[UserPromptPart(content="第一轮问题")]),
        ModelResponse(parts=[ToolCallPart(tool_name="read_file", args={"path": "old.txt"}, tool_call_id="c-old")]),
        ModelRequest(parts=[ToolReturnPart(tool_name="read_file", content="旧内容" * 3000, tool_call_id="c-old")]),
        ModelResponse(parts=[]),
        # 当前第 2 轮（进行中，多段连续 read_file）
        ModelRequest(parts=[UserPromptPart(content="请审核完整施工方案")]),
        ModelResponse(parts=[ToolCallPart(tool_name="read_file", args={"path": "plan.txt", "offset": 1}, tool_call_id="c-cur-1")]),
        ModelRequest(parts=[ToolReturnPart(tool_name="read_file", content="当前轮第一段" * 1000, tool_call_id="c-cur-1")]),
        ModelResponse(parts=[ToolCallPart(tool_name="read_file", args={"path": "plan.txt", "offset": 201}, tool_call_id="c-cur-2")]),
        ModelRequest(parts=[ToolReturnPart(tool_name="read_file", content="当前轮第二段" * 1000, tool_call_id="c-cur-2")]),
    ]
    clearer = ClearToolResults(keep_turns=0, min_clear_tokens=100)
    boundary = clearer._kept_turns_start(messages, 0)
    older = messages[:boundary]
    kept = messages[boundary:]
    assert any(isinstance(p, ToolReturnPart) and p.tool_call_id == "c-old" for m in older for p in m.parts)
    assert all(
        cid in {p.tool_call_id for m in kept for p in m.parts if isinstance(p, ToolReturnPart)}
        for cid in ("c-cur-1", "c-cur-2")
    )


@pytest.mark.anyio
async def test_reactive_overflow_compaction_recovers_and_compact_context_is_control_tool(tmp_path: Path) -> None:
    """验证上游抛出 ProviderContextOverflowError 时自动触发原生压缩重发直至完成，且 compact_context 工具可用。"""
    async with v2_test_env(
        tmp_path,
        db_name="compaction-overflow.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="处理超长文档并测试溢出自愈")

        async def fetch_chunk(idx: int) -> str:
            return f"第{idx}章施工参数详情：" + ("混凝土强度C30立杆间距900mm。" * 800)

        chunk_tool = make_test_tool("fetch_chunk", fetch_chunk)
        state = {"step": 0, "overflowed_once": False}

        def on_model(messages, _settings, params):
            state["step"] += 1
            # 确认 CompactOnRequest 注册了 compact_context 工具
            tool_names = {t.name for t in getattr(params, "function_tools", ())}
            if state["step"] == 1:
                assert "compact_context" in tool_names
                return ai_tool_calls([{"id": "tc-1", "name": "fetch_chunk", "args": {"idx": 1}}])
            if state["step"] in (2, 3, 4):
                idx = state["step"]
                return ai_tool_calls([{"id": f"tc-{idx}", "name": "fetch_chunk", "args": {"idx": idx}}])
            if state["step"] == 5 and not state["overflowed_once"]:
                state["overflowed_once"] = True
                # 模拟未知窗口模型真实撞墙，抛出 ProviderContextOverflowError（继承 ModelContextWindowExceededError）
                raise ProviderContextOverflowError("maximum context length exceeded")
            # 溢出压缩重发后成功返回（注意 SummarizingCompaction 摘要调用也会经过本模型或 summary_model）
            if len(messages) == 1 and "context summarization assistant" in str(messages[0]):
                return ai_text("## Current state\n已读取第1~4章施工参数。")
            returns = extract_tool_returns(messages)
            assert state["overflowed_once"] is True
            return ai_text(f"溢出自愈后完成审核（可见工具返回数={len(returns)}）")

        async def resolve_tools(_db, _run):
            fin = finalize_resolved_toolset(
                sessions=env.sessions,
                run=_run,
                lease_token=_run.lease_token or "",
                tools=[chunk_tool],
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        done = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
        )
        assert done.state == RunState.COMPLETED, done.failure_code
        assert state["overflowed_once"] is True
