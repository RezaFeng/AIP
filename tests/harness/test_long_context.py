# -*- coding: utf-8 -*-
"""验证原生 TieredCompaction（DeduplicateFileReads + SummarizingCompaction）、ClampOversizedMessages 与上下文预算保护。"""

from decimal import Decimal
import os
from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.exceptions import ModelContextWindowExceededError
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.usage import RequestUsage
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunModelFailureReason, RunState
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRunMessage
from app.models.session import AgentSession
from app.services.harness.context import RuntimeRunConfig
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import _workspace_file_key
from app.services.providers.dialects import ProviderContextOverflowError
from app.services.providers.gateway import build_chat_model
from app.services.runs.lifecycle import create_run
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine


def test_context_window_reserves_space_and_computes_compaction_thresholds() -> None:
    """验证上下文窗口为输出与开销预留空间、计算原生 CompactionThreshold 阈值，并拒绝过高的输出预算。"""
    config = RuntimeRunConfig(
        run_id="run",
        owner_id=1,
        thread_id="thread",
        model_id=1,
        tool_names=(),
        context_window=2048,
        max_output_tokens=256,
    )
    assert config.input_budget() == 1280
    trigger, target = config.compaction_thresholds()
    assert trigger == int(1280 * 0.80)
    assert target == int(1280 * 0.55)
    assert 0 < target < trigger < 1280

    too_small = RuntimeRunConfig(
        run_id="run",
        owner_id=1,
        thread_id="thread",
        model_id=1,
        tool_names=(),
        context_window=2048,
        max_output_tokens=1800,
    )
    with pytest.raises(ValueError):
        too_small.input_budget()


def test_workspace_file_key_distinguishes_slices_for_deduplicate_file_reads() -> None:
    """_workspace_file_key 按路径与行切片区分 read_file，按 skill/path/offset 区分 read_skill_file。"""
    k1 = _workspace_file_key(ToolCallPart("read_file", {"path": "/workspace/a.py", "offset": 1, "limit": 50}, "c1"))
    k2 = _workspace_file_key(ToolCallPart("read_file", {"path": "/workspace/a.py", "offset": 51, "limit": 50}, "c2"))
    k3 = _workspace_file_key(ToolCallPart("read_file", {"path": "/workspace/a.py", "offset": 1, "limit": 50}, "c3"))
    assert k1 == k3 and k1 != k2

    sk1 = _workspace_file_key(ToolCallPart("read_skill_file", {"skill": "demo", "path": "references/guide.md", "offset": 0}, "s1"))
    sk2 = _workspace_file_key(ToolCallPart("read_skill_file", {"skill": "demo", "path": "references/guide.md", "offset": 4000}, "s2"))
    sk3 = _workspace_file_key(ToolCallPart("read_skill_file", {"skill": "demo", "path": "references/guide.md"}, "s3"))
    assert sk1 is not None and sk1 == sk3 and sk1 != sk2

    assert _workspace_file_key(ToolCallPart("execute_python", {"code": "print(1)"}, "c4")) is None


@pytest.mark.slow
@pytest.mark.anyio
async def test_native_tiered_compaction_summarizes_and_preserves_visible_messages(tmp_path: Path) -> None:
    """长会话超出 CompactionThreshold 时触发原生 TieredCompaction + SummarizingCompaction，保留原始业务消息且正确拒绝不可能窗口。"""
    engine = create_test_sqlite_engine(tmp_path / "long-context.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="long-owner", password="unused", role=UserRole.USER, status=1, is_deleted=0))
            db.add(
                ProviderConnection(
                    id=1, name="lc-p", name_key="lc-p", kind="openai_chat",
                    base_url="http://localhost:8000/v1", creator_id=1, status=1, is_deleted=0,
                )
            )
            db.add(
                ModelCatalog(
                    id=1, provider_id=1, external_id="small-context", display_name="Small context",
                    verified_capabilities=["text", "tools"], context_window=4096, creator_id=1, status=1, is_deleted=0,
                )
            )
            db.add(
                AgentConfig(
                    id=1, owner_id=1, name="Long context", system_prompt="简洁回答",
                    default_model_id=1, temperature=Decimal("1"), max_output_tokens=256, enabled=True, version=1,
                )
            )
            session = AgentSession(id="a" * 36, owner_id=1, agent_id=1, thread_id="b" * 36, title="长对话", archived=False, version=1)
            db.add(session)

        summary_calls: list[str] = []
        summary_model = ScriptedChatModel(
            handler=lambda msgs, _s, _p: (
                summary_calls.append(extract_all_text(msgs)),
                ai_text("## Intent\n项目编号星河-27。\n## Current state\n历史轮次已压缩。"),
            )[1]
        )
        main_model = ScriptedChatModel(
            handler=lambda msgs, _s, _p: ai_text(
                "已收到",
                usage=RequestUsage(input_tokens=max(20, len(extract_all_text(msgs))), output_tokens=5),
            )
        )

        async def resolve_summary(_db, _run):
            return summary_model

        # 8 轮对话（>12 条消息且总字符超 4096 窗口触发阈值）触发原生 SummarizingCompaction
        inputs = [f"第{idx}轮（项目星河-27）：" + ("背景事实资料内容" * 80) for idx in range(1, 9)]
        completed_runs = []
        for text in inputs:
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    model_id=1,
                    session_id=session.id,
                    thread_id=session.thread_id,
                    agent_config_version=1,
                    agent_system_prompt="简洁回答",
                    agent_temperature=Decimal("1.00"),
                    agent_max_output_tokens=256,
                    input_text=text,
                )
            result = await execute_text_run(sessions, run.id, main_model, resolve_summary_model=resolve_summary)
            assert result.state == RunState.COMPLETED, result.failure_code
            completed_runs.append(result)

        assert len(summary_calls) >= 1
        assert any("星河-27" in prompt for prompt in summary_calls)
        assert all(r.model_call_count >= 1 and r.reported_total_tokens >= 25 for r in completed_runs)

        # 原始业务消息表原样保留，不因内部压缩摘要篡改
        async with sessions() as db:
            messages = list((await db.scalars(select(AgentRunMessage).where(AgentRunMessage.owner_id == 1).order_by(AgentRunMessage.id))).all())
            assert [m.content for m in messages if m.role == "user"] == inputs
            assert [m.content for m in messages if m.role == "assistant"] == ["已收到"] * len(inputs)

        # 输出预留超过模型 context_window 时在模型调用前快速失败
        calls_before = len(main_model.seen_messages)
        async with sessions.begin() as db:
            impossible = await create_run(
                db,
                1,
                agent_id=1,
                model_id=1,
                session_id=session.id,
                thread_id=session.thread_id,
                agent_config_version=1,
                agent_system_prompt="简洁回答",
                agent_temperature=Decimal("1.00"),
                agent_max_output_tokens=3600,
                input_text="输出预算过高",
            )
        rejected = await execute_text_run(sessions, impossible.id, main_model, resolve_summary_model=resolve_summary)
        assert rejected.state == RunState.FAILED
        assert rejected.failure_code == RunModelFailureReason.CONTEXT
        assert len(main_model.seen_messages) == calls_before
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_clamp_oversized_messages_and_deduplicate_file_reads_in_loop(tmp_path: Path) -> None:
    """超大单条用户输入在发往模型前由 ClampOversizedMessages 裁剪，且重复 read_file 在压缩时去重。"""
    engine = create_test_sqlite_engine(tmp_path / "clamp-dedup.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="clamp-u", password="x", role=UserRole.USER, status=1, is_deleted=0))
            db.add(
                ProviderConnection(
                    id=1, name="cp", name_key="cp", kind="openai_chat",
                    base_url="http://localhost:8000/v1", creator_id=1, status=1, is_deleted=0,
                )
            )
            db.add(
                ModelCatalog(
                    id=1, provider_id=1, external_id="clamp-m", display_name="Clamp",
                    verified_capabilities=["text", "tools"], context_window=65536, creator_id=1, status=1, is_deleted=0,
                )
            )
            run_clamp = await create_run(
                db,
                1,
                model_id=1,
                input_text="生成超长输出并继续",
            )

        class _PingArgs(BaseModel):
            note: str

        async def fake_ping(note: str) -> str:
            return f"pong:{note}"

        async def resolve_clamp_tools(_db, _run):
            return resolved_toolset([make_test_tool("ping", fake_ping, args_model=_PingArgs)])

        # 构造超 50k tokens（>250k chars）的单条 ModelResponse TextPart，验证 ClampOversizedMessages 在下一拍发往模型前原地裁剪
        oversized_response = ModelResponse(
            parts=[
                TextPart(content="HEADER-MARK-" + ("X" * 260_000) + "-TAIL-MARK"),
                ToolCallPart(tool_name="ping", args={"note": "ok"}, tool_call_id="call-clamp-1"),
            ]
        )
        model = ScriptedChatModel(responses=[oversized_response, ai_text("已处理裁剪后的历史")])
        done = await execute_text_run(sessions, run_clamp.id, model, resolve_tools=resolve_clamp_tools)
        assert done.state == RunState.COMPLETED
        sent_text = extract_all_text(model.seen_messages[1])
        assert len(sent_text) < 100_000
        assert "HEADER-MARK-" in sent_text and "-TAIL-MARK" in sent_text

        # 重复 read_file 场景在触发压缩阈值时由 TieredCompaction 首层 DeduplicateFileReads 处理
        class _ReadArgs(BaseModel):
            path: str

        async def fake_read_file(path: str) -> str:
            return f"FILE({path}):" + ("LINE_CONTENT_" * 400)

        async def resolve_tools(_db, _run):
            return resolved_toolset([make_test_tool("read_file", fake_read_file, args_model=_ReadArgs)])

        async with sessions.begin() as db:
            db.add(
                ModelCatalog(
                    id=2, provider_id=1, external_id="small-dedup", display_name="SmallDedup",
                    verified_capabilities=["text", "tools"], context_window=4096, creator_id=1, status=1, is_deleted=0,
                )
            )
            run_dedup = await create_run(db, 1, model_id=2, input_text="读取两次同一文件")

        dedup_model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "r1", "name": "read_file", "args": {"path": "/workspace/spec.md"}}]),
                ai_tool_calls([{"id": "r2", "name": "read_file", "args": {"path": "/workspace/spec.md"}}]),
                ai_text("已完成读取。"),
            ]
        )
        dedup_done = await execute_text_run(sessions, run_dedup.id, dedup_model, resolve_tools=resolve_tools)
        assert dedup_done.state == RunState.COMPLETED
        # 第三拍中早先一次重复读取已被 DeduplicateFileReads 折叠替换
        third_beat_text = extract_all_text(dedup_model.seen_messages[-1])
        assert third_beat_text.count("FILE(/workspace/spec.md):") == 1
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: ProviderContextOverflowError("context length exceeded"),
        lambda: ModelContextWindowExceededError("test-model", "window exceeded"),
    ],
)
@pytest.mark.anyio
async def test_provider_context_overflow_maps_to_context_window_exceeded(tmp_path: Path, exc_factory) -> None:
    """上游抛出 ProviderContextOverflowError 或 ModelContextWindowExceededError 统一落态为 context_window_exceeded。"""
    engine = create_test_sqlite_engine(tmp_path / "overflow.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="ov", password="x", role=UserRole.USER, status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="触发溢出")
        failed = await execute_text_run(sessions, run.id, ScriptedChatModel(responses=[exc_factory()]))
        assert failed.state == RunState.FAILED
        assert failed.failure_code == RunModelFailureReason.CONTEXT
    finally:
        await engine.dispose()


@pytest.mark.skipif(os.environ.get("YPOINT_TEST_OLLAMA_M4_LONG") != "1", reason="需显式启用真实长会话验收")
@pytest.mark.e2e
@pytest.mark.anyio
async def test_live_ollama_long_session_summary(tmp_path: Path) -> None:
    """真实模型在小窗口内摘要旧消息，保留业务历史并继续回答。"""
    engine = create_test_sqlite_engine(tmp_path / "live-long.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    first_input = "请记住项目代号 ALPHA-42。下面是测试填充资料：" + "甲乙丙丁" * 250
    second_input = "请只回答之前的项目代号。下面是另一批测试填充资料：" + "戊己庚辛" * 250
    try:
        async with sessions.begin() as db:
            db.add_all(
                [
                    Admin(id=1, username="m4-long", password="unused", role=UserRole.USER, status=1, is_deleted=0),
                    AgentConfig(
                        id=1, owner_id=1, name="Long context", system_prompt="保留项目代号并简短回答。",
                        default_model_id=1, temperature=Decimal("0"), max_output_tokens=256, enabled=True, version=1,
                    ),
                    ProviderConnection(
                        id=1, name="long-ollama", name_key="long-ollama", kind="openai_chat",
                        base_url="http://127.0.0.1:11434/v1", first_token_timeout_seconds=120, creator_id=1, status=1, is_deleted=0,
                    ),
                    ModelCatalog(
                        id=1, provider_id=1, external_id="gemma4", display_name="Gemma4",
                        verified_capabilities=["text"], context_window=2048, creator_id=1, status=1, is_deleted=0,
                    ),
                    AgentSession(id="e" * 36, owner_id=1, agent_id=1, thread_id="f" * 36, title="真实长会话", archived=False, version=1),
                ],
            )
        async with sessions() as db:
            model = build_chat_model(await db.get(ModelCatalog, 1), await db.get(ProviderConnection, 1))
        for text in (first_input, second_input):
            async with sessions.begin() as db:
                run = await create_run(
                    db, 1, agent_id=1, model_id=1, session_id="e" * 36, thread_id="f" * 36,
                    agent_config_version=1, agent_system_prompt="保留项目代号并简短回答。",
                    agent_temperature=Decimal("0"), agent_max_output_tokens=256, input_text=text,
                )
            result = await execute_text_run(sessions, run.id, model, timeout_seconds=120)
            assert result.state == RunState.COMPLETED, result.failure_code
        async with sessions() as db:
            messages = list((await db.scalars(select(AgentRunMessage).where(AgentRunMessage.owner_id == 1).order_by(AgentRunMessage.id))).all())
            assert "ALPHA-42" in [item.content for item in messages if item.role == "assistant"][-1]
    finally:
        await engine.dispose()
