# -*- coding: utf-8 -*-
"""验证 Harness 未知工具自愈、中断闭合快照连续性、自动交付物可见性与流式超时保护。"""

import asyncio
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, UserPromptPart
from pydantic_ai.models.function import DeltaThinkingPart, DeltaToolCall
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunStepSnapshot
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.harness.state import CANCELLED_CONTEXT_NOTE, HarnessState, close_interrupted_messages
from app.services.runtime.steps import (
    load_snapshot_messages,
    persist_closed_interrupted_snapshot,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import (
    create_run,
    request_cancel,
)
from app.services.runtime.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.sandbox.compute import SandboxExecResult
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.sessions.protocol import load_session_message_details, load_session_messages_page
from app.services.tools.bindings import finalize_resolved_toolset
from app.services.worker.admission import make_single_run_cancel_watcher
from tests.support.artifacts import StaticCodeSandbox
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
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine, seed_model, v2_test_env

pytestmark = pytest.mark.slow


def _make_settings(tmp_path: Path) -> AppSettings:
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    return AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_dir)),
    )


class _EchoNoteArgs(BaseModel):
    text: str


class _WriteGuardedArgs(BaseModel):
    note: str


@pytest.mark.anyio
async def test_unknown_tool_name_returns_self_healing_error_without_failing_run(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    engine = create_test_sqlite_engine(tmp_path / "unknown-tool.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-unknown", owner_id=1, agent_id=1, thread_id="t-unknown", title="demo"))
            run = await create_run(
                db,
                1,
                input_text="check sandbox",
                agent_id=1,
                session_id="s-unknown",
                thread_id="t-unknown",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        async def resolve_tools(_db, _active_run: AgentRun):
            async def echo_note(text: str) -> str:
                return f"echo:{text}"

            return resolved_toolset([make_test_tool("echo_note", echo_note, args_model=_EchoNoteArgs)])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "c-bad", "name": "bash", "args": {"command": "ls"}}]),
                ai_tool_calls([{"id": "c-good", "name": "echo_note", "args": {"text": "ok"}}]),
                ai_text("已自动修正并完成调用"),
            ]
        )
        result = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools, settings=settings)
        assert result.state == RunState.COMPLETED
        assert len(model.seen_messages) == 3
        beat2_last = extract_tool_returns(model.seen_messages[1])[-1]
        assert beat2_last.outcome != "success" and beat2_last.tool_call_id == "c-bad"
        assert "bash" in str(beat2_last.content) and "echo_note" in str(beat2_last.content)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_incomplete_multi_step_runs_close_snapshot_and_preserve_tool_history(tmp_path: Path) -> None:
    """多步工具失败 + 排队取消后，ACID 闭合快照完整保留已执行工具历史并可供下一轮直接衔接。"""
    settings = _make_settings(tmp_path)
    engine = create_test_sqlite_engine(tmp_path / "tape-heal.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-tape", owner_id=1, agent_id=1, thread_id="t-tape", title="demo"))

        async def resolve_tools(_db, _active_run: AgentRun):
            async def record_draft(text: str) -> str:
                return f"saved:{text}"

            return resolved_toolset([make_test_tool("record_draft", record_draft, args_model=_EchoNoteArgs)])

        async with sessions.begin() as db:
            run1 = await create_run(
                db,
                1,
                input_text="先检查环境",
                agent_id=1,
                session_id="s-tape",
                thread_id="t-tape",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        r1 = await execute_text_run(sessions, run1.id, ScriptedChatModel(responses=[ai_text("环境正常")]), resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.COMPLETED

        async with sessions.begin() as db:
            run2 = await create_run(
                db,
                1,
                input_text="写红楼梦大纲并暂存报告",
                agent_id=1,
                session_id="s-tape",
                thread_id="t-tape",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_fail = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "tc-outline", "name": "record_draft", "args": {"text": "红楼梦时代背景大纲"}}]),
                ai_tool_calls([{"id": "tc-stage", "name": "record_draft", "args": {"text": "draft_report.md"}}]),
                ai_text("unused"),
            ],
            fail_on_call=3,
            fail_exc=RuntimeError("upstream stream dropped"),
        )
        r2 = await execute_text_run(sessions, run2.id, model_fail, resolve_tools=resolve_tools, settings=settings)
        assert r2.state == RunState.FAILED

        async with sessions.begin() as db:
            run3 = await create_run(
                db,
                1,
                input_text="误触先停一下",
                agent_id=1,
                session_id="s-tape",
                thread_id="t-tape",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            await request_cancel(db, run3.id, 1)

        async with sessions.begin() as db:
            run4 = await create_run(
                db,
                1,
                input_text="继续",
                agent_id=1,
                session_id="s-tape",
                thread_id="t-tape",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_resume = ScriptedChatModel(responses=[ai_text("已衔接大纲并继续完成")])
        r4 = await execute_text_run(sessions, run4.id, model_resume, resolve_tools=resolve_tools, settings=settings)
        assert r4.state == RunState.COMPLETED
        seen = model_resume.seen_messages[0]
        tool_ids = [p.tool_call_id for p in extract_tool_returns(seen)]
        assert "tc-outline" in tool_ids and "tc-stage" in tool_ids
        human_texts = extract_user_texts(seen)
        assert "写红楼梦大纲并暂存报告" in human_texts and "误触先停一下" in human_texts and human_texts[-1] == "继续"
        async with sessions() as db:
            sess = await db.get(AgentSession, "s-tape")
            assert sess is not None and sess.committed_checkpoint_id == r4.checkpoint_id
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_cancelled_interrupt_dangling_tool_call_heals_cleanly(tmp_path: Path) -> None:
    """处于审批中断态的运行被取消后，闭合快照为悬空调用补写 failed ToolReturnPart，续跑正常完成。"""
    settings = _make_settings(tmp_path)
    engine = create_test_sqlite_engine(tmp_path / "dangling-heal.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-hang", owner_id=1, agent_id=1, thread_id="t-hang", title="demo"))

        async def resolve_tools(_db, _active_run: AgentRun):
            async def write_guarded(note: str) -> str:
                return f"wrote:{note}"

            guarded = make_test_tool(
                "write_guarded",
                write_guarded,
                args_model=_WriteGuardedArgs,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
            )
            return resolved_toolset([guarded], interrupt_on={"write_guarded": True})

        async with sessions.begin() as db:
            run1 = await create_run(
                db,
                1,
                input_text="请执行审批写入",
                agent_id=1,
                session_id="s-hang",
                thread_id="t-hang",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_wait = ScriptedChatModel(responses=[ai_tool_calls([{"id": "tc-dangling", "name": "write_guarded", "args": {"note": "v1"}}])])
        r1 = await execute_text_run(sessions, run1.id, model_wait, resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.INTERRUPTED

        async with sessions.begin() as db:
            await request_cancel(db, run1.id, 1)
            run2 = await create_run(
                db,
                1,
                input_text="继续",
                agent_id=1,
                session_id="s-hang",
                thread_id="t-hang",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        model_next = ScriptedChatModel(responses=[ai_text("已识别上一轮未执行的写入并安全继续")])
        r2 = await execute_text_run(sessions, run2.id, model_next, resolve_tools=resolve_tools, settings=settings)
        assert r2.state == RunState.COMPLETED
        healed = [p for p in extract_tool_returns(model_next.seen_messages[0]) if p.tool_call_id == "tc-dangling"]
        assert len(healed) == 1 and healed[0].outcome == "failed"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_streamed_run_delivery_exposes_auto_published_artifacts_in_session_messages(tmp_path: Path) -> None:
    """/workspace/output/ 自动发布的 READY 交付物在 load_session_messages_page 与 details 中完整可见。"""
    settings = _make_settings(tmp_path)
    register_ag_ui_delivery_hook()
    engine = create_test_sqlite_engine(tmp_path / "agui-delivery.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    provider = StaticCodeSandbox([SandboxExecResult(0, "ok", "", False, False, 5)])
    manager = provider.manager(settings=settings)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-agui", owner_id=1, agent_id=1, thread_id="t-agui", title="demo"))
            run = await create_run(
                db,
                1,
                input_text="生成报告文件",
                agent_id=1,
                model_id=1,
                session_id="s-agui",
                thread_id="t-agui",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )

        async def resolve_tools(_db, active_run: AgentRun):
            ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=active_run, settings=settings)
            ws_cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)

            async def emit_output() -> str:
                await ws_cap.workspace.write_bytes("/workspace/output/report.md", "# 报告正文\n".encode("utf-8"))
                return "wrote /workspace/output/report.md"

            fin = finalize_resolved_toolset(
                tools=[make_test_tool("emit_output", emit_output)],
                interrupt_on={},
                settings=settings,
                capabilities=(ws_cap,),
            )
            assert not isinstance(fin, str)
            return fin

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "tc-out", "name": "emit_output", "args": {}}]),
                ai_text("报告已生成，请查收下载。"),
            ]
        )
        result = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools, settings=settings)
        assert result.state == RunState.COMPLETED

        async with sessions() as db:
            sess = await db.get(AgentSession, "s-agui")
            assert sess is not None
            page = await load_session_messages_page(db, sess, 1)
            details = await load_session_message_details(db, "s-agui", 1)

        assistants = [m for m in page.items if m.role == "assistant"]
        assert len(assistants) == 1
        assert len(assistants[0].artifacts) == 1
        assert assistants[0].artifacts[0].filename == "report.md"
        assert assistants[0].artifacts[0].available is True
        assert any(d["artifacts"] and d["artifacts"][0]["filename"] == "report.md" for d in details.values())
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_pre_stream_model_error_and_attachments_preserved_on_continue(tmp_path: Path) -> None:
    """首拍模型失败时，闭合快照保留已注入的用户附件正文与原提问，下一轮继续时模型可直接看到。"""
    settings = _make_settings(tmp_path)
    engine = create_test_sqlite_engine(tmp_path / "pre-stream-error.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        doc_bytes = "# 合同摘录\n第三条：违约金为合同总额5%。\n".encode("utf-8")
        doc_key = "c" * 32
        await write_bytes_blob(doc_key, doc_bytes, settings=settings.artifact)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-pre-in", owner_id=1, agent_id=1, thread_id="t-pre-in", title="in-tape"))
            upload_art = Artifact(
                id="u-contract-1",
                owner_id=1,
                run_id=None,
                source=ArtifactOrigin.UPLOAD,
                state="ready",
                filename="contract.md",
                media_type="text/markdown",
                byte_size=len(doc_bytes),
                sha256=hashlib.sha256(doc_bytes).hexdigest(),
                storage_key=doc_key,
                status=1,
                is_deleted=0,
            )
            db.add(upload_art)
            run_in = await create_run(
                db,
                1,
                input_text="请核对违约责任第三条",
                agent_id=1,
                session_id="s-pre-in",
                thread_id="t-pre-in",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_in.id))
            db.add(
                AgentMessageAttachment(
                    message_id=msg_id,
                    artifact_id=upload_art.id,
                    position=0,
                    filename=upload_art.filename,
                    media_type=upload_art.media_type,
                    byte_size=upload_art.byte_size,
                    included_in_context=True,
                )
            )

        r_in = await execute_text_run(
            sessions,
            run_in.id,
            ScriptedChatModel(responses=[ai_text("unused")], fail_on_call=1, fail_exc=RuntimeError("upstream stream dropped")),
            settings=settings,
        )
        assert r_in.state == RunState.FAILED and r_in.tool_call_count == 0

        async with sessions.begin() as db:
            followup = await create_run(
                db,
                1,
                input_text="继续",
                agent_id=1,
                session_id="s-pre-in",
                thread_id="t-pre-in",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_ok = ScriptedChatModel(responses=[ai_text("第三条违约金为合同总额5%。")])
        res = await execute_text_run(sessions, followup.id, model_ok, settings=settings)
        assert res.state == RunState.COMPLETED
        seen = model_ok.seen_messages[0]
        seen_text = extract_all_text(seen)
        assert "违约金为合同总额5%" in seen_text
        assert "请核对违约责任第三条" in extract_user_texts(seen)
        assert any(isinstance(m, ModelResponse) and "上一轮运行未正常结束" in (m.text or "") for m in seen)
        assert extract_user_texts([seen[-1]]) == ["继续"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_mid_stream_multi_beat_error_and_timeout_flush_partial_text(tmp_path: Path) -> None:
    """多拍流式中断与超时均把已流式输出的半段正文写入闭合快照供下一轮续写。"""
    settings = _make_settings(tmp_path)
    call_count = 0

    async def _multi_beat_stream(_messages, _info):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            yield "我先调用工具核对配置。"
            yield {0: DeltaToolCall(name="check_cfg", json_args=json.dumps({"text": "ok"}), tool_call_id="tc-check-1")}
            return
        yield "配置核对完毕：第一项正常，第二项存在"
        raise RuntimeError("upstream stream reset")

    async def _hanging_stream(_messages, _info):
        yield "已输出的前半段结论"
        await asyncio.Event().wait()

    async with v2_test_env(
        tmp_path,
        db_name="mid-stream-resilience.db",
        users=(TestUserSpec(id=1, username="tester", role=UserRole.ADMIN),),
        login_users=False,
    ) as env:
        sessions = env.sessions
        async with sessions.begin() as db:
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-multi", owner_id=1, agent_id=1, thread_id="t-multi", title="multi"))
            db.add(AgentSession(id="s-to", owner_id=1, agent_id=1, thread_id="t-to", title="timeout"))

        async def resolve_tools(_db, _active_run: AgentRun):
            async def check_cfg(text: str) -> str:
                return f"checked:{text}"

            return resolved_toolset([make_test_tool("check_cfg", check_cfg, args_model=_EchoNoteArgs)])

        # 1) 多拍第二拍中途断流
        async with sessions.begin() as db:
            run1 = await create_run(
                db,
                1,
                input_text="请帮我核对并总结配置项",
                agent_id=1,
                session_id="s-multi",
                thread_id="t-multi",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        r1 = await execute_text_run(sessions, run1.id, ScriptedChatModel(stream_factory=_multi_beat_stream), resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.FAILED

        async with sessions.begin() as db:
            run2 = await create_run(
                db,
                1,
                input_text="继续",
                agent_id=1,
                session_id="s-multi",
                thread_id="t-multi",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_ok1 = ScriptedChatModel(responses=[ai_text("第二项存在超时风险，已补齐结论。")])
        r2 = await execute_text_run(sessions, run2.id, model_ok1, resolve_tools=resolve_tools, settings=settings)
        assert r2.state == RunState.COMPLETED
        seen1 = model_ok1.seen_messages[0]
        assert any(p.tool_call_id == "tc-check-1" for p in extract_tool_returns(seen1))
        assert "配置核对完毕：第一项正常，第二项存在" in extract_all_text(seen1)

        # 2) 流式超时保留前半段正文
        async with sessions.begin() as db:
            run_to = await create_run(
                db,
                1,
                input_text="请分析季度营收波动",
                agent_id=1,
                session_id="s-to",
                thread_id="t-to",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        r_to = await execute_text_run(
            sessions,
            run_to.id,
            ScriptedChatModel(stream_factory=_hanging_stream),
            timeout_seconds=0.35,
            cancel_poll_seconds=0.05,
            cancel_watcher=make_single_run_cancel_watcher,
            settings=settings,
        )
        assert r_to.state == RunState.TIMED_OUT

        async with sessions.begin() as db:
            run_to2 = await create_run(
                db,
                1,
                input_text="继续",
                agent_id=1,
                session_id="s-to",
                thread_id="t-to",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
        model_ok2 = ScriptedChatModel(responses=[ai_text("后半段结论如下")])
        r_to2 = await execute_text_run(sessions, run_to2.id, model_ok2, settings=settings)
        assert r_to2.state == RunState.COMPLETED
        seen_to = extract_all_text(model_ok2.seen_messages[0])
        assert "请分析季度营收波动" in seen_to and "已输出的前半段结论" in seen_to


def test_close_interrupted_messages_closes_dangling_calls_and_appends_state_notes() -> None:
    """close_interrupted_messages 闭合未完成工具调用并按终态写入取消/失败收尾说明。"""
    base = [
        ModelRequest(parts=[UserPromptPart(content="请分析报告")]),
        ModelResponse(parts=[TextPart(content="先调用工具。"), ToolCallPart("lookup", {}, "tc-1")]),
    ]

    cancelled = close_interrupted_messages(base, state=RunState.CANCELLED, partial_text="部分已流式正文")
    returns = extract_tool_returns(cancelled)
    assert len(returns) == 1 and returns[0].tool_call_id == "tc-1" and returns[0].outcome == "failed"
    assert isinstance(cancelled[-1], ModelResponse)
    assert "部分已流式正文" in (cancelled[-1].text or "")
    assert CANCELLED_CONTEXT_NOTE in (cancelled[-1].text or "")

    failed = close_interrupted_messages(base, state=RunState.FAILED, failure_code="model_error")
    assert isinstance(failed[-1], ModelResponse)
    assert "model_error" in (failed[-1].text or "")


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

    async with v2_test_env(
        tmp_path,
        db_name=f"stream-{mode}.db",
        users=(TestUserSpec(id=1, username="cancelled-1", role=UserRole.USER),),
        login_users=False,
    ) as env:
        sessions = env.sessions
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="请比较甲乙两种方案")
        task = asyncio.create_task(
            execute_text_run(
                sessions,
                run.id,
                streaming_model,
                cancel_poll_seconds=0.05,
                cancel_watcher=make_single_run_cancel_watcher,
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
            assert [m.role for m in (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id).order_by(AgentRunMessage.id))).all()] == [
                MessageRole.USER
            ]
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
    async with v2_test_env(
        tmp_path,
        db_name="mid-tool-cancel.db",
        users=(TestUserSpec(id=1, username="cancelled-1", role=UserRole.USER),),
        login_users=False,
    ) as env:
        sessions = env.sessions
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
                cancel_poll_seconds=0.05,
                cancel_watcher=make_single_run_cancel_watcher,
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
    engine = create_test_sqlite_engine(tmp_path / f"queued-cancel-{previous_success}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="cancelled-1", password="unused", role=UserRole.USER))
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
    finally:
        await engine.dispose()
