# -*- coding: utf-8 -*-
"""验证 Harness 未知工具自愈、中断闭合快照连续性、自动交付物可见性与流式超时保护。"""

import asyncio
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.messages import ModelResponse
from pydantic_ai.models.function import DeltaToolCall
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run, request_cancel
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.sessions.protocol import load_session_message_details, load_session_messages_page
from app.services.tools.assembly import finalize_resolved_toolset
from app.services.worker.lease import make_single_run_lease_watcher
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
from tests.support.v2 import create_test_sqlite_engine, seed_model

pytestmark = pytest.mark.slow


def _make_settings(tmp_path: Path) -> AppSettings:
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    return AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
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
                db, 1, input_text="check sandbox", agent_id=1, session_id="s-unknown", thread_id="t-unknown",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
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
                db, 1, input_text="先检查环境", agent_id=1, session_id="s-tape", thread_id="t-tape",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        r1 = await execute_text_run(sessions, run1.id, ScriptedChatModel(responses=[ai_text("环境正常")]), resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.COMPLETED

        async with sessions.begin() as db:
            run2 = await create_run(
                db, 1, input_text="写红楼梦大纲并暂存报告", agent_id=1, session_id="s-tape", thread_id="t-tape",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        model_fail = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "tc-outline", "name": "record_draft", "args": {"text": "红楼梦时代背景大纲"}}]),
                ai_tool_calls([{"id": "tc-stage", "name": "record_draft", "args": {"text": "draft_report.md"}}]),
                ai_text("unused"),
            ],
            fail_on_call=3,
        )
        r2 = await execute_text_run(sessions, run2.id, model_fail, resolve_tools=resolve_tools, settings=settings)
        assert r2.state == RunState.FAILED

        async with sessions.begin() as db:
            run3 = await create_run(
                db, 1, input_text="误触先停一下", agent_id=1, session_id="s-tape", thread_id="t-tape",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            await request_cancel(db, run3.id, 1)

        async with sessions.begin() as db:
            run4 = await create_run(
                db, 1, input_text="继续", agent_id=1, session_id="s-tape", thread_id="t-tape",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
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
                "write_guarded", write_guarded, args_model=_WriteGuardedArgs,
                requires_approval=True, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL,
            )
            return resolved_toolset([guarded], interrupt_on={"write_guarded": True})

        async with sessions.begin() as db:
            run1 = await create_run(
                db, 1, input_text="请执行审批写入", agent_id=1, session_id="s-hang", thread_id="t-hang",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        model_wait = ScriptedChatModel(responses=[ai_tool_calls([{"id": "tc-dangling", "name": "write_guarded", "args": {"note": "v1"}}])])
        r1 = await execute_text_run(sessions, run1.id, model_wait, resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.INTERRUPTED

        async with sessions.begin() as db:
            await request_cancel(db, run1.id, 1)
            run2 = await create_run(
                db, 1, input_text="继续", agent_id=1, session_id="s-hang", thread_id="t-hang",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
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
                db, 1, input_text="生成报告文件", agent_id=1, model_id=1, session_id="s-agui", thread_id="t-agui",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
                agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
            )

        async def resolve_tools(_db, active_run: AgentRun):
            ws_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=active_run, settings=settings)
            ws_cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)

            async def emit_output() -> str:
                await ws_cap.workspace.write_bytes("/workspace/output/report.md", "# 报告正文\n".encode("utf-8"))
                return "wrote /workspace/output/report.md"

            fin = finalize_resolved_toolset(
                sessions=sessions,
                run=active_run,
                lease_token=active_run.lease_token or "",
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
        (Path(settings.artifact.storage_dir) / doc_key).write_bytes(doc_bytes)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-pre-in", owner_id=1, agent_id=1, thread_id="t-pre-in", title="in-tape"))
            upload_art = Artifact(
                id="u-contract-1", owner_id=1, run_id=None, source=ArtifactOrigin.UPLOAD, state="ready",
                filename="contract.md", media_type="text/markdown", byte_size=len(doc_bytes),
                sha256=hashlib.sha256(doc_bytes).hexdigest(), storage_key=doc_key, status=1, is_deleted=0,
            )
            db.add(upload_art)
            run_in = await create_run(
                db, 1, input_text="请核对违约责任第三条", agent_id=1, session_id="s-pre-in", thread_id="t-pre-in",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_in.id))
            db.add(
                AgentMessageAttachment(
                    message_id=msg_id, artifact_id=upload_art.id, position=0, filename=upload_art.filename,
                    media_type=upload_art.media_type, byte_size=upload_art.byte_size, included_in_context=True,
                )
            )

        r_in = await execute_text_run(
            sessions, run_in.id, ScriptedChatModel(responses=[ai_text("unused")], fail_on_call=1), settings=settings
        )
        assert r_in.state == RunState.FAILED and r_in.tool_call_count == 0

        async with sessions.begin() as db:
            followup = await create_run(
                db, 1, input_text="继续", agent_id=1, session_id="s-pre-in", thread_id="t-pre-in",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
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
    engine = create_test_sqlite_engine(tmp_path / "mid-stream-resilience.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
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

    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role=UserRole.ADMIN))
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
                db, 1, input_text="请帮我核对并总结配置项", agent_id=1, session_id="s-multi", thread_id="t-multi",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        r1 = await execute_text_run(sessions, run1.id, ScriptedChatModel(stream_factory=_multi_beat_stream), resolve_tools=resolve_tools, settings=settings)
        assert r1.state == RunState.FAILED

        async with sessions.begin() as db:
            run2 = await create_run(
                db, 1, input_text="继续", agent_id=1, session_id="s-multi", thread_id="t-multi",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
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
                db, 1, input_text="请分析季度营收波动", agent_id=1, session_id="s-to", thread_id="t-to",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        r_to = await execute_text_run(
            sessions, run_to.id, ScriptedChatModel(stream_factory=_hanging_stream),
            timeout_seconds=0.35, lease_seconds=2, poll_seconds=0.05, lease_watcher=make_single_run_lease_watcher, settings=settings,
        )
        assert r_to.state == RunState.TIMED_OUT

        async with sessions.begin() as db:
            run_to2 = await create_run(
                db, 1, input_text="继续", agent_id=1, session_id="s-to", thread_id="t-to",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
        model_ok2 = ScriptedChatModel(responses=[ai_text("后半段结论如下")])
        r_to2 = await execute_text_run(sessions, run_to2.id, model_ok2, settings=settings)
        assert r_to2.state == RunState.COMPLETED
        seen_to = extract_all_text(model_ok2.seen_messages[0])
        assert "请分析季度营收波动" in seen_to and "已输出的前半段结论" in seen_to
    finally:
        await engine.dispose()
