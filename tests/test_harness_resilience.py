import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, create_run, request_cancel
from app.services.sessions.history import load_session_message_details, public_history
from app.services.tools.builtin.session_files import publish_workspace_file_tool
from app.services.tools.builtin.workspace import (
    edit_workspace_file_tool,
    read_workspace_file_tool,
    write_workspace_file_tool,
)
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.registry import ToolContext, ToolSpec, attach_tool_spec
from app.services.sandbox.sessions import SandboxSessionManager


class ScriptedChatModel(FakeMessagesListChatModel):
    seen_messages: list[list[Any]] = []
    fail_on_call: int | None = None

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen_messages.append(list(messages))
        if self.fail_on_call is not None and len(self.seen_messages) == self.fail_on_call:
            raise RuntimeError("upstream stream dropped")
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


def _make_settings(tmp_path: Path) -> AppSettings:
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    return AppSettings(
        run=RunRuntimeSettings(checkpoint_sqlite_path=tmp_path / "checkpoints.sqlite", secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_dir)),
    )


def test_unknown_tool_name_returns_self_healing_error_without_failing_run(tmp_path: Path) -> None:
    db_path = tmp_path / "unknown-tool.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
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

            async def resolve_tools(_db, active_run: AgentRun):
                @tool("echo_note", description="回显便签内容")
                async def echo_note(text: str) -> str:
                    return f"echo:{text}"

                attach_tool_spec(
                    echo_note,
                    ToolSpec(
                        name="echo_note",
                        factory=lambda _c: echo_note,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                    ),
                )
                return [echo_note], {}

            model = ScriptedChatModel(
                responses=[
                    AIMessage(content="", tool_calls=[{"id": "c-bad", "name": "bash", "args": {"command": "ls"}}]),
                    AIMessage(content="", tool_calls=[{"id": "c-good", "name": "echo_note", "args": {"text": "ok"}}]),
                    AIMessage(content="已自动修正并完成调用"),
                ]
            )
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert result.state == RunState.COMPLETED
            assert len(model.seen_messages) == 3
            beat2_last = model.seen_messages[1][-1]
            assert isinstance(beat2_last, ToolMessage)
            assert beat2_last.status == "error"
            assert beat2_last.tool_call_id == "c-bad"
            assert "bash" in str(beat2_last.content)
            assert "echo_note" in str(beat2_last.content)
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_incomplete_multi_step_runs_heal_checkpoint_tape_and_preserve_tool_history(tmp_path: Path) -> None:
    db_path = tmp_path / "tape-heal.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        sandbox_manager = SandboxSessionManager(settings=settings)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-tape", owner_id=1, agent_id=1, thread_id="t-tape", title="demo"))

            async def resolve_tools(_db, active_run: AgentRun):
                ctx = ToolContext(
                    sessions,
                    active_run.id,
                    active_run.owner_id,
                    active_run.lease_token,
                    settings=settings,
                    sandbox_manager=sandbox_manager,
                )
                w_ws = write_workspace_file_tool(ctx)
                attach_tool_spec(
                    w_ws,
                    ToolSpec(
                        name="write_workspace_file",
                        factory=write_workspace_file_tool,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                    ),
                )
                w_sess = publish_workspace_file_tool(ctx)
                attach_tool_spec(
                    w_sess,
                    ToolSpec(
                        name="publish_workspace_file",
                        factory=publish_workspace_file_tool,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        staged=True,
                    ),
                )
                return [w_ws, w_sess], {}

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
            r1 = await execute_text_run(
                sessions,
                run1.id,
                ScriptedChatModel(responses=[AIMessage(content="环境正常")]),
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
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
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-outline",
                                "name": "write_workspace_file",
                                "args": {"path": "drafts/outline.md", "content": "# 红楼梦时代背景大纲\n"},
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-stage",
                                "name": "publish_workspace_file",
                                "args": {"path": "drafts/outline.md", "filename": "draft_report.md"},
                            }
                        ],
                    ),
                    AIMessage(content="unused"),
                ],
                fail_on_call=3,
            )
            r2 = await execute_text_run(
                sessions,
                run2.id,
                model_fail,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r2.state == RunState.FAILED

            async with sessions.begin() as db:
                run3_queued_cancel = await create_run(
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
                await request_cancel(db, run3_queued_cancel.id, 1)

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
            model_resume = ScriptedChatModel(responses=[AIMessage(content="已衔接 drafts/outline.md 并继续完成")])
            r4 = await execute_text_run(
                sessions,
                run4.id,
                model_resume,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r4.state == RunState.COMPLETED
            seen = model_resume.seen_messages[0]
            tool_ids = [m.tool_call_id for m in seen if isinstance(m, ToolMessage)]
            assert "tc-outline" in tool_ids
            assert "tc-stage" in tool_ids
            ai_texts = [str(m.content) for m in seen if isinstance(m, AIMessage)]
            assert any("draft_report.md" in txt for txt in ai_texts)
            human_texts = [str(m.content) for m in seen if isinstance(m, HumanMessage)]
            assert "写红楼梦大纲并暂存报告" in human_texts
            assert "误触先停一下" in human_texts
            assert human_texts[-1] == "继续"
            for prev_msg, next_msg in zip(seen, seen[1:], strict=False):
                if isinstance(prev_msg, AIMessage) and not prev_msg.tool_calls:
                    assert not isinstance(next_msg, AIMessage)
            async with sessions() as db:
                sess = await db.get(AgentSession, "s-tape")
                assert sess is not None
                assert sess.committed_checkpoint_id == r4.checkpoint_id
        finally:
            await sandbox_manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_cancelled_interrupt_dangling_tool_call_heals_cleanly(tmp_path: Path) -> None:
    db_path = tmp_path / "dangling-heal.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-hang", owner_id=1, agent_id=1, thread_id="t-hang", title="demo"))

            async def resolve_tools(_db, active_run: AgentRun):
                @tool("write_guarded", description="需审批写入")
                async def write_guarded(note: str) -> str:
                    return f"wrote:{note}"

                attach_tool_spec(
                    write_guarded,
                    ToolSpec(
                        name="write_guarded",
                        factory=lambda _c: write_guarded,
                        enabled=lambda _r: True,
                        requires_approval=True,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                    ),
                )
                return [write_guarded], {"write_guarded": True}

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
            model_wait = ScriptedChatModel(
                responses=[
                    AIMessage(content="", tool_calls=[{"id": "tc-dangling", "name": "write_guarded", "args": {"note": "v1"}}]),
                ]
            )
            r1 = await execute_text_run(
                sessions,
                run1.id,
                model_wait,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r1.state == RunState.INTERRUPTED

            async with sessions.begin() as db:
                await request_cancel(db, run1.id, 1)

            async with sessions.begin() as db:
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
            model_next = ScriptedChatModel(responses=[AIMessage(content="已识别上一轮未执行的写入并安全继续")])
            r2 = await execute_text_run(
                sessions,
                run2.id,
                model_next,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r2.state == RunState.COMPLETED
            seen = model_next.seen_messages[0]
            healed_tools = [m for m in seen if isinstance(m, ToolMessage) and m.tool_call_id == "tc-dangling"]
            assert len(healed_tools) == 1
            assert healed_tools[0].status == "error"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_readonly_input_reconciliation_and_zero_deliverable_loopback(tmp_path: Path) -> None:
    import hashlib
    from sqlalchemy import select
    from app.core.enums.artifact import ArtifactOrigin
    from app.core.enums.tool import BuiltinCapability
    from app.models.artifact import Artifact
    from app.models.run import AgentMessageAttachment, AgentRunMessage

    db_path = tmp_path / "reconcile-input.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap-root")))
        manager = SandboxSessionManager(settings=settings, backend=backend)
        try:
            upload_bytes = b"k,v\n1,2\n"
            upload_key = "b" * 32
            (Path(settings.artifact.storage_dir) / upload_key).write_bytes(upload_bytes)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-out", owner_id=1, agent_id=1, thread_id="t-out", title="demo"))
                upload_art = Artifact(
                    id="u-reconcile-1",
                    owner_id=1,
                    run_id=None,
                    source=ArtifactOrigin.UPLOAD,
                    state="ready",
                    filename="data.csv",
                    media_type="text/csv",
                    byte_size=len(upload_bytes),
                    sha256=hashlib.sha256(upload_bytes).hexdigest(),
                    storage_key=upload_key,
                    status=1,
                    is_deleted=0,
                )
                db.add(upload_art)
                run = await create_run(
                    db,
                    1,
                    input_text="build report",
                    agent_id=1,
                    session_id="s-out",
                    thread_id="t-out",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id))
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
                claimed = await claim_run(db, run.id)

            ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=settings, sandbox_manager=manager)
            py_tool = code_execution_tool(ctx)
            pub_tool = publish_workspace_file_tool(ctx)

            res1 = json.loads(
                await py_tool.ainvoke(
                    {
                        "code": (
                            "from pathlib import Path\n"
                            "assert Path('/input/data.csv').read_text() == 'k,v\\n1,2\\n'\n"
                            "Path('/workspace/report.txt').write_text('v1', encoding='utf-8')\n"
                            "print('ok1')\n"
                        )
                    }
                )
            )
            assert res1["exit_code"] == 0
            assert "report.txt" in res1["workspace_changed_files"]

            pub1 = json.loads(await pub_tool.ainvoke({"path": "report.txt"}))
            assert pub1["filename"] == "report.txt"

            res2 = json.loads(
                await py_tool.ainvoke(
                    {
                        "code": (
                            "from pathlib import Path\n"
                            "Path('/workspace/report.txt').write_text('v2', encoding='utf-8')\n"
                            "assert not Path('/input/report.txt').exists()\n"
                            "assert Path('/workspace/report.txt').read_text(encoding='utf-8') == 'v2'\n"
                            "print('ok2')\n"
                        )
                    }
                )
            )
            assert res2["exit_code"] == 0
            assert "ok2" in res2["stdout"]
            assert [m["filename"] for m in res2["mounted_inputs"]] == ["data.csv"]

            async with sessions.begin() as db:
                art = await db.get(Artifact, "u-reconcile-1")
                art.state = "deleted"

            res3 = json.loads(
                await py_tool.ainvoke(
                    {
                        "code": (
                            "from pathlib import Path\n"
                            "assert not Path('/input/data.csv').exists()\n"
                            "print('pruned')\n"
                        )
                    }
                )
            )
            assert res3["exit_code"] == 0
            assert "pruned" in res3["stdout"]
            assert res3["mounted_inputs"] == []
        finally:
            await manager.aclose()
            await backend.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_edit_workspace_file_exact_match_and_uniqueness_guards(tmp_path: Path) -> None:
    db_path = tmp_path / "edit-ws.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap-edit")))
        manager = SandboxSessionManager(settings=settings, backend=backend)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-edit", owner_id=1, agent_id=1, thread_id="t-edit", title="demo"))
                run = await create_run(
                    db,
                    1,
                    input_text="edit files",
                    agent_id=1,
                    session_id="s-edit",
                    thread_id="t-edit",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed = await claim_run(db, run.id)

            ctx = ToolContext(sessions, run.id, 1, claimed.lease_token, settings=settings, sandbox_manager=manager)
            w_tool = write_workspace_file_tool(ctx)
            e_tool = edit_workspace_file_tool(ctx)
            r_tool = read_workspace_file_tool(ctx)

            await w_tool.ainvoke(
                {"path": "drafts/script.py", "content": "out = '/tmp/a'\nx = 1\nx = 1\n", "append": False}
            )
            res_one = json.loads(
                await e_tool.ainvoke(
                    {
                        "path": "drafts/script.py",
                        "old_text": "out = '/tmp/a'",
                        "new_text": "out = '/workspace/final.docx'",
                    }
                )
            )
            assert res_one["replacements"] == 1
            read_after = json.loads(await r_tool.ainvoke({"path": "drafts/script.py"}))
            assert "out = '/workspace/final.docx'" in read_after["content"]

            err_missing = await e_tool.ainvoke(
                {"path": "drafts/script.py", "old_text": "not_found_text", "new_text": "z"}
            )
            assert "未在文件中找到匹配" in str(err_missing)

            err_ambig = await e_tool.ainvoke(
                {"path": "drafts/script.py", "old_text": "x = 1", "new_text": "x = 2"}
            )
            assert "2" in str(err_ambig)

            res_all = json.loads(
                await e_tool.ainvoke(
                    {
                        "path": "drafts/script.py",
                        "old_text": "x = 1",
                        "new_text": "x = 2",
                        "replace_all": True,
                    }
                )
            )
            assert res_all["replacements"] == 2
            read_final = json.loads(await r_tool.ainvoke({"path": "drafts/script.py"}))
            assert read_final["content"].count("x = 2") == 2
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_streamed_run_delivery_message_id_matches_public_history_and_exposes_artifacts(tmp_path: Path) -> None:
    db_path = tmp_path / "agui-delivery.db"
    settings = _make_settings(tmp_path)
    register_ag_ui_delivery_hook()

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        sandbox_manager = SandboxSessionManager(settings=settings)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-agui", owner_id=1, agent_id=1, thread_id="t-agui", title="demo"))
                run = await create_run(
                    db,
                    1,
                    input_text="生成报告文件",
                    agent_id=1,
                    session_id="s-agui",
                    thread_id="t-agui",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            async def resolve_tools(_db, active_run: AgentRun):
                ctx = ToolContext(
                    sessions,
                    active_run.id,
                    active_run.owner_id,
                    active_run.lease_token,
                    settings=settings,
                    sandbox_manager=sandbox_manager,
                )
                w_ws = write_workspace_file_tool(ctx)
                attach_tool_spec(
                    w_ws,
                    ToolSpec(
                        name="write_workspace_file",
                        factory=write_workspace_file_tool,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                    ),
                )
                w_sess = publish_workspace_file_tool(ctx)
                attach_tool_spec(
                    w_sess,
                    ToolSpec(
                        name="publish_workspace_file",
                        factory=publish_workspace_file_tool,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        staged=True,
                    ),
                )
                return [w_ws, w_sess], {}

            model = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-ws-report",
                                "name": "write_workspace_file",
                                "args": {"path": "report.md", "content": "# 报告正文\n"},
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-report",
                                "name": "publish_workspace_file",
                                "args": {"path": "report.md"},
                            }
                        ],
                    ),
                    AIMessage(content="报告已生成，请查收下载。"),
                ]
            )
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert result.state == RunState.COMPLETED

            async with sessions() as db:
                hist = await public_history(db, "s-agui", 1)
                details = await load_session_message_details(db, 1, "s-agui", 1)

            matched_assistants = [m for m in hist if m.get("role") == "assistant" and m.get("id") in details]
            assert len(matched_assistants) == 1
            matched = details[matched_assistants[0]["id"]]
            assert len(matched["artifacts"]) == 1
            assert matched["artifacts"][0]["filename"] == "report.md"
            assert matched["artifacts"][0]["available"] is True
        finally:
            await sandbox_manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_pre_stream_model_error_and_attachments_preserved_on_continue(tmp_path: Path) -> None:
    import hashlib
    from sqlalchemy import select
    from app.core.enums.artifact import ArtifactOrigin
    from app.models.artifact import Artifact
    from app.models.run import AgentMessageAttachment, AgentRunMessage

    db_path = tmp_path / "pre-stream-error.db"
    settings = _make_settings(tmp_path)

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            doc_bytes = "# 合同摘录\n第三条：违约金为合同总额5%。\n第五条：逾期交付按日千分之二计息。\n".encode("utf-8")
            doc_key = "c" * 32
            (Path(settings.artifact.storage_dir) / doc_key).write_bytes(doc_bytes)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-pre-in", owner_id=1, agent_id=1, thread_id="t-pre-in", title="in-tape"))
                db.add(AgentSession(id="s-pre-out", owner_id=1, agent_id=1, thread_id="t-pre-out", title="not-in-tape"))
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
                    input_text="请对比违约责任第三条与第五条",
                    agent_id=1,
                    session_id="s-pre-in",
                    thread_id="t-pre-in",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                msg_in_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_in.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=msg_in_id,
                        artifact_id=upload_art.id,
                        position=0,
                        filename=upload_art.filename,
                        media_type=upload_art.media_type,
                        byte_size=upload_art.byte_size,
                        included_in_context=True,
                    )
                )
                run_out = await create_run(
                    db,
                    1,
                    input_text="请总结合同第五条逾期条款",
                    agent_id=1,
                    session_id="s-pre-out",
                    thread_id="t-pre-out",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                msg_out_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_out.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=msg_out_id,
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
                ScriptedChatModel(responses=[AIMessage(content="unused")], fail_on_call=1),
                settings.run.checkpoint_sqlite_path,
                settings=settings,
            )
            assert r_in.state == RunState.FAILED and r_in.tool_call_count == 0

            async with sessions.begin() as db:
                followup_in = await create_run(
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
            model_in_ok = ScriptedChatModel(responses=[AIMessage(content="第三条与第五条对比如下")])
            res_in = await execute_text_run(
                sessions,
                followup_in.id,
                model_in_ok,
                settings.run.checkpoint_sqlite_path,
                settings=settings,
            )
            assert res_in.state == RunState.COMPLETED
            seen_in = model_in_ok.seen_messages[0]
            seen_in_text = "\n".join(str(m.content) for m in seen_in)
            assert "违约金为合同总额5%" in seen_in_text
            assert any(isinstance(m, HumanMessage) and m.content == "请对比违约责任第三条与第五条" for m in seen_in)
            assert any(isinstance(m, AIMessage) and "在生成回复前中断" in str(m.content) for m in seen_in)
            assert isinstance(seen_in[-1], HumanMessage) and seen_in[-1].content == "继续"

            async def broken_resolver(_db, _run):
                raise RuntimeError("provider unavailable")

            r_out = await execute_text_run(
                sessions,
                run_out.id,
                None,
                settings.run.checkpoint_sqlite_path,
                resolve_model=broken_resolver,
                settings=settings,
            )
            assert r_out.state == RunState.FAILED and r_out.failure_code == "model_error"

            async with sessions.begin() as db:
                followup_out = await create_run(
                    db,
                    1,
                    input_text="继续",
                    agent_id=1,
                    session_id="s-pre-out",
                    thread_id="t-pre-out",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
            model_out_ok = ScriptedChatModel(responses=[AIMessage(content="第五条约定按日千分之二计息")])
            res_out = await execute_text_run(
                sessions,
                followup_out.id,
                model_out_ok,
                settings.run.checkpoint_sqlite_path,
                settings=settings,
            )
            assert res_out.state == RunState.COMPLETED
            seen_out = model_out_ok.seen_messages[0]
            seen_out_text = "\n".join(str(m.content) for m in seen_out)
            assert "逾期交付按日千分之二计息" in seen_out_text
            assert any(isinstance(m, HumanMessage) and m.content == "请总结合同第五条逾期条款" for m in seen_out)
            assert any(isinstance(m, AIMessage) and "在生成回复前中断" in str(m.content) for m in seen_out)
            assert isinstance(seen_out[-1], HumanMessage) and seen_out[-1].content == "继续"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_mid_stream_multi_beat_error_heals_only_uncommitted_beat_and_consecutive_failures(tmp_path: Path) -> None:
    from langchain_core.messages import AIMessageChunk
    from langchain_core.outputs import ChatGenerationChunk

    db_path = tmp_path / "multi-beat-stream-error.db"
    settings = _make_settings(tmp_path)

    class MultiBeatMidStreamFailModel(FakeMessagesListChatModel):
        call_count: int = 0

        def bind_tools(self, tools, *, tool_choice=None, **kwargs):
            return self

        async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
            self.call_count += 1
            if self.call_count == 1:
                yield ChatGenerationChunk(
                    message=AIMessageChunk(
                        id="beat-1-msg",
                        content="我先调用工具核对配置。",
                        tool_call_chunks=[
                            {
                                "name": "write_workspace_file",
                                "args": json.dumps({"path": "check.txt", "content": "ok"}, ensure_ascii=False),
                                "id": "tc-check-1",
                                "index": 0,
                            }
                        ],
                    )
                )
                return
            yield ChatGenerationChunk(
                message=AIMessageChunk(
                    id="beat-2-msg",
                    content="配置核对完毕：第一项正常，第二项存在",
                )
            )
            raise RuntimeError("upstream stream reset")

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        sandbox_manager = SandboxSessionManager(settings=settings)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-multi", owner_id=1, agent_id=1, thread_id="t-multi", title="multi"))

            async def resolve_tools(_db, active_run: AgentRun):
                ctx = ToolContext(
                    sessions,
                    active_run.id,
                    active_run.owner_id,
                    active_run.lease_token,
                    settings=settings,
                    sandbox_manager=sandbox_manager,
                )
                w_ws = write_workspace_file_tool(ctx)
                attach_tool_spec(
                    w_ws,
                    ToolSpec(
                        name="write_workspace_file",
                        factory=write_workspace_file_tool,
                        enabled=lambda _r: True,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                    ),
                )
                return [w_ws], {}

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
            r1 = await execute_text_run(
                sessions,
                run1.id,
                MultiBeatMidStreamFailModel(responses=[]),
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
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
            r2 = await execute_text_run(
                sessions,
                run2.id,
                ScriptedChatModel(responses=[AIMessage(content="unused")], fail_on_call=1),
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r2.state == RunState.FAILED and r2.tool_call_count == 0

            async with sessions.begin() as db:
                run3 = await create_run(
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
            model_ok = ScriptedChatModel(responses=[AIMessage(content="第二项存在超时风险，已补齐结论。")])
            r3 = await execute_text_run(
                sessions,
                run3.id,
                model_ok,
                settings.run.checkpoint_sqlite_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert r3.state == RunState.COMPLETED
            seen = model_ok.seen_messages[0]
            beat1_ais = [m for m in seen if isinstance(m, AIMessage) and m.tool_calls]
            assert len(beat1_ais) == 1
            assert "我先调用工具核对配置。" in str(beat1_ais[0].content)
            assert any(isinstance(m, ToolMessage) and m.tool_call_id == "tc-check-1" for m in seen)
            healed_r1 = [m for m in seen if isinstance(m, AIMessage) and getattr(m, "id", None) == f"healed:{run1.id}:assistant"]
            assert len(healed_r1) == 1
            assert "配置核对完毕：第一项正常，第二项存在" in str(healed_r1[0].content)
            assert "我先调用工具核对配置。" not in str(healed_r1[0].content)
            healed_r2 = [m for m in seen if isinstance(m, AIMessage) and getattr(m, "id", None) == f"healed:{run2.id}:assistant"]
            assert len(healed_r2) == 1
            assert "在生成回复前中断" in str(healed_r2[0].content)
            human_texts = [str(m.content) for m in seen if isinstance(m, HumanMessage)]
            assert human_texts == ["请帮我核对并总结配置项", "继续", "继续"]
        finally:
            await sandbox_manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_execution_timeout_mid_stream_flushes_partial_text_for_continue(tmp_path: Path) -> None:
    from langchain_core.messages import AIMessageChunk
    from langchain_core.outputs import ChatGenerationChunk

    db_path = tmp_path / "timeout-stream.db"
    settings = _make_settings(tmp_path)

    class HangingStreamModel(FakeMessagesListChatModel):
        def bind_tools(self, tools, *, tool_choice=None, **kwargs):
            return self

        async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
            yield ChatGenerationChunk(message=AIMessageChunk(id="timeout-msg", content="已输出的前半段结论"))
            await asyncio.Event().wait()

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-to", owner_id=1, agent_id=1, thread_id="t-to", title="timeout"))
                run1 = await create_run(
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
            r1 = await execute_text_run(
                sessions,
                run1.id,
                HangingStreamModel(responses=[]),
                settings.run.checkpoint_sqlite_path,
                timeout_seconds=0.35,
                lease_seconds=2,
                poll_seconds=0.05,
                settings=settings,
            )
            assert r1.state == RunState.TIMED_OUT

            async with sessions.begin() as db:
                run2 = await create_run(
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
            model_ok = ScriptedChatModel(responses=[AIMessage(content="后半段结论如下")])
            r2 = await execute_text_run(
                sessions,
                run2.id,
                model_ok,
                settings.run.checkpoint_sqlite_path,
                settings=settings,
            )
            assert r2.state == RunState.COMPLETED
            seen = model_ok.seen_messages[0]
            seen_text = "\n".join(str(m.content) for m in seen)
            assert "请分析季度营收波动" in seen_text
            assert "已输出的前半段结论" in seen_text
            assert "紧接上文未完成处自然续写" in seen_text
        finally:
            await engine.dispose()

    asyncio.run(scenario())
