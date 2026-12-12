# -*- coding: utf-8 -*-
"""验证持久化沙箱工作区与 Harness 多轮协同交付。"""

import asyncio
import io
import json
import os
import pytest
from PIL import Image
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart, UserPromptPart
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.session import AgentSession
from app.services.artifacts.codecs import MAX_FILES
from app.services.harness.context import DEFAULT_COMPACTION_INPUT_BUDGET, mask_old_tool_observations, prepare_step_context
from app.services.harness.loop import RuntimeRunConfig
from app.services.harness.prompts import build_system_prompt
from app.services.runs.lifecycle import claim_run, create_run
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.builtin.session_files import delete_session_file_tool, publish_workspace_file_tool
from app.services.tools.builtin.workspace import glob_workspace_files_tool, read_workspace_file_tool, write_workspace_file_tool
from app.services.tools.execution import ToolFeedbackError
from app.services.tools.registry import ToolContext
from tests.support.artifacts import StaticCodeSandbox


async def _setup_active_run(tmp_path: Path):
    db_path = tmp_path / "workspace_harness.db"
    artifact_dir = tmp_path / "artifacts"
    sandbox_dir = tmp_path / "sandbox"
    dep_dir = tmp_path / "deps"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    sandbox_dir.mkdir(parents=True, exist_ok=True)
    dep_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(artifact_dir, 0o700)
    os.chmod(dep_dir, 0o700)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="ws-s-1", owner_id=1, agent_id=1, thread_id="ws-t-1", title="workspace demo"))
        run = await create_run(
            db,
            1,
            input_text="build docx",
            agent_id=1,
            session_id="ws-s-1",
            thread_id="ws-t-1",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(artifact_dir)),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(sandbox_dir),
        ),
    )
    manager = SandboxSessionManager(settings=settings)
    ctx = ToolContext(
        sessions=sessions,
        run_id=claimed.id,
        owner_id=1,
        lease_token=claimed.lease_token,
        settings=settings,
        sandbox_manager=manager,
    )
    return engine, sessions, claimed, ctx, settings


def test_workspace_tools_nested_append_and_zero_artifact_quota(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, _settings = await _setup_active_run(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx)
            reader = read_workspace_file_tool(ctx)
            globber = glob_workspace_files_tool(ctx)

            for bad_path in ("", "../escape.md", "/etc/passwd", ".yp-inputs.json", "a\\b.md"):
                with pytest.raises(ToolFeedbackError):
                    await writer.invoke(ctx, {"path": bad_path, "content": "x"})

            first = json.loads(await writer.invoke(ctx, {"path": "drafts/outline.md", "content": "# 第一章\n背景\n"}))
            assert first["path"] == "drafts/outline.md"
            assert first["workspace_path"] == "/workspace/drafts/outline.md"
            assert first["mode"] == "overwrite"

            second = json.loads(
                await writer.invoke(ctx, {"path": "drafts/outline.md", "content": "## 第二章\n制度\n", "append": True})
            )
            assert second["mode"] == "append"

            for idx in range(9):
                await writer.invoke(ctx, {"path": f"notes/part_{idx}.txt", "content": f"note-{idx}"})

            read_back = json.loads(await reader.invoke(ctx, {"path": "drafts/outline.md", "start_line": 1, "max_lines": 50}))
            assert read_back["content"] == "   1\t# 第一章\n   2\t背景\n   3\t## 第二章\n   4\t制度"
            assert read_back["total_lines"] == 4
            assert read_back["has_more"] is False

            listed = json.loads(await globber.invoke(ctx, {}))
            paths = {item["path"] for item in listed["files"]}
            assert "drafts/outline.md" in paths
            assert "notes/part_8.txt" in paths

            async with sessions() as db:
                artifact_count = await db.scalar(
                    select(func.count(Artifact.id)).where(
                        Artifact.run_id == claimed.id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                    )
                )
                assert artifact_count == 0
        finally:
            await ctx.require_sandbox_manager().aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_no_per_run_deliverable_cap_upload_limit_preserved_and_delete_pending(tmp_path: Path) -> None:
    assert MAX_FILES == 5
    assert McpSettings().result_preview_bytes == 32768
    assert RunRuntimeSettings().script_result_preview_bytes == 32768

    async def scenario() -> None:
        engine, sessions, claimed, ctx, _settings = await _setup_active_run(tmp_path)
        try:
            ws_writer = write_workspace_file_tool(ctx)
            publisher = publish_workspace_file_tool(ctx)
            deleter = delete_session_file_tool(ctx)

            for idx in range(25):
                await ws_writer.invoke(ctx, {"path": f"chapter_{idx}.md", "content": f"# 第 {idx} 章\n正文"})
                batch_item = json.loads(await publisher.invoke(ctx, {"path": f"chapter_{idx}.md"}))
                assert batch_item["filename"] == f"chapter_{idx}.md"

            await ws_writer.invoke(ctx, {"path": "summary.md", "content": "# 交付\n正文"})
            created = json.loads(await publisher.invoke(ctx, {"path": "summary.md"}))
            artifact_id = created["artifact_id"]

            deleted = json.loads(await deleter.invoke(ctx, {"artifact_id": artifact_id}))
            assert deleted["deleted"] is True
            assert deleted["artifact_id"] == artifact_id

            async with sessions() as db:
                remaining = await db.get(Artifact, artifact_id)
                assert remaining is None

            await ws_writer.invoke(ctx, {"path": "summary.md", "content": "# 重写"})
            recreated = json.loads(await publisher.invoke(ctx, {"path": "summary.md"}))
            assert recreated["artifact_id"] != artifact_id
        finally:
            await ctx.require_sandbox_manager().aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_code_execution_workspace_changed_files_and_input_hydration(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings = await _setup_active_run(tmp_path)
        try:
            buf = io.BytesIO()
            Image.new("RGB", (4, 4), color=(30, 80, 140)).save(buf, format="PNG")
            chart_png = buf.getvalue()

            upload_key = "a" * 32
            upload_bytes = b"col1,col2\n1,2\n"
            (tmp_path / "artifacts" / upload_key).write_bytes(upload_bytes)
            from app.models.run import AgentMessageAttachment, AgentRunMessage
            import hashlib

            async with sessions.begin() as db:
                upload_art = Artifact(
                    id="u-upload-1",
                    owner_id=1,
                    run_id=None,
                    source=ArtifactOrigin.UPLOAD,
                    state="ready",
                    filename="source.csv",
                    media_type="text/csv",
                    byte_size=len(upload_bytes),
                    sha256=hashlib.sha256(upload_bytes).hexdigest(),
                    storage_key=upload_key,
                    status=1,
                    is_deleted=0,
                )
                db.add(upload_art)
                msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == claimed.id))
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

            class FakeProvider(StaticCodeSandbox):
                async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int):
                    inst = await super().create_session_sandbox(scope_key=scope_key, ttl_seconds=ttl_seconds)
                    orig_exec = inst.exec_python

                    async def _exec(code: str, *, timeout_seconds: int):
                        if "make_chart" in code:
                            await inst.write_file("figs/chart.png", chart_png)
                        return await orig_exec(code, timeout_seconds=timeout_seconds)

                    inst.exec_python = _exec
                    return inst

            provider = FakeProvider(
                [
                    SandboxExecResult(
                        exit_code=0,
                        stdout="generated chart",
                        stderr="",
                        stdout_truncated=False,
                        stderr_truncated=False,
                        duration_ms=25,
                    ),
                ]
            )
            manager = provider.manager(settings=settings)
            provider_ctx = replace(ctx, sandbox_manager=manager)
            globber = glob_workspace_files_tool(provider_ctx)
            tool_fn = code_execution_tool(provider_ctx)
            publisher = publish_workspace_file_tool(provider_ctx)

            listed = json.loads(await globber.invoke(provider_ctx, {}))
            assert listed["files"] == []
            inst = next(iter(provider._instances.values()))
            assert [e.path for e in await inst.list_input_files()] == ["source.csv"]

            res = json.loads(await tool_fn.invoke(provider_ctx, {"code": "make_chart()"}))
            assert res["exit_code"] == 0
            assert "figs/chart.png" in res["workspace_changed_files"]
            assert "artifacts" not in res

            pub = json.loads(await publisher.invoke(provider_ctx, {"path": "figs/chart.png"}))
            assert pub["filename"] == "chart.png"

            async with sessions.begin() as db:
                art = await db.get(Artifact, "u-upload-1")
                art.state = "deleted"
            res2 = json.loads(await tool_fn.invoke(provider_ctx, {"code": "pass"}))
            assert res2["exit_code"] == 0
            assert res2["mounted_inputs"] == []
            assert await inst.list_input_files() == []
        finally:
            await ctx.require_sandbox_manager().aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_context_compaction_active_when_context_window_none_and_folds_old_tool_call_args(tmp_path: Path) -> None:
    cfg = RuntimeRunConfig(
        run_id="r-1",
        owner_id=1,
        thread_id="t-1",
        model_id=1,
        tool_names=("execute_python",),
        context_window=None,
    )
    assert cfg.input_budget() is None
    assert cfg.request_input_budget() is None
    assert cfg.compaction_input_budget() == DEFAULT_COMPACTION_INPUT_BUDGET
    assert cfg.compaction_summarization_limits() == (int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.85), int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.3))

    messages: list = [ModelRequest(parts=[UserPromptPart(content="build report")])]
    for idx in range(8):
        call_id = f"call-{idx}"
        messages.append(
            ModelResponse(
                parts=[
                    ToolCallPart(
                        tool_name="execute_python",
                        args={"code": f"# step {idx}\n" + ("x = 1\n" * 600)},
                        tool_call_id=call_id,
                    )
                ]
            )
        )
        messages.append(
            ModelRequest(
                parts=[
                    ToolReturnPart(
                        tool_name="execute_python",
                        content=("O" * 3000) + f"-out-{idx}",
                        tool_call_id=call_id,
                    )
                ]
            )
        )

    masked = mask_old_tool_observations(messages, input_budget=2000)
    ai_msgs = [m for m in masked if isinstance(m, ModelResponse)]
    tool_parts = [p for m in masked if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
    assert len(ai_msgs[0].tool_calls[0].args_as_dict()["code"]) < 400
    assert len(ai_msgs[1].tool_calls[0].args_as_dict()["code"]) < 400
    assert len(ai_msgs[7].tool_calls[0].args_as_dict()["code"]) > 3000
    assert len(str(tool_parts[0].content)) < 400
    assert len(str(tool_parts[7].content)) > 3000

    async def scenario() -> None:
        engine, sessions, claimed, _ctx, settings = await _setup_active_run(tmp_path)
        try:
            huge_messages: list = [ModelRequest(parts=[UserPromptPart(content="start")])]
            for idx in range(9):
                cid = f"big-{idx}"
                huge_messages.append(
                    ModelResponse(
                        parts=[ToolCallPart(tool_name="execute_python", args={"code": "z" * 16000}, tool_call_id=cid)]
                    )
                )
                huge_messages.append(
                    ModelRequest(parts=[ToolReturnPart(tool_name="execute_python", content="r" * 12000, tool_call_id=cid)])
                )

            state = {
                "messages": huge_messages,
                "deferred_tool_selection": {},
                "active_skill_state": {},
                "summary": "",
            }
            run_cfg = RuntimeRunConfig(
                run_id=claimed.id,
                owner_id=1,
                thread_id=claimed.thread_id,
                model_id=1,
                tool_names=(),
                context_window=None,
            )
            prepared, _removals, _summary = await prepare_step_context(
                state,
                system_prompt_text=build_system_prompt(agent_instructions=run_cfg.system_prompt, tool_names=run_cfg.tool_names),
                context_window=run_cfg.context_window,
                max_output_tokens=run_cfg.max_output_tokens,
                request_input_budget=run_cfg.request_input_budget(),
                compaction_input_budget=run_cfg.compaction_input_budget(),
                compaction_trigger_tokens=run_cfg.compaction_summarization_limits()[0],
                sessions=sessions,
                run_id=claimed.id,
                all_tools=(),
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                summarizer=None,
            )
            first_ai = next(m for m in prepared.messages if isinstance(m, ModelResponse))
            assert len(first_ai.tool_calls[0].args_as_dict()["code"]) < 400
        finally:
            await engine.dispose()

    asyncio.run(scenario())
