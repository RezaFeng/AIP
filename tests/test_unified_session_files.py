import asyncio
import json
import os
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest
from langchain_core.tools import ToolException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.artifact import ArtifactState
from app.core.enums.run import RunEventType
from app.core.enums.tool import BuiltinCapability, ToolKind
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.run import AgentRunEvent
from app.models.session import AgentSession
from app.services.artifacts.store import stage_generated_artifact
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.tools.builtin.session_files import (
    list_session_files_tool,
    publish_workspace_file_tool,
    read_session_file_tool,
)
from app.services.tools.builtin.workspace import write_workspace_file_tool
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.registry import ToolContext
from app.services.tools.builtin.tool_results import read_result_page
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.sessions import SandboxSessionManager
from tests.artifact_fixtures import StaticCodeSandbox, build_docx_bytes


async def _setup_active_run(tmp_path: Path):
    db_path = tmp_path / "files.db"
    artifact_dir = tmp_path / "artifacts"
    sandbox_dir = tmp_path / "sandbox"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    sandbox_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(artifact_dir, 0o700)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-1", owner_id=1, agent_id=1, thread_id="t-1", title="demo"))
        run = await create_run(
            db,
            1,
            input_text="write summary",
            agent_id=1,
            session_id="s-1",
            thread_id="t-1",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=1024,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(artifact_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_dir)),
    )
    ctx = ToolContext(
        sessions=sessions,
        run_id=claimed.id,
        owner_id=1,
        lease_token=claimed.lease_token,
        settings=settings,
    )
    return engine, sessions, claimed, ctx, settings, artifact_dir


def test_publish_workspace_file_text_and_binary_same_run_read(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, _ = await _setup_active_run(tmp_path)
        manager = SandboxSessionManager(settings=settings)
        run_ctx = replace(ctx, sandbox_manager=manager)
        try:
            ws_writer = write_workspace_file_tool(run_ctx)
            publisher = publish_workspace_file_tool(run_ctx)
            lister = list_session_files_tool(ctx)
            reader = read_session_file_tool(ctx)

            for bad_path in ("../escape.md", "", "missing.md"):
                with pytest.raises(ToolException):
                    await publisher.coroutine(path=bad_path)

            payload = "# 汇总报告\n\n  - 第一项\n  - 第二项\n"
            await ws_writer.ainvoke({"path": "drafts/summary.md", "content": payload})
            created = json.loads(await publisher.ainvoke({"path": "drafts/summary.md"}))
            assert created["filename"] == "summary.md"
            assert created["source_path"] == "/workspace/drafts/summary.md"
            assert created["media_type"] == "text/markdown"
            artifact_id = created["artifact_id"]

            updated_payload = "# 汇总报告 v2\n\n  - 更新条目\n"
            await ws_writer.ainvoke({"path": "drafts/summary.md", "content": updated_payload})
            updated = json.loads(await publisher.ainvoke({"path": "drafts/summary.md", "overwrite": True}))
            assert updated["artifact_id"] == artifact_id

            await ws_writer.ainvoke({"path": "config.yaml", "content": "env: prod\n"})
            yaml_res = json.loads(await publisher.ainvoke({"path": "config.yaml"}))
            assert yaml_res["filename"] == "config.yaml"

            handle = await manager.acquire_for_run(sessions, claimed, settings)
            await handle.instance.write_file("reports/final.docx", build_docx_bytes("# 正式文档\n正文内容"))
            docx_res = json.loads(await publisher.ainvoke({"path": "reports/final.docx", "filename": "正式报告.docx"}))
            assert docx_res["filename"] == "正式报告.docx"
            assert docx_res["media_type"] == "application/vnd.openxmlformats-officedocument.wordprocessingml.document"

            listed = json.loads(await lister.ainvoke({}))
            listed_ids = {item["artifact_id"] for item in listed}
            assert artifact_id in listed_ids
            assert yaml_res["artifact_id"] in listed_ids
            assert docx_res["artifact_id"] in listed_ids

            read_back = json.loads(await reader.ainvoke({"artifact_id": artifact_id, "offset": 0, "max_chars": 8000}))
            assert read_back["content"] == updated_payload

            async with sessions.begin() as db:
                await complete_run(
                    db,
                    claimed.id,
                    claimed.lease_token,
                    checkpoint_id="ckpt-1",
                    final_text="done",
                    artifact_settings=settings.artifact,
                )
            async with sessions() as db:
                art = await db.get(Artifact, artifact_id)
                assert art is not None and art.state == ArtifactState.READY
                events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == claimed.id,
                            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                        )
                    )
                ).all()
                assert any(e.artifact_id == artifact_id for e in events)
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_code_execution_mounts_mcp_tool_result_and_handles_validation_error(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, artifact_dir = await _setup_active_run(tmp_path)
        try:
            mcp_payload = json.dumps({"rows": [{"id": i, "val": i * 2} for i in range(100)]}).encode("utf-8")
            mcp_art = await stage_generated_artifact(
                sessions,
                claimed.id,
                1,
                claimed.lease_token,
                "mcp_result.json",
                mcp_payload,
                artifact_dir,
                tool_result={"tool_kind": ToolKind.MCP, "connection_id": 1, "remote_name": "query_data"},
                settings=settings.artifact,
            )
            assert mcp_art.state == ArtifactState.READY

            def _handler(code: str, inputs):
                if "raise_value_error" in code:
                    raise ValueError("输出文件为空或超过单文件 10 MiB 限制: empty.csv")
                return SandboxExecResult(
                    exit_code=0,
                    stdout="ok",
                    stderr="",
                    stdout_truncated=False,
                    stderr_truncated=False,
                    duration_ms=10,
                )

            provider = StaticCodeSandbox([_handler])
            manager = provider.manager(settings=settings)
            tool_fn = code_execution_tool(replace(ctx, sandbox_manager=manager))
            result = json.loads(await tool_fn.ainvoke({"code": "print('ok')"}))
            assert any(item["artifact_id"] == mcp_art.id for item in result["mounted_inputs"])
            assert any(f.filename == "mcp_result.json" and f.content == mcp_payload for _, inps in provider.calls for f in inps)

            with pytest.raises(ToolException):
                await tool_fn.coroutine(code="raise_value_error")
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_read_result_page_default_8000_chars(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, artifact_dir = await _setup_active_run(tmp_path)
        try:
            large_text = ("x" * 12000).encode("utf-8")
            art = await stage_generated_artifact(
                sessions,
                claimed.id,
                1,
                claimed.lease_token,
                "large.json",
                large_text,
                artifact_dir,
                tool_result={"tool_kind": ToolKind.MCP, "connection_id": 1, "remote_name": "big"},
                settings=settings.artifact,
            )
            async with sessions() as db:
                page = await read_result_page(db, art.id, 1, offset=0, run_id=claimed.id, settings=settings)
                assert len(page["text_fragment"]) == 8000
                assert page["next_offset"] == 8000
        finally:
            await engine.dispose()

    asyncio.run(scenario())
