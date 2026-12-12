# -*- coding: utf-8 -*-
"""验证沙箱路径契约、bwrap 文件原语、删移工作区工具以及原生 FileSystem/Shell + /workspace/output 自动发布闭环。"""

from decimal import Decimal
import json
import os
from pathlib import Path
import shutil

from pydantic_ai import ModelRetry
import pytest
from sqlalchemy import select

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.session import AgentSession
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, create_run
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.contract import (
    SandboxBackend,
    SandboxInstance,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.builtin.workspace import delete_workspace_file_tool, move_workspace_file_tool
from app.services.tools.registry import ToolContext
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns, invoke_tool
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def test_normalize_workspace_input_and_skill_relpaths() -> None:
    """/workspace、/input、/skills 相对路径规范化与越界/元数据拦截。"""
    assert normalize_workspace_relpath("drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace/drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace", allow_root=True) == ""

    assert normalize_input_relpath("/input/brief.pdf") == "brief.pdf"
    assert normalize_input_relpath("/input", allow_root=True) == ""

    assert normalize_skill_relpath("/skills/demo/SKILL.md") == "demo/SKILL.md"
    assert normalize_skill_relpath("/skills", allow_root=True) == ""

    for bad in ("", ".", "/workspace", "../escape", "a/../b", "/etc/passwd", ".yp-meta", "sub/.yp-hidden", "a\\b", "a\x00b"):
        with pytest.raises(ValueError):
            normalize_workspace_relpath(bad)
    for bad_in in ("", "/input", "../x", "sub/a.txt", ".hidden"):
        with pytest.raises(ValueError):
            normalize_input_relpath(bad_in)
    for bad_sk in ("", "/skills", "../escape", "/skills/../a", "/skills/.hidden"):
        with pytest.raises(ValueError):
            normalize_skill_relpath(bad_sk)


@pytest.mark.slow
@pytest.mark.anyio
async def test_bwrap_sandbox_primitives_input_read_delete_move(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap-prim")))
    assert isinstance(backend, SandboxBackend)
    inst = await backend.create_session_sandbox(scope_key="u1:session:prim", ttl_seconds=120)
    assert isinstance(inst, SandboxInstance)
    try:
        await inst.write_input_file("brief.txt", "第一行\n关键指标: 42\n".encode("utf-8"))
        assert await inst.read_input_file("brief.txt") == "第一行\n关键指标: 42\n".encode("utf-8")

        with pytest.raises(FileNotFoundError):
            await inst.read_input_file("missing.txt")
        for bad_input in ("../secret", "sub/a.txt", ".hidden", ""):
            with pytest.raises(ValueError):
                await inst.read_input_file(bad_input)

        await inst.write_file("drafts/a.txt", b"hello-world")
        await inst.write_file("drafts/sub/keep.txt", b"stay")
        with pytest.raises(ValueError):
            await inst.delete_file("drafts/sub")
        with pytest.raises(FileNotFoundError):
            await inst.delete_file("drafts/missing.txt")
        with pytest.raises(ValueError):
            await inst.delete_file("../escape.txt")

        await inst.delete_file("drafts/a.txt")
        with pytest.raises(FileNotFoundError):
            await inst.read_file("drafts/a.txt")

        await inst.write_file("src/report.md", b"report-body")
        moved_size = await inst.move_file("src/report.md", "archive/2026/final.md")
        assert moved_size == len(b"report-body")
        assert await inst.read_file("archive/2026/final.md") == b"report-body"

        await inst.write_file("src/v2.md", b"new-version-body")
        with pytest.raises(ValueError):
            await inst.move_file("src/v2.md", "archive/2026/final.md", overwrite=False)
        overwritten_size = await inst.move_file("src/v2.md", "archive/2026/final.md", overwrite=True)
        assert overwritten_size == len(b"new-version-body")
        assert await inst.read_file("archive/2026/final.md") == b"new-version-body"
    finally:
        await inst.destroy()
        await backend.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_delete_and_move_workspace_file_tools(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    art_dir.mkdir(parents=True, exist_ok=True)
    sbx_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
    )
    async with v2_test_env(
        tmp_path,
        db_name="ws-del-move.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.ADMIN),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            db.add(AgentSession(id="s-ws", owner_id=1, agent_id=1, thread_id="t-ws", title="ws"))
            run = await create_run(
                db,
                1,
                input_text="workspace tools",
                agent_id=1,
                session_id="s-ws",
                thread_id="t-ws",
                model_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
                agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
            )
            claimed = await claim_run(db, run.id)

        backend = LocalBwrapBackend(settings.code_sandbox)
        manager = SandboxSessionManager(backend=backend, settings=settings)
        ctx = ToolContext(env.sessions, claimed.id, 1, claimed.lease_token or "", settings=settings, sandbox_manager=manager)
        try:
            handle = await manager.acquire_for_run(env.sessions, claimed, settings)
            await handle.instance.write_file("drafts/temp.md", b"temp content\n")
            await handle.instance.write_file("drafts/keep.md", b"keep content\n")

            deleter = delete_workspace_file_tool(ctx)
            mover = move_workspace_file_tool(ctx)

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(deleter, ctx, {"path": "/input/a.txt"})
            with pytest.raises(ModelRetry, match="/skills"):
                await invoke_tool(deleter, ctx, {"path": "/skills/demo/SKILL.md"})

            del_res = json.loads(await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"}))
            assert del_res == {"deleted": True, "path": "drafts/temp.md", "workspace_path": "/workspace/drafts/temp.md"}
            with pytest.raises(ModelRetry):
                await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"})

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(mover, ctx, {"source_path": "/input/a.txt", "destination_path": "out/a.txt"})

            move_res = json.loads(
                await invoke_tool(mover, ctx, {"source_path": "drafts/keep.md", "destination_path": "final/nested/doc.md"})
            )
            assert move_res["moved"] is True and move_res["destination_workspace_path"] == "/workspace/final/nested/doc.md"

            await handle.instance.write_file("drafts/v2.md", b"v2 content\n")
            with pytest.raises(ModelRetry):
                await invoke_tool(
                    mover,
                    ctx,
                    {"source_path": "drafts/v2.md", "destination_path": "final/nested/doc.md", "overwrite": False},
                )
            overwrite_res = json.loads(
                await invoke_tool(
                    mover,
                    ctx,
                    {"source_path": "drafts/v2.md", "destination_path": "final/nested/doc.md", "overwrite": True},
                )
            )
            assert overwrite_res["moved"] is True and overwrite_res["byte_size"] == len(b"v2 content\n")
        finally:
            await manager.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_native_filesystem_shell_and_output_auto_publish_end_to_end(tmp_path: Path) -> None:
    """真实 Harness 运行：原生 FileSystem (write/edit/read/search/find/list) + Shell(run_command) + /workspace/output 自动发布 READY 交付物。"""
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    art_dir.mkdir(parents=True, exist_ok=True)
    sbx_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)

    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
    )
    backend = LocalBwrapBackend(settings.code_sandbox)
    manager = SandboxSessionManager(backend=backend, settings=settings)

    async with v2_test_env(
        tmp_path,
        db_name="native-fs-e2e.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.ADMIN),),
        login_users=False,
    ) as env:
        try:
            async with env.sessions.begin() as db:
                seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
                db.add(AgentConfig(id=1, owner_id=1, name="writer", default_model_id=1, enabled=True))
                db.add(AgentSession(id="s-native", owner_id=1, agent_id=1, thread_id="t-native", title="native"))
                run = await create_run(
                    db,
                    1,
                    input_text="生成报告并写入 /workspace/output/sla_summary.md",
                    agent_id=1,
                    session_id="s-native",
                    thread_id="t-native",
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="输出简洁结论。",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=1024,
                    agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
                )
                run_id = run.id

            scripted = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [{"id": "tc-1", "name": "write_file", "args": {"path": "/workspace/output/sla_summary.md", "content": "# 摘要\n目标：TBD\n"}}]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-2",
                                "name": "edit_file",
                                "args": {"path": "/workspace/output/sla_summary.md", "old_text": "目标：TBD", "new_text": "目标：SLA=99.95%"},
                            }
                        ]
                    ),
                    ai_tool_calls([{"id": "tc-3", "name": "read_file", "args": {"path": "/workspace/output/sla_summary.md"}}]),
                    ai_tool_calls([{"id": "tc-4", "name": "search_files", "args": {"pattern": "SLA=", "path": "/workspace/output"}}]),
                    ai_tool_calls([{"id": "tc-5", "name": "run_command", "args": {"command": "cat /workspace/output/sla_summary.md"}}]),
                    ai_text("已写入并核验 /workspace/output/sla_summary.md。"),
                ]
            )

            resolver = make_worker_tool_resolver(env.sessions, settings=settings, sandbox_manager=manager)
            finished = await execute_text_run(
                env.sessions,
                run_id,
                scripted,
                resolve_tools=resolver,
                settings=settings,
            )
            assert finished.state == RunState.COMPLETED, finished.failure_code

            all_returns = extract_tool_returns(scripted.seen_messages[-1])
            by_name = {part.tool_name: str(part.content) for part in all_returns}
            assert "SLA=99.95%" in by_name["read_file"]
            assert "SLA=99.95%" in by_name["search_files"]
            assert "SLA=99.95%" in by_name["run_command"]

            async with env.sessions() as db:
                published = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run_id,
                                Artifact.source == ArtifactOrigin.GENERATED,
                                Artifact.state == ArtifactState.READY,
                                Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                            )
                        )
                    ).all()
                )
                assert len(published) == 1
                assert published[0].filename == "sla_summary.md"
                assert published[0].source_path == "output/sla_summary.md"
        finally:
            await manager.aclose()
