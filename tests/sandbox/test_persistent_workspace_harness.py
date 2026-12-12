# -*- coding: utf-8 -*-
"""验证持久化沙箱工作区、/workspace/output/ 自动交付物发布、输入水合与默认压缩预算阈值。"""

from dataclasses import replace
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path

from PIL import Image
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, McpSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.run import AgentMessageAttachment, AgentRunMessage
from app.models.session import AgentSession
from app.services.artifacts.codecs import MAX_FILES
from app.services.harness.context import DEFAULT_COMPACTION_INPUT_BUDGET, RuntimeRunConfig
from app.services.runs.lifecycle import claim_run, create_run
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from app.services.tools.registry import ToolContext
from tests.support.artifacts import StaticCodeSandbox
from tests.support.models import invoke_tool


async def _setup_active_run(tmp_path: Path, *, workspace_mode: str = AgentWorkspaceMode.SHARED.value):
    db_path = tmp_path / "workspace_harness.db"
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
            workspace_mode=workspace_mode,
        )
        claimed = await claim_run(db, run.id)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(artifact_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_dir)),
    )
    provider = StaticCodeSandbox([SandboxExecResult(0, "ok", "", False, False, 10)])
    manager = provider.manager(settings=settings)
    ctx = ToolContext(
        sessions=sessions,
        run_id=claimed.id,
        owner_id=1,
        lease_token=claimed.lease_token or "",
        settings=settings,
        sandbox_manager=manager,
    )
    return engine, sessions, claimed, ctx, settings, manager


@pytest.mark.anyio
async def test_workspace_output_auto_publish_creates_ready_deliverables_and_skips_unacquired_or_readonly(tmp_path: Path) -> None:
    """/workspace/output/ 下的有效文件自动发布为 READY 交付物；未启沙箱、隐藏文件、不支持扩展名与只读模式自动跳过。"""
    assert MAX_FILES == 5
    assert McpSettings().result_preview_bytes == 32768

    engine, sessions, claimed, _ctx, settings, manager = await _setup_active_run(tmp_path)
    try:
        backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=claimed, settings=settings)
        cap = SandboxWorkspaceCapability(wrap_run_workspace(backend, readonly=False), backend=backend)

        # 未触发任何沙箱操作前，零冷启动直接跳过
        assert cap.was_acquired is False
        assert await publish_workspace_output_deliverables(sessions, claimed, claimed.lease_token or "", (cap,), settings=settings) == []
        assert cap.was_acquired is False

        # 写入合法交付物、同名嵌套文件、隐藏文件与不支持扩展名
        await cap.workspace.write_bytes("/workspace/output/report.md", "# 报告\n结论".encode("utf-8"))
        await cap.workspace.write_bytes("/workspace/output/sub/report.md", "# 附表\n明细".encode("utf-8"))
        await cap.workspace.write_bytes("/workspace/output/.hidden.md", b"ignore")
        await cap.workspace.write_bytes("/workspace/output/raw.bin", b"\x00\x01\x02")
        await cap.workspace.write_bytes("/workspace/drafts/scratch.md", b"not-output")

        published = await publish_workspace_output_deliverables(
            sessions,
            claimed,
            claimed.lease_token or "",
            (cap,),
            settings=settings,
        )
        assert len(published) == 2
        assert {item["filename"] for item in published} == {"report.md", "sub-report.md"}
        assert {item["source_path"] for item in published} == {"output/report.md", "output/sub/report.md"}

        async with sessions() as db:
            rows = list(
                (
                    await db.scalars(
                        select(Artifact).where(
                            Artifact.run_id == claimed.id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                        )
                    )
                ).all()
            )
            assert len(rows) == 2
            assert all(row.state == ArtifactState.READY for row in rows)
            assert all(row.visibility == ArtifactVisibility.DELIVERABLE for row in rows)

        # readonly 模式下即使传入可写 capability 也必须跳过发布
        claimed.workspace_mode = AgentWorkspaceMode.READONLY.value
        assert await publish_workspace_output_deliverables(sessions, claimed, claimed.lease_token or "", (cap,), settings=settings) == []
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_code_execution_workspace_changed_files_and_input_hydration(tmp_path: Path) -> None:
    """验证 execute_python 挂载只读 /input 附件、上报 workspace_changed_files，并在附件删除后清理 /input。"""
    engine, sessions, claimed, ctx, settings, _default_mgr = await _setup_active_run(tmp_path)
    try:
        buf = io.BytesIO()
        Image.new("RGB", (4, 4), color=(30, 80, 140)).save(buf, format="PNG")
        chart_png = buf.getvalue()

        upload_key = "a" * 32
        upload_bytes = b"col1,col2\n1,2\n"
        (tmp_path / "artifacts" / upload_key).write_bytes(upload_bytes)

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
                        await inst.write_file("output/chart.png", chart_png)
                    return await orig_exec(code, timeout_seconds=timeout_seconds)

                inst.exec_python = _exec  # type: ignore[method-assign]
                return inst

        provider = FakeProvider([SandboxExecResult(0, "generated chart", "", False, False, 25)])
        manager = provider.manager(settings=settings)
        provider_ctx = replace(ctx, sandbox_manager=manager)
        tool_fn = code_execution_tool(provider_ctx)

        res = json.loads(await invoke_tool(tool_fn, provider_ctx, {"code": "make_chart()"}))
        assert res["exit_code"] == 0
        assert "output/chart.png" in res["workspace_changed_files"]
        assert [m["filename"] for m in res["mounted_inputs"]] == ["source.csv"]

        inst = next(iter(provider._instances.values()))
        assert [e.path for e in await inst.list_input_files()] == ["source.csv"]

        # 附件删除后再次执行自动从 /input 摘除
        async with sessions.begin() as db:
            art = await db.get(Artifact, "u-upload-1")
            assert art is not None
            art.state = "deleted"
        res2 = json.loads(await invoke_tool(tool_fn, provider_ctx, {"code": "pass"}))
        assert res2["exit_code"] == 0
        assert res2["mounted_inputs"] == []
        assert await inst.list_input_files() == []
    finally:
        await _default_mgr.aclose()
        await engine.dispose()


def test_runtime_run_config_compaction_thresholds_without_context_window() -> None:
    """未配置模型 context_window 时仍基于 DEFAULT_COMPACTION_INPUT_BUDGET 生成合理的原生压缩阈值。"""
    cfg = RuntimeRunConfig(
        run_id="r-1",
        owner_id=1,
        thread_id="t-1",
        model_id=1,
        tool_names=("execute_python",),
        context_window=None,
    )
    assert cfg.input_budget() is None
    trigger, target = cfg.compaction_thresholds()
    assert trigger == int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.80)
    assert target == int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.55)
    assert target < trigger
