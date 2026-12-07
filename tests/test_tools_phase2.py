# -*- coding: utf-8 -*-
"""验证 #66 Phase 2：builtin_capabilities 配置快照、execute_python 受限沙箱与旧生成工具退役。"""

import asyncio
import hashlib
import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest
from langchain_core.messages import AIMessage
from langchain_core.tools import ToolException
from sqlalchemy import select

from app.core.config import get_config
from app.core.enums.run import RunEventType, RunState
from app.core.enums.tool import BuiltinCapability
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.run import AgentMessageAttachment
from app.models.run import AgentRun
from app.models.run import AgentRunMessage
from app.models.session import AgentSession
from app.models.artifact import Artifact
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.run import RunArtifactRead
from app.services.artifacts.store import artifact_root, storage_path
from app.services.tools.builtin_catalog import list_builtin_tools
from app.services.tools.code_execution import code_execution_tool
from app.services.tools.code_sandbox import CodeExecutionResult, CodeInputFile, CodeOutputFile, DockerCodeSandbox
from app.services.runtime.executor import execute_text_run
from app.services.runtime.manager import append_tool_event, claim_run, complete_run, create_run, fail_run, reserve_tool_call
from app.services.runtime.recovery import can_rewind_failed_run
from app.services.tools.registry import ToolContext
from app.services.runtime.worker_tools import CodeExecutionToolSource, make_worker_tool_resolver
from tests.test_ag_ui import environment
from tests.test_run_executor import ScriptedModel


@dataclass
class RecordingSandboxBackend:
    """捕获传入沙箱的代码与 /input 文件并返回预设结果，不启动容器。"""

    next_result: CodeExecutionResult
    seen_codes: list[str]
    seen_inputs: list[list[CodeInputFile]]

    async def execute(self, code: str, *, input_files, timeout_seconds: int) -> CodeExecutionResult:
        self.seen_codes.append(code)
        self.seen_inputs.append(list(input_files))
        return self.next_result


def test_builtin_capabilities_agent_crud_and_catalog_migration(tmp_path: Path) -> None:
    """Agent 支持 builtin_capabilities 持久化与更新，工具目录仅暴露 execute_python 而无旧生成工具。"""

    async def exercise() -> None:
        assert BuiltinCapability.CODE_EXECUTION == "code_execution"
        async with environment(tmp_path) as (sessions, client, headers):
            catalog_resp = await client.get("/api/v1/tools/catalog", headers=headers)
            assert catalog_resp.status_code == 200, catalog_resp.text
            builtin = catalog_resp.json()["data"]["builtin"]
            names = {item["model_name"] for item in builtin}
            for retired in (
                "create_text_artifact",
                "create_document_artifact",
                "create_spreadsheet_artifact",
                "create_presentation_artifact",
            ):
                assert retired not in names
            by_name = {item["model_name"]: item for item in builtin}
            assert "execute_python" in by_name
            assert by_name["execute_python"]["tier"] == "capability"
            assert by_name["execute_python"]["capability_key"] == "code_execution"
            assert builtin == list_builtin_tools()

            async with sessions.begin() as db:
                db.add(
                    ModelCatalog(
                        id=2,
                        provider_id=1,
                        external_id="text-only-model",
                        display_name="text-only",
                        verified_capabilities=["text"],
                        capabilities_verified=True,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )

            created = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "数据分析助手",
                    "default_model_id": 1,
                },
            )
            assert created.status_code == 201, created.text
            created_data = created.json()["data"]
            assert created_data["builtin_capabilities"] == ["code_execution"]

            invalid = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "非法能力",
                    "default_model_id": 1,
                    "builtin_capabilities": ["unknown_cap"],
                },
            )
            assert invalid.status_code == 400

            text_only = await client.post(
                "/api/v1/agents",
                headers=headers,
                json={
                    "name": "纯文本默认能力",
                    "default_model_id": 2,
                },
            )
            assert text_only.status_code == 201, text_only.text

            updated = await client.put(
                f"/api/v1/agents/{created_data['id']}",
                headers=headers,
                json={
                    "expected_version": created_data["version"],
                    "builtin_capabilities": [],
                },
            )
            assert updated.status_code == 200, updated.text
            assert updated.json()["data"]["builtin_capabilities"] == []

            null_rejected = await client.put(
                f"/api/v1/agents/{created_data['id']}",
                headers=headers,
                json={
                    "expected_version": updated.json()["data"]["version"],
                    "builtin_capabilities": None,
                },
            )
            assert null_rejected.status_code == 400

            async with sessions() as db:
                saved = await db.get(AgentConfig, created_data["id"])
                assert saved.builtin_capabilities == []

    asyncio.run(exercise())


def test_code_execution_source_gating_and_run_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """execute_python 严格受部署总开关、模型 tools 能力与 Run 能力快照三重门控。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                db.add(
                    ModelCatalog(
                        id=2,
                        provider_id=1,
                        external_id="plain-text",
                        display_name="plain-text",
                        verified_capabilities=["text"],
                        capabilities_verified=True,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                enabled_run = await create_run(
                    db,
                    1,
                    input_text="执行代码",
                    model_id=1,
                    agent_builtin_capabilities=["code_execution"],
                )
                disabled_run = await create_run(
                    db,
                    1,
                    input_text="禁止代码",
                    model_id=1,
                    agent_builtin_capabilities=[],
                )
                text_model_run = await create_run(
                    db,
                    1,
                    input_text="无工具能力",
                    model_id=2,
                    agent_builtin_capabilities=["code_execution"],
                )
                for item in (enabled_run, disabled_run, text_model_run):
                    await claim_run(db, item.id)

            backend = RecordingSandboxBackend(
                next_result=CodeExecutionResult(exit_code=0, stdout="", stderr="", stdout_truncated=False, stderr_truncated=False, duration_ms=10, output_files=[]),
                seen_codes=[],
                seen_inputs=[],
            )
            resolver = make_worker_tool_resolver(sessions, sources=(CodeExecutionToolSource(),), code_sandbox_backend=backend)
            async with sessions() as db:
                tools_ok, approvals_ok = await resolver(db, enabled_run)
                tools_off, _ = await resolver(db, disabled_run)
                tools_text, _ = await resolver(db, text_model_run)
                assert [t.name for t in tools_ok] == ["execute_python"]
                assert approvals_ok == {}
                assert tools_off == []
                assert tools_text == []

                disabled_resolver = make_worker_tool_resolver(
                    sessions,
                    sources=(CodeExecutionToolSource(),),
                    code_sandbox_backend=backend,
                    settings=AppSettings(code_sandbox=CodeSandboxSettings(enabled=False)),
                )
                assert await disabled_resolver(db, enabled_run) == ([], {})

    asyncio.run(exercise())


def test_execute_python_mounts_inputs_stages_and_overwrites_pending_outputs(tmp_path: Path) -> None:
    """execute_python 自动挂载附件与前序产物、按会话鉴权、支持同名覆盖暂存及错误自愈返回值。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            artifact_settings = ArtifactStorageSettings(storage_dir=str(tmp_path / "artifacts"))
            root = artifact_root(artifact_settings)
            upload_bytes = "部门,预算\n研发,120\n".encode("utf-8")
            other_bytes = b"forbidden content"
            upload_key = uuid4().hex
            other_key = uuid4().hex
            storage_path(root, upload_key).write_bytes(upload_bytes)
            storage_path(root, other_key).write_bytes(other_bytes)

            async with sessions.begin() as db:
                db.add(AgentSession(id="other-s", owner_id=1, agent_id=1, thread_id="other-t", title="隔离会话"))
                attach_art = Artifact(
                    id=str(uuid4()),
                    owner_id=1,
                    run_id=None,
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    filename="../sales.csv",
                    media_type="text/csv",
                    byte_size=len(upload_bytes),
                    sha256=hashlib.sha256(upload_bytes).hexdigest(),
                    storage_key=upload_key,
                    status=1,
                    is_deleted=0,
                )
                history_art_bytes = b"# History\nprevious summary"
                history_key = uuid4().hex
                storage_path(root, history_key).write_bytes(history_art_bytes)
                prior_run = await create_run(
                    db,
                    1,
                    input_text="首轮",
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                prior_claimed = await claim_run(db, prior_run.id)
                history_art = Artifact(
                    id=str(uuid4()),
                    owner_id=1,
                    run_id=prior_claimed.id,
                    source=ArtifactOrigin.GENERATED,
                    state=ArtifactState.READY,
                    filename="notes.md",
                    media_type="text/markdown",
                    byte_size=len(history_art_bytes),
                    sha256=hashlib.sha256(history_art_bytes).hexdigest(),
                    storage_key=history_key,
                    status=1,
                    is_deleted=0,
                )
                other_art = Artifact(
                    id=str(uuid4()),
                    owner_id=1,
                    run_id=None,
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    filename="secret.txt",
                    media_type="text/plain",
                    byte_size=len(other_bytes),
                    sha256=hashlib.sha256(other_bytes).hexdigest(),
                    storage_key=other_key,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([attach_art, history_art, other_art])
                await complete_run(db, prior_claimed.id, prior_claimed.lease_token, final_text="完成")

                other_run = await create_run(
                    db,
                    1,
                    input_text="其他会话",
                    session_id="other-s",
                    thread_id="other-t",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                other_msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == other_run.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=other_msg_id,
                        artifact_id=other_art.id,
                        position=0,
                        filename=other_art.filename,
                        media_type=other_art.media_type,
                        byte_size=other_art.byte_size,
                        included_in_context=True,
                    )
                )

                current_run = await create_run(
                    db,
                    1,
                    input_text="分析并产出报告",
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                    agent_builtin_capabilities=["code_execution"],
                )
                cur_msg_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == current_run.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=cur_msg_id,
                        artifact_id=attach_art.id,
                        position=0,
                        filename=attach_art.filename,
                        media_type=attach_art.media_type,
                        byte_size=attach_art.byte_size,
                        included_in_context=True,
                    )
                )
                claimed = await claim_run(db, current_run.id)

            backend = RecordingSandboxBackend(
                next_result=CodeExecutionResult(
                    exit_code=0,
                    stdout="v1 ok\n",
                    stderr="",
                    stdout_truncated=False,
                    stderr_truncated=False,
                    duration_ms=42,
                    output_files=[CodeOutputFile(filename="report.md", content=b"# Draft 1\n")],
                ),
                seen_codes=[],
                seen_inputs=[],
            )
            ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=AppSettings(artifact=artifact_settings))
            tool_fn = code_execution_tool(ctx, backend=backend)

            with pytest.raises(ToolException):
                await tool_fn.coroutine(code="print(1)", input_artifact_ids=[other_art.id])

            res1 = json.loads(await tool_fn.coroutine(code="print('v1')", input_artifact_ids=[history_art.id]))
            assert res1["exit_code"] == 0
            assert len(res1["artifacts"]) == 1
            first_id = res1["artifacts"][0]["artifact_id"]
            mounted_names = {item["filename"] for item in res1["mounted_inputs"]}
            assert "sales.csv" in mounted_names
            assert "notes.md" in mounted_names
            assert not any(".." in name for name in mounted_names)

            backend.next_result = CodeExecutionResult(
                exit_code=0,
                stdout="v2 ok\n",
                stderr="",
                stdout_truncated=False,
                stderr_truncated=False,
                duration_ms=25,
                output_files=[CodeOutputFile(filename="report.md", content=b"# Final Report v2\n")],
            )
            res2 = json.loads(await tool_fn.coroutine(code="print('v2')"))
            assert len(res2["artifacts"]) == 1
            second_id = res2["artifacts"][0]["artifact_id"]
            assert second_id == first_id
            assert any(f.filename == "report.md" and f.content == b"# Draft 1\n" for f in backend.seen_inputs[-1])

            async with sessions() as db:
                stored = await db.get(Artifact, second_id)
                assert storage_path(root, stored.storage_key).read_bytes() == b"# Final Report v2\n"
                reads = (await db.scalars(select(RunArtifactRead).where(RunArtifactRead.run_id == claimed.id))).all()
                assert any(r.source_artifact_id == history_art.id for r in reads)

            backend.next_result = CodeExecutionResult(
                exit_code=1,
                stdout="",
                stderr="ZeroDivisionError: division by zero\n",
                stdout_truncated=False,
                stderr_truncated=True,
                duration_ms=8,
                output_files=[],
            )
            err_res = json.loads(await tool_fn.coroutine(code="1 / 0"))
            assert err_res["exit_code"] == 1
            assert "ZeroDivisionError" in err_res["stderr"]
            assert err_res["artifacts"] == []

    asyncio.run(exercise())


def test_delivery_enforcement_and_rewind_safety_with_execute_python(tmp_path: Path) -> None:
    """execute_python 满足产物交付补救，且仅在未产生任何生成产物时允许失败后检查点回退。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                disabled_run = await create_run(
                    db,
                    1,
                    input_text="帮我生成一个 test.xlsx 表格",
                    session_id="session",
                    thread_id="checkpoint-thread",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                    agent_builtin_capabilities=[],
                )
            disabled_done = await execute_text_run(
                sessions,
                disabled_run.id,
                ScriptedModel(responses=[AIMessage(content="未开启代码执行工具，以下直接展示文本。")]),
                tmp_path / "cp1.db",
                resolve_tools=make_worker_tool_resolver(sessions),
            )
            assert disabled_done.state == RunState.COMPLETED

            async with sessions.begin() as db:
                safe_fail = await create_run(db, 1, input_text="安全回退", model_id=1, agent_builtin_capabilities=["code_execution"])
                claimed_safe = await claim_run(db, safe_fail.id)
                cid = str(uuid4())
                await reserve_tool_call(db, claimed_safe.id, claimed_safe.lease_token)
                await append_tool_event(db, claimed_safe.id, claimed_safe.lease_token, RunEventType.TOOL_STARTED, cid, "execute_python")
                await append_tool_event(db, claimed_safe.id, claimed_safe.lease_token, RunEventType.TOOL_FAILED, cid, "execute_python")
                failed_safe = await fail_run(db, claimed_safe.id, claimed_safe.lease_token, "model_error")
                assert await can_rewind_failed_run(db, failed_safe) is True

                staged_fail = await create_run(db, 1, input_text="已有产物", model_id=1, agent_builtin_capabilities=["code_execution"])
                claimed_staged = await claim_run(db, staged_fail.id)
                cid2 = str(uuid4())
                await reserve_tool_call(db, claimed_staged.id, claimed_staged.lease_token)
                await append_tool_event(db, claimed_staged.id, claimed_staged.lease_token, RunEventType.TOOL_STARTED, cid2, "execute_python")
                await append_tool_event(db, claimed_staged.id, claimed_staged.lease_token, RunEventType.TOOL_COMPLETED, cid2, "execute_python")
                db.add(
                    Artifact(
                        id=str(uuid4()),
                        owner_id=1,
                        run_id=claimed_staged.id,
                        source=ArtifactOrigin.GENERATED,
                        state=ArtifactState.PENDING,
                        filename="chart.png",
                        media_type="image/png",
                        byte_size=64,
                        sha256="a" * 64,
                        storage_key=uuid4().hex,
                        status=1,
                        is_deleted=0,
                    )
                )
                failed_staged = await fail_run(db, claimed_staged.id, claimed_staged.lease_token, "model_error")
                assert await can_rewind_failed_run(db, failed_staged) is False

    asyncio.run(exercise())


def test_real_docker_code_sandbox_generates_soe_chinese_artifacts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """真实 Docker 沙箱挂载输入并生成含国企常见中文字体的 PNG/XLSX/DOCX/PPTX/PDF 产物。"""
    image = get_config().CODE_SANDBOX_IMAGE
    inspect = subprocess.run(["docker", "image", "inspect", image], capture_output=True)
    if inspect.returncode != 0:
        pytest.skip(f"沙箱镜像 {image} 尚未构建")
    sandbox_dir = tmp_path / "code-sandbox"
    sandbox_dir.mkdir(mode=0o755)
    dep_dir = tmp_path / "tool-dependencies"
    dep_dir.mkdir(mode=0o700)

    script = """
import pathlib
import matplotlib.pyplot as plt
import pandas as pd
import openpyxl
from docx import Document
from pptx import Presentation
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas
import soe_fonts

df = pd.read_csv('/input/metrics.csv')
total = int(df['数值'].sum())
print('TOTAL:', total)

fig, ax = plt.subplots()
ax.bar(df['项目'], df['数值'])
ax.set_title('国企季度统计分析图')
fig.savefig('/output/chart.png')

wb = openpyxl.Workbook()
ws = wb.active
ws.title = '统计汇总'
ws.append(['项目', '数值'])
for _, row in df.iterrows():
    ws.append([row['项目'], int(row['数值'])])
ws.append(['合计', '=SUM(B2:B3)'])
wb.save('/output/report.xlsx')

doc = Document()
doc.add_heading('季度工作报告', level=1)
doc.add_paragraph(f'累计数值：{total}')
doc.save('/output/report.docx')

prs = Presentation()
slide = prs.slides.add_slide(prs.slide_layouts[0])
slide.shapes.title.text = '汇报材料'
prs.save('/output/report.pptx')

registered = soe_fonts.register_reportlab_fonts()
assert registered, 'missing registered SOE fonts'
c = canvas.Canvas('/output/report.pdf', pagesize=A4)
font_name = 'FangSong' if 'FangSong' in registered else registered[0]
c.setFont(font_name, 14)
c.drawString(72, 760, '关于印发季度数据分析报告的通知（国企红头标准字体测试）')
c.save()
"""

    async def exercise() -> None:
        backend = DockerCodeSandbox(
            CodeSandboxSettings(
                image=image,
                storage_dir=str(sandbox_dir),
                dependency_storage_dir=str(dep_dir),
            ),
        )
        result = await backend.execute(
            script,
            input_files=[CodeInputFile(filename="metrics.csv", content="项目,数值\n营收,100\n利润,45\n".encode("utf-8"))],
            timeout_seconds=30,
        )
        assert result.exit_code == 0, result.stderr
        assert "TOTAL: 145" in result.stdout
        assert (dep_dir / ".capacity.lock").is_file()
        by_name = {item.filename: item.content for item in result.output_files}
        assert set(by_name) == {"chart.png", "report.xlsx", "report.docx", "report.pptx", "report.pdf"}
        assert by_name["chart.png"].startswith(b"\x89PNG\r\n\x1a\n")
        assert by_name["report.pdf"].startswith(b"%PDF-")

    asyncio.run(exercise())


def test_docker_code_sandbox_uses_configured_dependency_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """DockerCodeSandbox 的工作目录锁与资源标签必须遵循注入的 dependency_storage_dir，避免写只读根文件系统。"""
    import app.services.tools.code_sandbox as code_sandbox_module

    sandbox_dir = tmp_path / "sandbox"
    dep_dir = tmp_path / "deps"
    seen_commands: list[tuple[str, ...]] = []

    class FakeProcess:
        def __init__(self) -> None:
            self.returncode = 0
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self.stdout.feed_data(b"ok\n")
            self.stdout.feed_eof()
            self.stderr.feed_eof()

        async def wait(self) -> int:
            return 0

        def kill(self) -> None:
            pass

    async def fake_exec(*args: str, **_kwargs):
        seen_commands.append(args)
        return FakeProcess()

    async def fake_remove(_name: str) -> None:
        return None

    monkeypatch.setattr(code_sandbox_module.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(code_sandbox_module, "remove_container", fake_remove)

    async def exercise() -> None:
        backend = DockerCodeSandbox(
            CodeSandboxSettings(
                storage_dir=str(sandbox_dir),
                dependency_storage_dir=str(dep_dir),
            ),
        )
        result = await backend.execute("print('ok')", input_files=[], timeout_seconds=10)
        assert result.exit_code == 0
        assert (dep_dir / ".capacity.lock").is_file()

    asyncio.run(exercise())
    assert seen_commands
    expected_scope = hashlib.sha256(str(dep_dir.resolve()).encode()).hexdigest()[:24]
    assert f"y-point.scope={expected_scope}" in seen_commands[0]
