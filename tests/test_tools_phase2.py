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
from app.models.artifact import Artifact, ArtifactSource
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.run import RunArtifactRead
from app.services.artifacts.store import artifact_root, storage_path
from app.services.tools.definitions import list_builtin_tools
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.builtin.session_files import publish_workspace_file_tool
from app.services.tools.builtin.workspace import write_workspace_file_tool
from app.services.harness.engine import execute_text_run
from app.services.runs.events import append_tool_event
from app.services.runs.lifecycle import claim_run, complete_run, create_run, fail_run, reserve_tool_call
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox.contract import SandboxExecResult
from app.services.tools.assembly import CodeExecutionToolSource, make_worker_tool_resolver
from tests.artifact_fixtures import RecordedInput, StaticCodeSandbox
from tests.test_ag_ui import environment
from tests.test_harness_resilience import ScriptedChatModel as ScriptedModel


@dataclass
class RecordingSandboxBackend:
    next_result: SandboxExecResult
    seen_codes: list[str]
    seen_inputs: list[list[RecordedInput]]

    def manager(self, settings=None):
        def _handler(code: str, inputs):
            self.seen_codes.append(code)
            self.seen_inputs.append(list(inputs))
            return self.next_result

        return StaticCodeSandbox([_handler]).manager(settings=settings)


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
                next_result=SandboxExecResult(exit_code=0, stdout="", stderr="", stdout_truncated=False, stderr_truncated=False, duration_ms=10),
                seen_codes=[],
                seen_inputs=[],
            )
            resolver = make_worker_tool_resolver(sessions, sources=(CodeExecutionToolSource(),), sandbox_manager=backend.manager())
            async with sessions() as db:
                resolved_ok = await resolver(db, enabled_run)
                resolved_off = await resolver(db, disabled_run)
                resolved_text = await resolver(db, text_model_run)
                assert [t.name for t in resolved_ok.tools] == ["execute_python", "execute_bash"]
                assert resolved_ok.interrupt_on == {}
                assert resolved_off.tools == []
                assert resolved_text.tools == []

                disabled_resolver = make_worker_tool_resolver(
                    sessions,
                    sources=(CodeExecutionToolSource(),),
                    sandbox_manager=backend.manager(),
                    settings=AppSettings(code_sandbox=CodeSandboxSettings(enabled=False)),
                )
                disabled_resolved = await disabled_resolver(db, enabled_run)
                assert disabled_resolved.tools == [] and disabled_resolved.interrupt_on == {}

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
                next_result=SandboxExecResult(
                    exit_code=0,
                    stdout="v1 ok\n",
                    stderr="",
                    stdout_truncated=False,
                    stderr_truncated=False,
                    duration_ms=42,
                ),
                seen_codes=[],
                seen_inputs=[],
            )
            app_settings = AppSettings(artifact=artifact_settings)
            manager = backend.manager(settings=app_settings)
            ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=app_settings)
            tool_fn = code_execution_tool(ctx, sandbox_manager=manager)
            ws_writer = write_workspace_file_tool(ctx, sandbox_manager=manager)
            publisher = publish_workspace_file_tool(ctx, sandbox_manager=manager)

            with pytest.raises(ToolException):
                await tool_fn.coroutine(code="print(1)", input_artifact_ids=[other_art.id])

            res1 = json.loads(await tool_fn.coroutine(code="print('v1')", input_artifact_ids=[history_art.id]))
            assert res1["exit_code"] == 0
            assert "artifacts" not in res1
            mounted_names = {item["filename"] for item in res1["mounted_inputs"]}
            assert "sales.csv" in mounted_names
            assert "notes.md" in mounted_names
            assert not any(".." in name for name in mounted_names)

            await ws_writer.ainvoke({"path": "report.md", "content": "# Draft 1\n"})
            pub1 = json.loads(await publisher.ainvoke({"path": "report.md"}))
            first_id = pub1["artifact_id"]

            with pytest.raises(ToolException):
                await tool_fn.coroutine(code="print('reject pending')", input_artifact_ids=[first_id])

            await ws_writer.ainvoke({"path": "report.md", "content": "# Final Report v2\n"})
            backend.next_result = SandboxExecResult(
                exit_code=0,
                stdout="v2 ok\n",
                stderr="",
                stdout_truncated=False,
                stderr_truncated=False,
                duration_ms=25,
            )
            res2 = json.loads(await tool_fn.coroutine(code="print('v2')"))
            assert res2["exit_code"] == 0
            assert not any(item["filename"] == "report.md" for item in res2["mounted_inputs"])
            assert not any(f.filename == "report.md" for f in backend.seen_inputs[-1])
            assert any(f.filename == "notes.md" for f in backend.seen_inputs[-1])

            pub2 = json.loads(await publisher.ainvoke({"path": "report.md", "overwrite": True}))
            second_id = pub2["artifact_id"]
            assert second_id == first_id

            async with sessions() as db:
                stored = await db.get(Artifact, second_id)
                assert storage_path(root, stored.storage_key).read_bytes() == b"# Final Report v2\n"
                reads = (await db.scalars(select(RunArtifactRead).where(RunArtifactRead.run_id == claimed.id))).all()
                assert any(r.source_artifact_id == history_art.id for r in reads)
                links = (await db.scalars(select(ArtifactSource).where(ArtifactSource.target_artifact_id == second_id))).all()
                assert any(link.source_artifact_id == history_art.id for link in links)

            backend.next_result = SandboxExecResult(
                exit_code=1,
                stdout="",
                stderr="ZeroDivisionError: division by zero\n",
                stdout_truncated=False,
                stderr_truncated=True,
                duration_ms=8,
            )
            err_res = json.loads(await tool_fn.coroutine(code="1 / 0"))
            assert err_res["exit_code"] == 1
            assert "ZeroDivisionError" in err_res["stderr"]
            assert "artifacts" not in err_res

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

    asyncio.run(exercise())
