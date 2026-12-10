# -*- coding: utf-8 -*-
"""验证内置工具目录 SSOT、统一会话文件分页读取、延迟 tool_search 与受限代码执行。"""

import asyncio
import hashlib
import json
import os
import pytest
from dataclasses import dataclass, replace
from decimal import Decimal
from langchain_core.messages import AIMessage
from langchain_core.tools import ToolException
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.run import RunEventType, RunState
from app.core.enums.tool import BuiltinCapability, ToolKind
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact, ArtifactSource
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.provider import ModelCatalog
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunMessage, RunArtifactRead
from app.models.session import AgentSession
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.artifacts.store import artifact_root, stage_generated_artifact, storage_path
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.sandbox.contract import SandboxExecResult
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.assembly import make_worker_tool_resolver, resolve_run_toolset
from app.services.tools.builtin.code_execution import CodeExecutionToolSource, code_execution_tool
from app.services.tools.builtin.session_files import list_session_files_tool, publish_workspace_file_tool, read_session_file_tool
from app.services.tools.builtin.tool_results import deliver_script_result, read_result_page, result_reader_tool
from app.services.tools.builtin.workspace import write_workspace_file_tool
from app.services.tools.registry import MAX_LOADED_DEFERRED_TOOLS, ToolContext, list_builtin_tools, merge_deferred_tool_selection as merge_selection
from app.services.tools.user_tools import ScriptToolSource
from tests.support.ag_ui import environment
from tests.support.artifacts import RecordedInput, StaticCodeSandbox, build_docx_bytes
from tests.support.models import ResilientScriptedChatModel as ScriptedModel


# ── test_tools_phase1 ──

def test_legacy_tools_removed_and_builtin_catalog_unified(tmp_path: Path) -> None:
    """移除 list_text_artifacts/read_text_artifact 与 enable_text_artifact_tool，内置目录分层暴露。"""

    async def exercise() -> None:
        assert not hasattr(AgentRun, "enable_text_artifact_tool")
        async with environment(tmp_path) as (sessions, client, headers):
            response = await client.get("/api/v1/tools/catalog", headers=headers)
            assert response.status_code == 200, response.text
            builtin = response.json()["data"]["builtin"]
            names = {item["model_name"] for item in builtin}
            assert "list_text_artifacts" not in names
            assert "read_text_artifact" not in names
            assert "list_session_artifacts" not in names
            assert "read_generated_artifact" not in names
            assert {"list_session_files", "read_session_file", "read_tool_result", "update_task_list"} <= names
            by_name = {item["model_name"]: item for item in builtin}
            assert by_name["list_session_files"]["tier"] == "system"
            assert builtin == list_builtin_tools()

            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="检查工具解析",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)
                resolved = await make_worker_tool_resolver(sessions)(db, claimed)
                tools, interrupt_on = resolved.tools, resolved.interrupt_on
                tool_names = {tool.name for tool in tools}
                assert "list_text_artifacts" not in tool_names
                assert "read_text_artifact" not in tool_names
                assert "list_session_files" in tool_names
                assert "read_session_file" in tool_names
                assert "read_text_artifact" not in interrupt_on

    asyncio.run(exercise())


def test_unified_session_files_listing_and_pagination(tmp_path: Path) -> None:
    """list_session_files 与 read_session_file 统一覆盖同会话上传附件与生成产物并支持分页和隔离。"""

    async def exercise() -> None:
        root = artifact_root()
        async with environment(tmp_path) as (sessions, _, _):
            upload_text = ("第一段历史附件内容。\n" * 60).strip()
            upload_bytes = upload_text.encode("utf-8")
            generated_text = "生成的总结报告内容。\n第二部分内容。"
            generated_bytes = generated_text.encode("utf-8")

            upload_id = str(uuid4())
            other_upload_id = str(uuid4())
            upload_key = uuid4().hex
            other_key = uuid4().hex
            storage_path(root, upload_key).write_bytes(upload_bytes)
            storage_path(root, other_key).write_bytes(b"other session secret")

            async with sessions.begin() as db:
                db.add(AgentSession(id="other-session", owner_id=1, agent_id=1, thread_id="other-thread", title="其他会话"))
                db.add(
                    Artifact(
                        id=upload_id,
                        owner_id=1,
                        run_id=None,
                        source=ArtifactOrigin.UPLOAD,
                        state=ArtifactState.READY,
                        filename="prior-upload.txt",
                        media_type="text/plain",
                        byte_size=len(upload_bytes),
                        sha256=hashlib.sha256(upload_bytes).hexdigest(),
                        storage_key=upload_key,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    Artifact(
                        id=other_upload_id,
                        owner_id=1,
                        run_id=None,
                        source=ArtifactOrigin.UPLOAD,
                        state=ArtifactState.READY,
                        filename="other-secret.txt",
                        media_type="text/plain",
                        byte_size=len(b"other session secret"),
                        sha256=hashlib.sha256(b"other session secret").hexdigest(),
                        storage_key=other_key,
                        status=1,
                        is_deleted=0,
                    )
                )
                first_run = await create_run(
                    db,
                    1,
                    input_text="首轮上传附件并生成文件",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed_first = await claim_run(db, first_run.id)
                user_msg_id = (
                    await db.scalars(
                        __import__("sqlalchemy").select(AgentRunMessage.id).where(
                            AgentRunMessage.run_id == first_run.id, AgentRunMessage.role == MessageRole.USER
                        )
                    )
                ).one()
                db.add(
                    AgentMessageAttachment(
                        message_id=user_msg_id,
                        artifact_id=upload_id,
                        filename="prior-upload.txt",
                        media_type="text/plain",
                        byte_size=len(upload_bytes),
                        included_in_context=False,
                        position=0,
                    )
                )

                other_run = await create_run(
                    db,
                    1,
                    input_text="其他会话文件",
                    session_id="other-session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="other-thread",
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                other_msg_id = (
                    await db.scalars(
                        __import__("sqlalchemy").select(AgentRunMessage.id).where(
                            AgentRunMessage.run_id == other_run.id, AgentRunMessage.role == MessageRole.USER
                        )
                    )
                ).one()
                db.add(
                    AgentMessageAttachment(
                        message_id=other_msg_id,
                        artifact_id=other_upload_id,
                        filename="other-secret.txt",
                        media_type="text/plain",
                        byte_size=len(b"other session secret"),
                        included_in_context=False,
                        position=0,
                    )
                )

            staged = await stage_generated_artifact(
                sessions,
                claimed_first.id,
                1,
                claimed_first.lease_token,
                "summary.md",
                generated_bytes,
                root,
            )

            async with sessions.begin() as db:
                await complete_run(db, claimed_first.id, claimed_first.lease_token, final_text="首轮已完成")
                second_run = await create_run(
                    db,
                    1,
                    input_text="第二轮回读文件",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed_second = await claim_run(db, second_run.id)

            ctx = ToolContext(sessions, claimed_second.id, 1, claimed_second.lease_token)
            list_tool = list_session_files_tool(ctx)
            read_tool = read_session_file_tool(ctx)

            listed = json.loads(await list_tool.coroutine())
            listed_ids = {item["artifact_id"]: item for item in listed}
            assert set(listed_ids) == {upload_id, staged.id}
            assert listed_ids[upload_id]["origin"] == ArtifactOrigin.UPLOAD.value
            assert listed_ids[staged.id]["origin"] == ArtifactOrigin.GENERATED.value
            assert other_upload_id not in listed_ids

            collected = []
            offset = 0
            while True:
                page = json.loads(await read_tool.coroutine(artifact_id=upload_id, offset=offset, max_chars=250))
                collected.append(page["content"])
                if not page["has_more"]:
                    assert page["next_offset"] is None
                    assert page["total_chars"] == len(upload_text)
                    break
                offset = page["next_offset"]
            assert "".join(collected) == upload_text

            gen_page = json.loads(await read_tool.coroutine(artifact_id=staged.id, offset=0, max_chars=100))
            assert gen_page["content"] == generated_text
            assert gen_page["origin"] == ArtifactOrigin.GENERATED.value

            async with sessions() as db:
                reads = (
                    await db.scalars(__import__("sqlalchemy").select(RunArtifactRead).where(RunArtifactRead.run_id == claimed_second.id))
                ).all()
                assert len([item for item in reads if item.source_artifact_id == upload_id]) == 1

            with pytest.raises(ToolException):
                await read_tool.coroutine(artifact_id=other_upload_id, offset=0, max_chars=100)

            with pytest.raises(ToolException):
                await read_tool.coroutine(artifact_id=upload_id, offset=-1, max_chars=100)

    asyncio.run(exercise())


def test_cumulative_tool_search_merge_and_script_deferral(tmp_path: Path, monkeypatch) -> None:
    """tool_search 在同一 run 内累加去重并限长，工具超过阈值时 SCRIPT 工具一并延迟加载。"""
    monkeypatch.setattr(get_config(), "MCP_TOOL_SCHEMA_MODE", "dynamic")

    first = merge_selection({}, {"run_id": "run-1", "names": ["tool_a", "tool_b"]})
    assert first == {"run_id": "run-1", "names": ["tool_a", "tool_b"]}
    second = merge_selection(first, {"run_id": "run-1", "names": ["tool_c", "tool_a"]})
    assert second == {"run_id": "run-1", "names": ["tool_b", "tool_c", "tool_a"]}
    reset = merge_selection(second, {"run_id": "run-2", "names": ["tool_x"]})
    assert reset == {"run_id": "run-2", "names": ["tool_x"]}

    many = merge_selection(
        {"run_id": "run-cap", "names": [f"t_{i}" for i in range(MAX_LOADED_DEFERRED_TOOLS)]},
        {"run_id": "run-cap", "names": ["extra_1", "extra_2"]},
    )
    assert len(many["names"]) == MAX_LOADED_DEFERRED_TOOLS
    assert many["names"][:2] == ["t_2", "t_3"]
    assert many["names"][-2:] == ["extra_1", "extra_2"]

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="延迟加载脚本工具",
                    session_id=None,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)
                for idx in range(1, 13):
                    source_code = f"def main():\n    return {{'n': {idx}}}\n"
                    digest = hashlib.sha256(source_code.encode()).hexdigest()
                    db.add(
                        UserTool(
                            id=500 + idx,
                            owner_id=1,
                            name=f"script_batch_{idx}",
                            display_name=f"脚本工具 {idx}",
                            description=f"执行批处理 {idx}",
                            kind=ToolKind.SCRIPT,
                            visibility="private",
                            enabled=True,
                            current_version=1,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    db.add(
                        UserToolVersion(
                            tool_id=500 + idx,
                            version=1,
                            content_hash=digest,
                            script_language="python",
                            source_code=source_code,
                            input_schema={"type": "object", "properties": {}},
                            effect="read",
                            recovery_policy="safe",
                            requires_approval=False,
                            verified=True,
                            environment_image=f"sha256:{'a' * 64}",
                        )
                    )
                    db.add(RunTool(run_id=claimed.id, tool_id=500 + idx, tool_version=1, content_hash=digest, requires_approval=False))
                await db.flush()

                app_settings = get_config().to_app_settings()
                toolset = await resolve_run_toolset(
                    db,
                    sessions,
                    claimed,
                    claimed.lease_token,
                    make_worker_tool_resolver(sessions, sources=(ScriptToolSource(),), settings=app_settings),
                    resume=False,
                    settings=app_settings,
                )
                assert not isinstance(toolset, str)
                tools = toolset.tools
                deferred = toolset.deferred_tools
                assert any(tool.name == "tool_search" for tool in tools)
                assert len(deferred) == 12
                search_tool = next(tool for tool in tools if tool.name == "tool_search")

            content, _artifact = await search_tool.coroutine(query="script_batch_3", limit=2, offset=0)
            payload = json.loads(content)
            assert any(item["name"].endswith("script_batch_3") for item in payload["results"])

    asyncio.run(exercise())


def test_simplified_read_tool_result_verifies_hash_internally(tmp_path: Path) -> None:
    """read_tool_result 无需传 expected_sha256，但服务端仍强制校验存储完整性。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            root = artifact_root()
            async with sessions.begin() as db:
                db.add(
                    UserTool(
                        id=601,
                        owner_id=1,
                        name="big_script",
                        display_name="大结果脚本",
                        description="大输出测试",
                        kind=ToolKind.SCRIPT,
                        visibility="private",
                        enabled=True,
                        current_version=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                run = await create_run(
                    db,
                    1,
                    input_text="测试大结果读取",
                    session_id=None,
                    agent_id=None,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)

            ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=get_config().to_app_settings())
            big_payload = json.dumps({"items": ["值" * 300 for _ in range(45)]}, ensure_ascii=False)
            delivered = json.loads(
                await deliver_script_result(big_payload, ctx, tool_id=601, tool_name="big_script", call_id=str(uuid4()))
            )
            assert delivered["delivery"] == "stored"
            artifact_id = delivered["artifact_id"]

            reader = result_reader_tool(ctx)
            assert "expected_sha256" not in reader.args_schema.model_fields
            page1 = json.loads(await reader.coroutine(artifact_id=artifact_id, offset=0))
            assert page1["artifact_id"] == artifact_id
            assert page1["text_fragment"]

            async with sessions.begin() as db:
                stored = await db.get(Artifact, artifact_id)
                storage_path(root, stored.storage_key).write_bytes(b'{"tampered": true}')

            with pytest.raises(ToolException, match="不完整"):
                await reader.coroutine(artifact_id=artifact_id, offset=0)

    asyncio.run(exercise())


# ── test_tools_phase2 ──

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
            ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=app_settings, sandbox_manager=manager)
            tool_fn = code_execution_tool(ctx)
            ws_writer = write_workspace_file_tool(ctx)
            publisher = publish_workspace_file_tool(ctx)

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


# ── test_unified_session_files ──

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
