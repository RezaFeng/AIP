# -*- coding: utf-8 -*-
"""验证 #66 Phase 1：遗留工具清理、统一会话文件分页读取、累加 tool_search、简化 read_tool_result 与内置工具目录 SSOT。"""

import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from langchain_core.tools import ToolException

from app.core.config import get_config
from app.core.enums.common import MessageRole
from app.core.enums.run import RunCallKind, RunEventType
from app.core.enums.tool import ToolKind
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.models.run import AgentMessageAttachment
from app.models.run import AgentRun
from app.models.run import AgentRunMessage
from app.models.session import AgentSession
from app.models.artifact import Artifact
from app.models.run import RunArtifactRead
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.artifacts.store import artifact_root, stage_generated_artifact, storage_path
from app.services.tools.definitions import list_builtin_tools
from app.services.tools.tool_search import MAX_LOADED_DEFERRED_TOOLS, merge_selection
from app.services.runs.queries import load_run_calls
from app.services.tools.assembly import make_worker_tool_resolver, resolve_run_toolset
from app.services.runs.events import append_tool_event
from app.services.runs.lifecycle import claim_run, complete_run, create_run, fail_run, reserve_tool_call
from app.services.tools.builtin.session_files import list_session_files_tool, read_session_file_tool
from app.services.tools.registry import ToolContext
from app.services.tools.builtin.tool_results import deliver_script_result, result_reader_tool
from app.services.tools.user_tools import ScriptToolSource
from tests.test_ag_ui import environment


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
