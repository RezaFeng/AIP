# -*- coding: utf-8 -*-
# @Time    : 2026-10-24 22:29:06
# @Author  : yangyuexiong
# @File    : test_worker_tools.py

"""验证正式 worker 文件工具在调用当下重新检查授权。"""

import asyncio
import io
import json
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi import UploadFile
from langchain_core.tools import ToolException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_message_attachment import AgentMessageAttachment
from app.models.agent_run_message import AgentRunMessage
from app.models.agent_session import AgentSession
from app.models.artifact import Artifact
from app.models.base import Base, shanghai_now
from app.models.model_catalog import ModelCatalog
from app.models.provider_connection import ProviderConnection
from app.services import session_files as session_files_module, worker_tools as worker_tools_module
from app.services.artifact_store import save_upload
from app.services.run_manager import claim_run, create_run, request_cancel
from app.services.worker_tools import make_worker_tool_resolver
from app.services.tool_registry import ToolRegistry, ToolSpec


def test_text_artifact_tool_rechecks_authorization(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """工具只读取当前有效用户的小型文本文件。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：工具只读取当前有效用户的小型文本文件。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'worker-tools.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "private-artifacts"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(worker_tools_module, "artifact_root", lambda: root)
        monkeypatch.setattr(session_files_module, "artifact_root", lambda: root)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tool-owner", password="not-used", role="user", status=1, is_deleted=0))
                db.add(Admin(id=2, username="other-owner", password="not-used", role="user", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="文件助手", default_model_id=1))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="test",
                        name_key="test",
                        kind="ollama",
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="tool-model",
                        display_name="tool-model",
                        creator_id=1,
                        verified_capabilities=["tools"],
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add(AgentSession(id="session-1", owner_id=1, agent_id=1, thread_id="thread-1", title="文件会话"))
                owned, _ = await save_upload(UploadFile(file=io.BytesIO(b"owned text"), filename="owned.txt"), 1, root)
                foreign, _ = await save_upload(UploadFile(file=io.BytesIO(b"foreign text"), filename="foreign.txt"), 2, root)
                unattached, _ = await save_upload(UploadFile(file=io.BytesIO(b"orphan text"), filename="orphan.txt"), 1, root)
                db.add_all([owned, foreign, unattached])
                plain = await create_run(db, 1)
                enabled = await create_run(
                    db,
                    1,
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=512,
                    session_id="session-1",
                    thread_id="thread-1",
                    input_text="处理会话文件",
                )
                message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == enabled.id))
                db.add(
                    AgentMessageAttachment(
                        message_id=message_id,
                        artifact_id=owned.id,
                        position=0,
                        filename=owned.filename,
                        media_type=owned.media_type,
                        byte_size=owned.byte_size,
                        included_in_context=True,
                    ),
                )
                await claim_run(db, plain.id)
                await claim_run(db, enabled.id)
            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                assert await resolver(db, plain) == ([], {})
                tools, interrupt_on = await resolver(db, enabled)
            assert interrupt_on == {}
            assert {item.name for item in tools} == {
                "list_session_files",
                "read_session_file",
                "update_task_list",
                "create_text_artifact",
                "create_document_artifact",
                "create_spreadsheet_artifact",
                "create_presentation_artifact",
            }
            list_tool, read_tool = (next(item for item in tools if item.name == name) for name in ("list_session_files", "read_session_file"))
            assert json.loads(await list_tool.ainvoke({})) == [
                {
                    "artifact_id": owned.id,
                    "filename": "owned.txt",
                    "media_type": "text/plain",
                    "origin": "upload",
                    "byte_size": 10,
                },
            ]
            result = json.loads(
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                ),
            )
            assert result["filename"] == "owned.txt" and result["content"] == "owned text" and result["origin"] == "upload"
            create_tool = next(item for item in tools if item.name == "create_text_artifact")
            created = json.loads(
                await create_tool.ainvoke(
                    {
                        "filename": "summary.txt",
                        "content": "generated summary",
                    },
                ),
            )
            assert (
                json.loads(
                    await create_tool.ainvoke(
                        {
                            "filename": "summary.txt",
                            "content": "generated summary",
                        },
                    ),
                )
                == created
            )
            with pytest.raises(ValueError, match="冲突"):
                await create_tool.ainvoke(
                    {
                        "filename": "summary.txt",
                        "content": "different",
                    },
                )
            async with sessions() as db:
                staged = await db.get(Artifact, created["artifact_id"])
                assert staged.state == "pending" and staged.run_id == enabled.id
                assert (root / staged.storage_key).read_text() == "generated summary"
            doc_tool = next(item for item in tools if item.name == "create_document_artifact")
            pdf = json.loads(
                await doc_tool.ainvoke(
                    {
                        "filename": "summary.pdf",
                        "content": "# Summary\n\nGenerated summary",
                    },
                ),
            )
            sheet_tool = next(item for item in tools if item.name == "create_spreadsheet_artifact")
            xlsx = json.loads(
                await sheet_tool.ainvoke(
                    {
                        "filename": "summary.xlsx",
                        "sheets": [
                            {
                                "name": "Summary",
                                "rows": [["Item", "Value"], ["Result", "generated"]],
                            },
                        ],
                    },
                ),
            )
            async with sessions() as db:
                assert (await db.get(Artifact, pdf["artifact_id"])).media_type == "application/pdf"
                assert (await db.get(Artifact, xlsx["artifact_id"])).media_type == ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
            for artifact_id in (foreign.id, unattached.id):
                rejected = json.loads(
                    await read_tool.ainvoke(
                        {
                            "artifact_id": artifact_id,
                        },
                    ),
                )
                assert rejected["error"] == "generated_artifact_unavailable"
            async with sessions.begin() as db:
                item = await db.get(type(owned), owned.id)
                item.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            expired_result = json.loads(
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                ),
            )
            assert expired_result["error"] == "generated_artifact_unavailable"
            assert json.loads(await list_tool.ainvoke({})) == []
            async with sessions.begin() as db:
                item = await db.get(type(owned), owned.id)
                item.expires_at = shanghai_now(naive=True) + timedelta(days=1)
                owner = await db.get(Admin, 1)
                owner.status = 0
            with pytest.raises(ValueError, match="工具授权已失效"):
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                )
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
            with pytest.raises(ValueError, match="工具授权已失效"):
                await create_tool.ainvoke(
                    {
                        "filename": "other.txt",
                        "content": "x",
                    },
                )
            async with sessions.begin() as db:
                provider = await db.get(ProviderConnection, 1)
                provider.status = 0
            with pytest.raises(ValueError, match="工具授权已失效"):
                await read_tool.ainvoke(
                    {
                        "artifact_id": owned.id,
                    },
                )
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
            async with sessions.begin() as db:
                provider = await db.get(ProviderConnection, 1)
                provider.status = 1
            async with sessions.begin() as db:
                owner = await db.get(Admin, 1)
                owner.status = 1
                await request_cancel(db, enabled.id, 1)
            with pytest.raises(ValueError, match="工具授权已失效"):
                await list_tool.ainvoke({})
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_tool_registry_rejects_unsafe_declarations() -> None:
    """写工具必须声明审批与可核对的恢复策略。"""
    registry = ToolRegistry()

    def factory(context):
        """实例化测试工具，并复用统一执行上下文。"""
        return None

    def enabled(run):
        """按测试状态判断当前运行是否允许启用工具。"""
        return True

    registry.register(ToolSpec("owned_read", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="重复"):
        registry.register(ToolSpec("owned_read", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="冲突"):
        registry.register(ToolSpec("read_file", factory, enabled, False, "read", "safe"))
    with pytest.raises(ValueError, match="写工具"):
        registry.register(ToolSpec("write_external", factory, enabled, False, "write", "idempotent"))
    with pytest.raises(ValueError, match="写工具"):
        registry.register(ToolSpec("write_external", factory, enabled, True, "write", "safe"))
    registry.register(ToolSpec("stage_text", factory, enabled, False, "write", "idempotent", staged=True))
