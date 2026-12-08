# -*- coding: utf-8 -*-
# @Time    : 2026-10-27 17:02:02
# @Author  : yangyuexiong
# @File    : test_generated_artifact_reuse.py

"""生成产物只能由后续同会话 Run 按需读取。"""

import asyncio
import hashlib
import json
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.v1 import artifacts as artifact_api
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.artifact import Artifact
from app.models.artifact import ArtifactSource
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
import app.services.tools.sandbox.sessions as sandbox_sessions_module
import app.services.tools.builtin.session_files as session_files_module
import app.services.tools.assembly as worker_tools
from app.services.artifacts.sources import load_read_source_artifact_ids
from app.services.artifacts.message_attachments import load_message_artifacts
from app.services.runs.lifecycle import claim_run, complete_run, create_run, get_owned_messages
from app.services.tools.assembly import make_worker_tool_resolver
from tests.artifact_fixtures import StaticCodeSandbox, build_docx_bytes, build_pdf_bytes, build_xlsx_bytes


def test_generated_artifacts_are_read_on_demand_with_session_scope(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证旧产物按需读取、会话隔离和读取来源持久化。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：验证旧产物按需读取、会话隔离和读取来源持久化。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reuse.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "artifacts"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(sandbox_sessions_module, "artifact_root", lambda _settings=None: root)
        monkeypatch.setattr(session_files_module, "artifact_root", lambda _settings=None: root)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            first_session = AgentSession(id="a" * 36, owner_id=1, agent_id=1, thread_id="a" * 35 + "1", title="续编辑", archived=False, version=1)
            other_session = AgentSession(id="b" * 36, owner_id=1, agent_id=1, thread_id="b" * 35 + "1", title="其他会话", archived=False, version=1)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="reuse-owner", password="unused", role="user", status=1, is_deleted=0))
                db.add(
                    AgentConfig(
                        id=1,
                        owner_id=1,
                        name="Reusable",
                        system_prompt="续编辑助手",
                        default_model_id=1,
                        temperature=Decimal("1"),
                        max_output_tokens=512,
                        enabled=True,
                        version=1,
                        is_deleted=0,
                        status=1,
                    ),
                )
                db.add(
                    ProviderConnection(
                        id=1,
                        name="reuse",
                        name_key="reuse",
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
                        external_id="reuse-model",
                        display_name="Reuse model",
                        verified_capabilities=["text", "tools"],
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                db.add_all([first_session, other_session])
                await db.flush()
                snapshot = dict(
                    agent_config_version=1,
                    agent_system_prompt="续编辑助手",
                    agent_temperature=Decimal("1.00"),
                    agent_max_output_tokens=512,
                    model_id=1,
                )
                prior = await create_run(db, 1, agent_id=1, session_id=first_session.id, thread_id=first_session.thread_id, input_text="生成文件", **snapshot)
                other = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id=other_session.id,
                    thread_id=other_session.thread_id,
                    input_text="其他会话文件",
                    **snapshot,
                )
                for run in (prior, other):
                    claimed = await claim_run(db, run.id)
                    await complete_run(db, run.id, claimed.lease_token, final_text="已生成")

                files = [
                    (prior, "notes.md", "text/markdown", b"# First\nReusable notes"),
                    (prior, "page.html", "text/html", b"<p>Visible</p><script>hidden</script>"),
                    (prior, "report.pdf", "application/pdf", build_pdf_bytes("# PDF\nReuse PDF")),
                    (
                        prior,
                        "draft.docx",
                        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                        build_docx_bytes("# DOCX\nReuse DOCX"),
                    ),
                    (
                        prior,
                        "data.xlsx",
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        build_xlsx_bytes([("Results", [["Name", "Value"], ["Reuse XLSX", 1]])]),
                    ),
                    (other, "private.txt", "text/plain", b"Other session secret"),
                ]
                artifact_ids = {}
                for index, (run, filename, media_type, content) in enumerate(files, start=1):
                    key = f"{index:032x}"
                    artifact = Artifact(
                        id=f"{index:08d}-0000-4000-8000-000000000000",
                        owner_id=1,
                        run_id=run.id,
                        filename=filename,
                        media_type=media_type,
                        byte_size=len(content),
                        sha256=hashlib.sha256(content).hexdigest(),
                        storage_key=key,
                        source="generated",
                        state="ready",
                        is_deleted=0,
                        status=1,
                    )
                    db.add(artifact)
                    (root / key).write_bytes(content)
                    artifact_ids[filename] = artifact.id
                current = await create_run(
                    db,
                    1,
                    agent_id=1,
                    session_id=first_session.id,
                    thread_id=first_session.thread_id,
                    input_text="修改先前的文件",
                    **snapshot,
                )
                await claim_run(db, current.id)

            sandbox = StaticCodeSandbox([{"merged.txt": "合并后的内容".encode("utf-8")}])
            async with sessions() as db:
                resolved = await make_worker_tool_resolver(sessions, sandbox_manager=sandbox.manager())(db, current)
                tools, approvals = resolved.tools, resolved.interrupt_on
            assert approvals == {}
            by_name = {item.name: item for item in tools}
            listed = json.loads(await by_name["list_session_files"].ainvoke({}))
            assert {item["filename"] for item in listed} == {"notes.md", "page.html", "report.pdf", "draft.docx", "data.xlsx"}
            expected = {
                "notes.md": "Reusable notes",
                "page.html": "Visible",
                "report.pdf": "Reuse PDF",
                "draft.docx": "Reuse DOCX",
                "data.xlsx": "Reuse XLSX",
            }
            for filename, term in expected.items():
                result = json.loads(
                    await by_name["read_session_file"].ainvoke(
                        {
                            "artifact_id": artifact_ids[filename],
                        },
                    ),
                )
                assert result["artifact_id"] == artifact_ids[filename]
                assert term in result["content"]
                if filename == "page.html":
                    assert "hidden" not in result["content"]
            rejected = json.loads(
                await by_name["read_session_file"].ainvoke(
                    {
                        "artifact_id": artifact_ids["private.txt"],
                    },
                ),
            )
            assert rejected["error"] == "generated_artifact_unavailable"
            assert "content" not in rejected and "private.txt" not in json.dumps(rejected)
            await by_name["read_session_file"].ainvoke(
                {
                    "artifact_id": artifact_ids["notes.md"],
                },
            )
            generated_result = json.loads(
                await by_name["execute_python"].ainvoke(
                    {
                        "code": "open('/workspace/merged.txt', 'w').write('合并后的内容')",
                    },
                ),
            )
            assert "merged.txt" in generated_result["workspace_changed_files"]
            generated = json.loads(
                await by_name["publish_workspace_file"].ainvoke({"path": "merged.txt"})
            )
            source_ids = [artifact_ids[filename] for filename in expected]
            async with sessions() as db:
                assert await load_read_source_artifact_ids(db, 1, [generated["artifact_id"]]) == {
                    generated["artifact_id"]: source_ids,
                }
                assert await load_read_source_artifact_ids(db, 2, [generated["artifact_id"]]) == {}
                links = (await db.scalars(select(ArtifactSource).where(ArtifactSource.target_artifact_id == generated["artifact_id"]))).all()
                assert [link.position for link in links] == list(range(len(source_ids)))
            async with sessions.begin() as db:
                deleted = await db.get(Artifact, artifact_ids["notes.md"])
                deleted.state = "deleted"
                expired = await db.get(Artifact, artifact_ids["page.html"])
                expired.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            (root / f"{3:032x}").write_bytes(b"changed")
            for filename in ("notes.md", "page.html"):
                rejected = json.loads(
                    await by_name["read_session_file"].ainvoke(
                        {
                            "artifact_id": artifact_ids[filename],
                        },
                    ),
                )
                assert rejected["error"] == "generated_artifact_unavailable" and "content" not in rejected
            with pytest.raises(ValueError, match="文件不可读取"):
                await by_name["read_session_file"].ainvoke(
                    {
                        "artifact_id": artifact_ids["report.pdf"],
                    },
                )
            listed_after = json.loads(await by_name["list_session_files"].ainvoke({}))
            assert {item["filename"] for item in listed_after} == {"merged.txt", "report.pdf", "draft.docx", "data.xlsx"}
            async with sessions.begin() as db:
                active = await db.get(AgentRun, current.id)
                await complete_run(db, current.id, active.lease_token, final_text="合并文件已生成")
            async with sessions() as db:
                assert await load_read_source_artifact_ids(db, 1, [generated["artifact_id"]]) == {
                    generated["artifact_id"]: source_ids,
                }
                messages = await get_owned_messages(db, current.id, 1)
                rendered = await load_message_artifacts(db, 1, [messages[-1]])
                assert rendered[messages[-1].id][0]["read_source_artifact_ids"] == source_ids
                actor = await db.get(Admin, 1)
                detail = json.loads((await artifact_api.read_artifact(generated["artifact_id"], actor=actor, db=db)).body)["data"]
                listed = json.loads((await artifact_api.list_run_artifacts(current.id, actor=actor, db=db)).body)["data"]
                assert detail["read_source_artifact_ids"] == source_ids
                assert listed[0]["read_source_artifact_ids"] == source_ids
        finally:
            await engine.dispose()

    asyncio.run(exercise())
