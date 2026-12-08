import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.core.settings import CodeSandboxSettings
from app.services.tools.sandbox.bwrap import LocalBwrapBackend
from app.services.tools.sandbox.contract import SandboxBackend, SandboxInstance
from app.services.tools.sandbox.grep_kernel import (
    GREP_KERNEL_SOURCE,
    WorkspaceGrepQuery,
    compile_workspace_glob,
    grep_bytes_map,
    grep_directory,
    is_binary_bytes,
    is_noise_relpath,
    normalize_workspace_relpath,
)


def test_normalize_workspace_relpath_handles_prefix_root_and_rejects_escapes() -> None:
    assert normalize_workspace_relpath("drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace/drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("  /workspace/skills/demo/SKILL.md  ") == "skills/demo/SKILL.md"
    assert normalize_workspace_relpath("", allow_root=True) == ""
    assert normalize_workspace_relpath(".", allow_root=True) == ""
    assert normalize_workspace_relpath("/workspace", allow_root=True) == ""
    assert normalize_workspace_relpath("/workspace/", allow_root=True) == ""

    for bad in ("", ".", "/workspace", "../escape", "a/../b", "/etc/passwd", "/input/a.txt", ".yp-meta", "sub/.yp-hidden", "a\\b", "a\x00b"):
        with pytest.raises(ValueError):
            normalize_workspace_relpath(bad)


def test_is_binary_bytes_detects_nul_and_magic_headers() -> None:
    assert is_binary_bytes(b"") is False
    assert is_binary_bytes("中文文本 hello world\n".encode("utf-8")) is False
    assert is_binary_bytes(b"abc\x00def") is True
    assert is_binary_bytes(b"PK\x03\x04fake-docx") is True
    assert is_binary_bytes(b"%PDF-1.7\n1 0 obj") is True
    assert is_binary_bytes(b"\x89PNG\r\n\x1a\nrest") is True
    assert is_binary_bytes(b"\xff\xd8\xff\xe0jpeg") is True
    assert is_binary_bytes(b"GIF89a...") is True


def test_compile_workspace_glob_supports_bare_anchored_double_star_and_braces() -> None:
    bare_py = compile_workspace_glob("*.py")
    assert bare_py.match("main.py")
    assert bare_py.match("a/b/main.py")
    assert not bare_py.match("a/b/main.pyc")

    brace = compile_workspace_glob("*.{md,json}")
    assert brace.match("README.md")
    assert brace.match("notes/data.json")
    assert not brace.match("notes/data.txt")

    anchored = compile_workspace_glob("drafts/*.md")
    assert anchored.match("drafts/a.md")
    assert not anchored.match("drafts/sub/a.md")

    recursive = compile_workspace_glob("**/*.py")
    assert recursive.match("top.py")
    assert recursive.match("a/b/c.py")
    assert not recursive.match("a/b/c.txt")

    nested_skill = compile_workspace_glob("skills/**/references/*.md")
    assert nested_skill.match("skills/references/a.md")
    assert nested_skill.match("skills/officecli/references/guide.md")
    assert not nested_skill.match("skills/officecli/scripts/run.py")

    subtree = compile_workspace_glob("drafts/**")
    assert subtree.match("drafts/a.md")
    assert subtree.match("drafts/sub/b.txt")
    assert not subtree.match("other/a.md")

    assert is_noise_relpath("__pycache__/mod.py") is True
    assert is_noise_relpath(".git/config") is True
    assert is_noise_relpath("a/.yp-meta/x") is True
    assert is_noise_relpath("skills/demo/SKILL.md") is False


def test_grep_kernel_modes_context_merging_and_tri_mode_parity(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "drafts").mkdir(parents=True)
    (ws / "skills" / "demo" / "references").mkdir(parents=True)
    (ws / "__pycache__").mkdir(parents=True)

    older_py = ws / "drafts" / "calc.py"
    older_py.write_text(
        "line1\ndef foo(x[0]):\n    return 1\nline4\ndef foo(x[0]):\n    return 2\nline7\n",
        encoding="utf-8",
    )
    newer_md = ws / "skills" / "demo" / "references" / "guide.md"
    newer_md.write_text(
        "# 指南\n第一行\n匹配关键词：预算上限\n第四行\n第五行\n匹配关键词：预算上限2\n",
        encoding="utf-8",
    )
    binary_file = ws / "drafts" / "report.docx"
    binary_file.write_bytes(b"PK\x03\x04foo(x[0]) " + "预算上限".encode("utf-8") + b"\x00binary")
    noise_file = ws / "__pycache__" / "cached.py"
    noise_file.write_text("def foo(x[0]):\n", encoding="utf-8")

    os.utime(older_py, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    os.utime(newer_md, ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))

    raw_map = {
        "drafts/calc.py": older_py.read_bytes(),
        "skills/demo/references/guide.md": newer_md.read_bytes(),
        "drafts/report.docx": binary_file.read_bytes(),
        "__pycache__/cached.py": noise_file.read_bytes(),
    }
    mtimes = {
        "drafts/calc.py": 1_700_000_000_000_000_000,
        "skills/demo/references/guide.md": 1_800_000_000_000_000_000,
        "drafts/report.docx": 1_750_000_000_000_000_000,
        "__pycache__/cached.py": 1_760_000_000_000_000_000,
    }

    q_fixed = WorkspaceGrepQuery(pattern="def foo(x[0]):", fixed_strings=True, context_lines=2)
    dir_res = grep_directory(ws, q_fixed)
    mem_res = grep_bytes_map(raw_map, q_fixed, mtimes_ns=mtimes)
    proc = subprocess.run(
        [sys.executable, "-c", GREP_KERNEL_SOURCE],
        capture_output=True,
        text=True,
        check=True,
        env={
            **os.environ,
            "YP_GREP_QUERY": json.dumps(q_fixed.to_dict(), ensure_ascii=False),
            "YP_GREP_ROOT": str(ws),
        },
    )
    cli_payload = json.loads(proc.stdout)
    assert cli_payload["ok"] is True
    assert dir_res == mem_res == cli_payload["data"]
    assert dir_res["matched_files"] == 1
    assert dir_res["total_matches"] == 2
    assert dir_res["matches"][0]["path"] == "drafts/calc.py"
    assert dir_res["matches"][0]["lines"] == [
        "1-line1",
        "2:def foo(x[0]):",
        "3-    return 1",
        "4-line4",
        "5:def foo(x[0]):",
        "6-    return 2",
        "7-line7",
    ]

    q_cjk = WorkspaceGrepQuery(pattern="预算上限", include="*.{md,txt}", output_mode="files_with_matches")
    cjk_res = grep_directory(ws, q_cjk)
    assert cjk_res["files"] == [
        {
            "path": "skills/demo/references/guide.md",
            "workspace_path": "/workspace/skills/demo/references/guide.md",
        }
    ]
    assert cjk_res["total_matches"] == 2

    q_count = WorkspaceGrepQuery(pattern="return|预算上限", output_mode="count")
    count_res = grep_directory(ws, q_count)
    assert [item["path"] for item in count_res["counts"]] == [
        "skills/demo/references/guide.md",
        "drafts/calc.py",
    ]
    assert count_res["counts"][0]["count"] == 2
    assert count_res["counts"][1]["count"] == 2

    q_trunc = WorkspaceGrepQuery(pattern="line|return|第", max_results=2)
    trunc_res = grep_directory(ws, q_trunc)
    assert trunc_res["truncated"] is True
    assert trunc_res["total_matches"] > 2

    with pytest.raises(FileNotFoundError):
        grep_directory(ws, WorkspaceGrepQuery(pattern="x", path="missing/dir"))

    with pytest.raises(ValueError):
        grep_directory(ws, WorkspaceGrepQuery(pattern="[unclosed"))


def test_local_bwrap_backend_implements_sandbox_backend_and_grep_files(tmp_path: Path) -> None:
    async def scenario() -> None:
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap")))
        assert isinstance(backend, SandboxBackend)
        assert backend.backend_name == "bwrap"
        inst = await backend.create_session_sandbox(scope_key="u1:session:grep", ttl_seconds=120)
        assert isinstance(inst, SandboxInstance)
        try:
            await inst.write_file("notes/todo.md", "alpha\nBETA\ngamma\n".encode("utf-8"))
            res = await inst.grep_files(WorkspaceGrepQuery(pattern="beta", case_sensitive=False, path="notes"))
            assert res["matched_files"] == 1
            assert res["total_matches"] == 1
            assert res["matches"][0]["lines"] == ["2:BETA"]
        finally:
            await inst.destroy()
            await backend.aclose()

    asyncio.run(scenario())


async def _create_workspace_run_env(tmp_path: Path):
    from decimal import Decimal
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from app.core.enums.tool import BuiltinCapability
    from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
    from app.models.agent import AgentConfig
    from app.models.auth import Admin
    from app.models.base import CustomBaseModel
    from app.models.session import AgentSession
    from app.services.runs.lifecycle import claim_run, create_run
    from app.services.tools.registry import ToolContext
    from app.services.tools.sandbox.sessions import SandboxSessionManager

    db_path = tmp_path / "ws_tools.db"
    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    art_dir.mkdir(parents=True, exist_ok=True)
    sbx_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)

    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)

    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
        run=RunRuntimeSettings(secret_key="ws-ergonomics-secret"),
    )
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-ws", owner_id=1, agent_id=1, thread_id="t-ws", title="ws"))
        run = await create_run(
            db,
            1,
            input_text="workspace tools",
            agent_id=1,
            session_id="s-ws",
            thread_id="t-ws",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=1024,
            agent_builtin_capabilities=(BuiltinCapability.CODE_EXECUTION.value,),
        )
        claimed = await claim_run(db, run.id)
    ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=settings)
    backend = LocalBwrapBackend(settings.code_sandbox)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    return engine, sessions, claimed, ctx, settings, manager


def test_read_workspace_file_line_numbers_truncation_empty_and_binary_guard(tmp_path: Path) -> None:
    from langchain_core.tools import ToolException

    from app.services.tools.builtin.workspace import (
        read_workspace_file_tool,
        write_workspace_file_tool,
    )

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx, sandbox_manager=manager)
            reader = read_workspace_file_tool(ctx, sandbox_manager=manager)

            w_res = json.loads(
                await writer.ainvoke(
                    {"path": "/workspace/notes/sample.txt", "content": "alpha\nbeta\ngamma\ndelta\nepsilon\n"}
                )
            )
            assert w_res["path"] == "notes/sample.txt"
            assert w_res["total_lines"] == 5

            page1 = json.loads(await reader.ainvoke({"path": "notes/sample.txt", "start_line": 2, "max_lines": 2}))
            assert page1["total_lines"] == 5
            assert page1["start_line"] == 2
            assert page1["end_line"] == 3
            assert page1["has_more"] is True
            assert page1["next_start_line"] == 4
            assert page1["content"] == "   2\tbeta\n   3\tgamma"

            long_line = "X" * 2500
            await writer.ainvoke({"path": "notes/minified.json", "content": f"{long_line}\nsecond\n"})
            mini = json.loads(await reader.ainvoke({"path": "notes/minified.json"}))
            assert "单行超长已截断，原长 2500 字符" in mini["content"]
            assert "   2\tsecond" in mini["content"]

            big_lines = "\n".join(f"line-{idx:03d}-" + ("A" * 480) for idx in range(1, 201)) + "\n"
            await writer.ainvoke({"path": "notes/budget.txt", "content": big_lines})
            budget_page = json.loads(await reader.ainvoke({"path": "notes/budget.txt", "start_line": 1, "max_lines": 200}))
            assert budget_page["has_more"] is True
            assert budget_page["end_line"] < 200
            assert budget_page["next_start_line"] == budget_page["end_line"] + 1
            assert len(budget_page["content"]) <= 32000

            handle = await manager.acquire_for_run(sessions, claimed, settings)
            await handle.instance.write_file("notes/empty.txt", b"")
            empty_res = json.loads(await reader.ainvoke({"path": "notes/empty.txt"}))
            assert empty_res["total_lines"] == 0
            assert empty_res["end_line"] == 0
            assert empty_res["has_more"] is False
            assert empty_res["next_start_line"] is None
            assert empty_res["content"] == ""

            with pytest.raises(ToolException, match="5"):
                await reader.coroutine(path="notes/sample.txt", start_line=10, max_lines=10)

            await handle.instance.write_file("reports/demo.docx", b"PK\x03\x04binary-docx")
            with pytest.raises(ToolException, match="execute_python"):
                await reader.coroutine(path="reports/demo.docx")
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_edit_workspace_file_crlf_preservation_line_prefix_hint_and_preview(tmp_path: Path) -> None:
    from langchain_core.tools import ToolException

    from app.services.tools.builtin.workspace import edit_workspace_file_tool

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            handle = await manager.acquire_for_run(sessions, claimed, settings)
            raw_crlf = "line1\r\nline2\r\ntarget = 1\r\nline4\r\nline5\r\n".encode("utf-8")
            await handle.instance.write_file("scripts/app.py", raw_crlf)

            editor = edit_workspace_file_tool(ctx, sandbox_manager=manager)

            with pytest.raises(ToolException, match="行号前缀"):
                await editor.coroutine(
                    path="scripts/app.py",
                    old_text="   3\ttarget = 1",
                    new_text="target = 2",
                )
            assert await handle.instance.read_file("scripts/app.py") == raw_crlf

            edited = json.loads(
                await editor.ainvoke(
                    {
                        "path": "/workspace/scripts/app.py",
                        "old_text": "line2\ntarget = 1",
                        "new_text": "line2\ntarget = 42",
                    }
                )
            )
            assert edited["replacements"] == 1
            assert edited["first_edit_line"] == 2
            assert edited["total_lines"] == 5
            assert "   3\ttarget = 42" in edited["preview"]

            saved = await handle.instance.read_file("scripts/app.py")
            assert saved == b"line1\r\nline2\r\ntarget = 42\r\nline4\r\nline5\r\n"
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_glob_and_grep_workspace_files_tools_including_mtime_order_and_skills(tmp_path: Path) -> None:
    from langchain_core.tools import ToolException

    from app.services.tools.builtin.workspace import (
        glob_workspace_files_tool,
        grep_workspace_files_tool,
        write_workspace_file_tool,
    )

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx, sandbox_manager=manager)
            globber = glob_workspace_files_tool(ctx, sandbox_manager=manager)
            grepper = grep_workspace_files_tool(ctx, sandbox_manager=manager)

            await writer.ainvoke({"path": "drafts/older.md", "content": "# 旧稿\n关键字：Alpha\n"})
            await writer.ainvoke({"path": "skills/demo/references/spec.md", "content": "# 规范\n公式：fn(a[0]) = 1\n"})
            await writer.ainvoke({"path": "drafts/newer.py", "content": "VALUE = 'Alpha'\n"})

            handle = await manager.acquire_for_run(sessions, claimed, settings)
            ws_dir = handle.instance.workspace_dir
            os.utime(ws_dir / "drafts/older.md", ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            os.utime(ws_dir / "skills/demo/references/spec.md", ns=(1_750_000_000_000_000_000, 1_750_000_000_000_000_000))
            os.utime(ws_dir / "drafts/newer.py", ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))

            all_listed = json.loads(await globber.ainvoke({}))
            assert all_listed["total_matches"] == 3
            assert all_listed["truncated"] is False
            assert [f["path"] for f in all_listed["files"]] == [
                "drafts/newer.py",
                "skills/demo/references/spec.md",
                "drafts/older.md",
            ]

            md_only = json.loads(await globber.ainvoke({"pattern": "**/*.md", "path": "skills/demo"}))
            assert [f["path"] for f in md_only["files"]] == ["skills/demo/references/spec.md"]

            grep_fixed = json.loads(
                await grepper.ainvoke(
                    {
                        "pattern": "fn(a[0])",
                        "path": "skills/demo",
                        "fixed_strings": True,
                        "context_lines": 1,
                    }
                )
            )
            assert grep_fixed["matched_files"] == 1
            assert grep_fixed["matches"][0]["path"] == "skills/demo/references/spec.md"
            assert grep_fixed["matches"][0]["lines"] == ["1-# 规范", "2:公式：fn(a[0]) = 1"]

            grep_files = json.loads(
                await grepper.ainvoke({"pattern": "alpha", "case_sensitive": False, "output_mode": "files_with_matches"})
            )
            assert [f["path"] for f in grep_files["files"]] == ["drafts/newer.py", "drafts/older.md"]

            with pytest.raises(ToolException):
                await grepper.coroutine(pattern="[invalid")

            with pytest.raises(ToolException):
                await grepper.coroutine(pattern="alpha", path="no/such/path")
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_e2e_harness_run_with_mounted_skill_glob_grep_read_edit_and_publish(tmp_path: Path) -> None:
    from decimal import Decimal
    from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
    from langchain_core.messages import AIMessage, ToolMessage
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.enums.common import Visibility
    from app.core.enums.model import ModelCapability
    from app.core.enums.run import RunState
    from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
    from app.models.agent import AgentConfig
    from app.models.artifact import Artifact
    from app.models.auth import Admin
    from app.models.base import CustomBaseModel
    from app.models.provider import ModelCatalog, ProviderConnection
    from app.models.session import AgentSession
    from app.models.skill import RunSkill, Skill, SkillVersion
    from app.services.harness.engine import execute_text_run
    from app.services.runs.lifecycle import create_run
    from app.services.tools.assembly import make_worker_tool_resolver
    from app.services.tools.sandbox.sessions import SandboxSessionManager

    class MultiStepWorkspaceModel(FakeMessagesListChatModel):
        seen_tool_outputs: list[tuple[str, str]] = []

        def bind_tools(self, tools, *, tool_choice=None, **kwargs):
            return self

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            for msg in messages:
                if isinstance(msg, ToolMessage):
                    entry = (str(msg.name or ""), str(msg.content))
                    if entry not in self.seen_tool_outputs:
                        self.seen_tool_outputs.append(entry)
            return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)

    async def scenario() -> None:
        db_path = tmp_path / "e2e_ws.db"
        ckpt_path = tmp_path / "checkpoints.sqlite"
        art_dir = tmp_path / "artifacts"
        sbx_dir = tmp_path / "sandbox"
        art_dir.mkdir(parents=True, exist_ok=True)
        sbx_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(art_dir, 0o700)

        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)

        settings = AppSettings(
            artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sbx_dir)),
            run=RunRuntimeSettings(checkpoint_sqlite_path=ckpt_path, secret_key="e2e-ws-secret"),
        )
        backend = LocalBwrapBackend(settings.code_sandbox)
        manager = SandboxSessionManager(backend=backend, settings=settings)

        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="local",
                        name_key="local",
                        kind="openai",
                        base_url="http://127.0.0.1:9999/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="test-model",
                        display_name="Test Model",
                        capabilities=[ModelCapability.TEXT.value, ModelCapability.TOOLS.value],
                        verified_capabilities=[ModelCapability.TEXT.value, ModelCapability.TOOLS.value],
                        context_window=65536,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(AgentConfig(id=1, owner_id=1, name="writer", default_model_id=1, enabled=True, status=1, is_deleted=0))
                db.add(AgentSession(id="s-e2e", owner_id=1, agent_id=1, thread_id="t-e2e", title="e2e"))
                db.add(
                    Skill(
                        id=1,
                        owner_id=1,
                        name="policy-pack",
                        description="制度规范包",
                        visibility=Visibility.PRIVATE,
                        enabled=True,
                        current_version=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    SkillVersion(
                        skill_id=1,
                        version=1,
                        content_hash="c" * 64,
                        manifest=[],
                        files={
                            "SKILL.md": "---\nname: policy-pack\ndescription: 制度规范包\n---\n# 指南\n",
                            "references/guide.md": "# 审批规范\n第一条：常规预算\n第二条：关键指标 SLA=99.95%\n第三条：结束\n",
                        },
                        status=1,
                        is_deleted=0,
                    )
                )
                run = await create_run(
                    db,
                    1,
                    input_text="按技能包里的指标整理报告并发布",
                    agent_id=1,
                    session_id="s-e2e",
                    thread_id="t-e2e",
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="输出简洁结论。",
                    agent_temperature=Decimal("0.1"),
                    agent_max_output_tokens=1024,
                )
                db.add(RunSkill(run_id=run.id, skill_id=1, skill_version=1))
                run_id = run.id

            scripted = MultiStepWorkspaceModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "tc-1", "name": "glob_workspace_files", "args": {"pattern": "**/*.md", "path": "skills"}}
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-2",
                                "name": "grep_workspace_files",
                                "args": {"pattern": "SLA=", "path": "skills/policy-pack", "fixed_strings": True, "context_lines": 1},
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-3",
                                "name": "read_workspace_file",
                                "args": {"path": "skills/policy-pack/references/guide.md", "start_line": 2, "max_lines": 3},
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-4",
                                "name": "write_workspace_file",
                                "args": {"path": "reports/summary.md", "content": "# 指标摘要\n目标：TBD\n"},
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-5",
                                "name": "edit_workspace_file",
                                "args": {
                                    "path": "reports/summary.md",
                                    "old_text": "目标：TBD",
                                    "new_text": "目标：SLA=99.95%",
                                },
                            }
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "tc-6",
                                "name": "publish_workspace_file",
                                "args": {"path": "reports/summary.md", "filename": "sla_summary.md"},
                            }
                        ],
                    ),
                    AIMessage(content="已依据 policy-pack 完成 SLA=99.95% 摘要并发布 sla_summary.md。"),
                ]
            )
            scripted.seen_tool_outputs = []

            resolver = make_worker_tool_resolver(sessions, settings=settings, sandbox_manager=manager)
            finished = await execute_text_run(
                sessions,
                run_id,
                scripted,
                ckpt_path,
                resolve_tools=resolver,
                settings=settings,
            )
            assert finished.state == RunState.COMPLETED, finished.failure_code

            by_tool = {
                name: json.loads(body.split("\n\n<system-reminder>", 1)[0])
                for name, body in scripted.seen_tool_outputs
            }
            assert any(item["path"] == "skills/policy-pack/references/guide.md" for item in by_tool["glob_workspace_files"]["files"])
            assert by_tool["grep_workspace_files"]["matches"][0]["lines"] == [
                "2-第一条：常规预算",
                "3:第二条：关键指标 SLA=99.95%",
                "4-第三条：结束",
            ]
            assert "   3\t第二条：关键指标 SLA=99.95%" in by_tool["read_workspace_file"]["content"]
            assert "   2\t目标：SLA=99.95%" in by_tool["edit_workspace_file"]["preview"]

            async with sessions() as db:
                published = (
                    await db.scalars(
                        select(Artifact).where(
                            Artifact.run_id == run_id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                        )
                    )
                ).all()
                assert len(published) == 1
                assert published[0].filename == "sla_summary.md"
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())
