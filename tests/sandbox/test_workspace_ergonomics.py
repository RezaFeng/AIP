# -*- coding: utf-8 -*-
"""验证双模工作区文件读写编辑、只读 /input 与 /skills、Grep 内核与多模态图片自检。"""

import asyncio
import json
import os
import pytest
import subprocess
import sys
from pathlib import Path
from app.core.settings import CodeSandboxSettings
from app.services.sandbox.bwrap import LocalBwrapBackend
from app.services.sandbox.contract import SandboxBackend, SandboxInstance
from app.services.sandbox.grep_kernel import (
    WorkspaceGrepQuery,
    compile_workspace_glob,
    grep_bytes_map,
    grep_directory,
    is_binary_bytes,
    is_noise_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)
from tests.support.models import invoke_tool


def test_normalize_workspace_relpath_handles_prefix_root_and_rejects_escapes() -> None:
    assert normalize_workspace_relpath("drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("/workspace/drafts/a.md") == "drafts/a.md"
    assert normalize_workspace_relpath("", allow_root=True) == ""
    assert normalize_workspace_relpath(".", allow_root=True) == ""
    assert normalize_workspace_relpath("/workspace", allow_root=True) == ""
    assert normalize_workspace_relpath("/workspace/", allow_root=True) == ""

    assert normalize_skill_relpath("/skills/demo/SKILL.md") == "demo/SKILL.md"
    assert normalize_skill_relpath("  /skills/demo/references/a.md  ") == "demo/references/a.md"
    assert normalize_skill_relpath("/skills", allow_root=True) == ""
    assert normalize_skill_relpath("/skills/", allow_root=True) == ""

    for bad in ("", ".", "/workspace", "../escape", "a/../b", "/etc/passwd", "/input/a.txt", "/skills/a.md", ".yp-meta", "sub/.yp-hidden", "a\\b", "a\x00b"):
        with pytest.raises(ValueError):
            normalize_workspace_relpath(bad)
    for bad_skill in ("", ".", "/skills", "../escape", "/skills/../a", "/skills/.hidden"):
        with pytest.raises(ValueError):
            normalize_skill_relpath(bad_skill)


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
    repo_root = Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        [sys.executable, "-B", str(repo_root / "sandbox" / "yp_fs.py"), "grep"],
        capture_output=True,
        text=True,
        check=True,
        env={
            **os.environ,
            "PYTHONPATH": str(repo_root / "app" / "services" / "sandbox"),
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


@pytest.mark.slow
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
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.core.enums.tool import BuiltinCapability
    from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
    from app.models.agent import AgentConfig
    from app.models.auth import Admin
    from app.models.session import AgentSession
    from app.services.runs.lifecycle import claim_run, create_run
    from app.services.tools.registry import ToolContext
    from app.services.sandbox.sessions import SandboxSessionManager
    from tests.support.v2 import create_test_sqlite_engine

    db_path = tmp_path / "ws_tools.db"
    art_dir = tmp_path / "artifacts"
    sbx_dir = tmp_path / "sandbox"
    art_dir.mkdir(parents=True, exist_ok=True)
    sbx_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(art_dir, 0o700)

    engine = create_test_sqlite_engine(db_path)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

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
    backend = LocalBwrapBackend(settings.code_sandbox)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    ctx = ToolContext(sessions, claimed.id, 1, claimed.lease_token, settings=settings, sandbox_manager=manager)
    return engine, sessions, claimed, ctx, settings, manager


@pytest.mark.slow
def test_read_workspace_file_line_numbers_truncation_empty_and_binary_guard(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import (
        read_workspace_file_tool,
        write_workspace_file_tool,
    )
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx)
            reader = read_workspace_file_tool(ctx)

            w_res = json.loads(
                await invoke_tool(writer, 
                    ctx,
                    {"path": "/workspace/notes/sample.txt", "content": "alpha\nbeta\ngamma\ndelta\nepsilon\n"},
                )
            )
            assert w_res["path"] == "notes/sample.txt"
            assert w_res["total_lines"] == 5

            page1 = json.loads(await invoke_tool(reader, ctx, {"path": "notes/sample.txt", "start_line": 2, "max_lines": 2}))
            assert page1["total_lines"] == 5
            assert page1["start_line"] == 2
            assert page1["end_line"] == 3
            assert page1["has_more"] is True
            assert page1["next_start_line"] == 4
            assert page1["content"] == "   2\tbeta\n   3\tgamma"

            long_line = "X" * 2500
            await invoke_tool(writer, ctx, {"path": "notes/minified.json", "content": f"{long_line}\nsecond\n"})
            mini = json.loads(await invoke_tool(reader, ctx, {"path": "notes/minified.json"}))
            assert "单行超长已截断，原长 2500 字符" in mini["content"]
            assert "   2\tsecond" in mini["content"]

            big_lines = "\n".join(f"line-{idx:03d}-" + ("A" * 480) for idx in range(1, 201)) + "\n"
            await invoke_tool(writer, ctx, {"path": "notes/budget.txt", "content": big_lines})
            budget_page = json.loads(await invoke_tool(reader, ctx, {"path": "notes/budget.txt", "start_line": 1, "max_lines": 200}))
            assert budget_page["has_more"] is True
            assert budget_page["end_line"] < 200
            assert budget_page["next_start_line"] == budget_page["end_line"] + 1
            assert len(budget_page["content"]) <= 32000

            handle = await manager.acquire_for_run(sessions, claimed, settings)
            await handle.instance.write_file("notes/empty.txt", b"")
            empty_res = json.loads(await invoke_tool(reader, ctx, {"path": "notes/empty.txt"}))
            assert empty_res["total_lines"] == 0
            assert empty_res["end_line"] == 0
            assert empty_res["has_more"] is False
            assert empty_res["next_start_line"] is None
            assert empty_res["content"] == ""

            with pytest.raises(ModelRetry, match="5"):
                await invoke_tool(reader, ctx, {"path": "notes/sample.txt", "start_line": 10, "max_lines": 10})

            await handle.instance.write_file("reports/demo.docx", b"PK\x03\x04binary-docx")
            with pytest.raises(ModelRetry, match="execute_python"):
                await invoke_tool(reader, ctx, {"path": "reports/demo.docx"})
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_edit_workspace_file_crlf_preservation_line_prefix_hint_and_preview(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import edit_workspace_file_tool
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            handle = await manager.acquire_for_run(sessions, claimed, settings)
            raw_crlf = "line1\r\nline2\r\ntarget = 1\r\nline4\r\nline5\r\n".encode("utf-8")
            await handle.instance.write_file("scripts/app.py", raw_crlf)

            editor = edit_workspace_file_tool(ctx)

            with pytest.raises(ModelRetry, match="行号前缀"):
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "scripts/app.py",
                        "old_text": "   3\ttarget = 1",
                        "new_text": "target = 2",
                    },
                )
            assert await handle.instance.read_file("scripts/app.py") == raw_crlf

            edited = json.loads(
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "/workspace/scripts/app.py",
                        "old_text": "line2\ntarget = 1",
                        "new_text": "line2\ntarget = 42",
                    },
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


@pytest.mark.slow
def test_glob_and_grep_workspace_files_tools_including_mtime_order_and_skills(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import (
        glob_workspace_files_tool,
        grep_workspace_files_tool,
        read_workspace_file_tool,
        write_workspace_file_tool,
    )
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx)
            reader = read_workspace_file_tool(ctx)
            globber = glob_workspace_files_tool(ctx)
            grepper = grep_workspace_files_tool(ctx)

            await invoke_tool(writer, ctx, {"path": "drafts/older.md", "content": "# 旧稿\n关键字：Alpha\n"})
            with pytest.raises(ModelRetry, match="只读"):
                await invoke_tool(writer, ctx, {"path": "/skills/demo/references/spec.md", "content": "# 禁止改写\n"})
            await invoke_tool(writer, ctx, {"path": "drafts/newer.py", "content": "VALUE = 'Alpha'\n"})

            handle = await manager.acquire_for_run(sessions, claimed, settings)
            await handle.instance.write_skill_file("demo/references/spec.md", "# 规范\n公式：fn(a[0]) = 1\n".encode("utf-8"))
            ws_dir = handle.instance.workspace_dir
            os.utime(ws_dir / "drafts/older.md", ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            os.utime(ws_dir / "drafts/newer.py", ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))

            # /workspace 列表与独立只读 /skills 彻底隔离
            all_listed = json.loads(await invoke_tool(globber, ctx, {}))
            assert all_listed["total_matches"] == 2
            assert all_listed["truncated"] is False
            assert [f["path"] for f in all_listed["files"]] == [
                "drafts/newer.py",
                "drafts/older.md",
            ]

            md_only = json.loads(await invoke_tool(globber, ctx, {"pattern": "**/*.md", "path": "/skills/demo"}))
            assert [f["path"] for f in md_only["files"]] == ["/skills/demo/references/spec.md"]
            assert md_only["files"][0]["workspace_path"] == "/skills/demo/references/spec.md"

            read_skill = json.loads(await invoke_tool(reader, ctx, {"path": "/skills/demo/references/spec.md"}))
            assert read_skill["path"] == "/skills/demo/references/spec.md"
            assert "公式：fn(a[0]) = 1" in read_skill["content"]

            grep_fixed = json.loads(
                await invoke_tool(grepper, 
                    ctx,
                    {
                        "pattern": "fn(a[0])",
                        "path": "/skills/demo",
                        "fixed_strings": True,
                        "context_lines": 1,
                    },
                )
            )
            assert grep_fixed["matched_files"] == 1
            assert grep_fixed["matches"][0]["path"] == "/skills/demo/references/spec.md"
            assert grep_fixed["matches"][0]["lines"] == ["1-# 规范", "2:公式：fn(a[0]) = 1"]

            grep_files = json.loads(
                await invoke_tool(grepper, ctx, {"pattern": "alpha", "case_sensitive": False, "output_mode": "files_with_matches"})
            )
            assert [f["path"] for f in grep_files["files"]] == ["drafts/newer.py", "drafts/older.md"]

            with pytest.raises(ModelRetry):
                await invoke_tool(grepper, ctx, {"pattern": "[invalid"})

            with pytest.raises(ModelRetry):
                await invoke_tool(grepper, ctx, {"pattern": "alpha", "path": "no/such/path"})
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.e2e
def test_e2e_harness_run_with_mounted_skill_glob_grep_read_edit_and_publish(tmp_path: Path) -> None:
    from decimal import Decimal
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.enums.model import ModelCapability
    from app.core.enums.run import RunState
    from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
    from app.models.agent import AgentConfig
    from app.models.artifact import Artifact
    from app.models.auth import Admin
    from app.models.base import CustomBaseModel
    from app.models.provider import ModelCatalog, ProviderConnection
    from app.models.session import AgentSession
    from app.models.skill import RunSkill
    from app.services.skills.package import pack_package_zip
    from app.services.skills.registry import import_skill_zip
    from app.services.harness.engine import execute_text_run
    from app.services.runs.lifecycle import create_run
    from app.services.tools.assembly import make_worker_tool_resolver
    from app.services.sandbox.sessions import SandboxSessionManager
    from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns

    class MultiStepWorkspaceModel(ScriptedChatModel):
        def __init__(self, responses) -> None:
            super().__init__(responses=responses)
            self.seen_tool_outputs: list[tuple[str, str]] = []

        async def _next_response(self, messages, model_settings, model_request_parameters):
            for part in extract_tool_returns(messages):
                entry = (str(part.tool_name or ""), str(part.content))
                if entry not in self.seen_tool_outputs:
                    self.seen_tool_outputs.append(entry)
            return await super()._next_response(messages, model_settings, model_request_parameters)

    async def scenario() -> None:
        db_path = tmp_path / "e2e_ws.db"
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
            run=RunRuntimeSettings(secret_key="e2e-ws-secret"),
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
                        kind="openai_chat",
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
                        verified_capabilities=[ModelCapability.TEXT.value, ModelCapability.TOOLS.value],
                        context_window=65536,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(AgentConfig(id=1, owner_id=1, name="writer", default_model_id=1, enabled=True, status=1, is_deleted=0))
                db.add(AgentSession(id="s-e2e", owner_id=1, agent_id=1, thread_id="t-e2e", title="e2e"))
            async with sessions() as skill_db:
                policy_zip = pack_package_zip(
                    {
                        "SKILL.md": "---\nname: policy-pack\ndescription: 制度规范包\n---\n# 指南\n".encode("utf-8"),
                        "references/guide.md": "# 审批规范\n第一条：常规预算\n第二条：关键指标 SLA=99.95%\n第三条：结束\n".encode("utf-8"),
                    }
                )
                policy_skill, _, _ = await import_skill_zip(
                    skill_db,
                    1,
                    policy_zip,
                    artifact_settings=settings.artifact,
                )
            async with sessions.begin() as db:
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
                db.add(RunSkill(run_id=run.id, skill_id=policy_skill.id, skill_version=1))
                run_id = run.id

            scripted = MultiStepWorkspaceModel(
                responses=[
                    ai_tool_calls([{"id": "tc-0", "name": "load_skill", "args": {"skill": "policy-pack"}}]),
                    ai_tool_calls([{"id": "tc-1", "name": "glob_workspace_files", "args": {"pattern": "**/*.md", "path": "/skills"}}]),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-2",
                                "name": "grep_workspace_files",
                                "args": {"pattern": "SLA=", "path": "/skills/policy-pack", "fixed_strings": True, "context_lines": 1},
                            }
                        ]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-3",
                                "name": "read_workspace_file",
                                "args": {"path": "/skills/policy-pack/references/guide.md", "start_line": 2, "max_lines": 3},
                            }
                        ]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-4",
                                "name": "write_workspace_file",
                                "args": {"path": "reports/summary.md", "content": "# 指标摘要\n目标：TBD\n"},
                            }
                        ]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-5",
                                "name": "edit_workspace_file",
                                "args": {
                                    "path": "reports/summary.md",
                                    "old_text": "目标：TBD",
                                    "new_text": "目标：SLA=99.95%",
                                },
                            }
                        ]
                    ),
                    ai_tool_calls(
                        [
                            {
                                "id": "tc-6",
                                "name": "publish_workspace_file",
                                "args": {"path": "reports/summary.md", "filename": "sla_summary.md"},
                            }
                        ]
                    ),
                    ai_text("已依据 policy-pack 完成 SLA=99.95% 摘要并发布 sla_summary.md。"),
                ]
            )

            resolver = make_worker_tool_resolver(sessions, settings=settings, sandbox_manager=manager)
            finished = await execute_text_run(
                sessions,
                run_id,
                scripted,
                resolve_tools=resolver,
                settings=settings,
            )
            assert finished.state == RunState.COMPLETED, finished.failure_code

            by_tool = {
                name: json.loads(body.split("\n\n<system-reminder>", 1)[0])
                for name, body in scripted.seen_tool_outputs
            }
            assert by_tool["load_skill"]["sandbox_root"] == "/skills/policy-pack/"
            assert any(item["path"] == "/skills/policy-pack/references/guide.md" for item in by_tool["glob_workspace_files"]["files"])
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


@pytest.mark.slow
def test_bwrap_sandbox_primitives_input_read_delete_move_and_input_grep(tmp_path: Path) -> None:
    async def scenario() -> None:
        backend = LocalBwrapBackend(CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "bwrap-prim")))
        inst = await backend.create_session_sandbox(scope_key="u1:session:prim", ttl_seconds=120)
        assert isinstance(inst, SandboxInstance)
        try:
            await inst.write_input_file("brief.txt", "第一行\n关键指标: 42\n第三行\n".encode("utf-8"))
            assert await inst.read_input_file("brief.txt") == "第一行\n关键指标: 42\n第三行\n".encode("utf-8")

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
            with pytest.raises(FileNotFoundError):
                await inst.read_file("src/report.md")

            await inst.write_file("src/v2.md", b"new-version-body")
            with pytest.raises(ValueError):
                await inst.move_file("src/v2.md", "archive/2026/final.md", overwrite=False)
            assert await inst.read_file("src/v2.md") == b"new-version-body"
            assert await inst.read_file("archive/2026/final.md") == b"report-body"

            overwritten_size = await inst.move_file("src/v2.md", "archive/2026/final.md", overwrite=True)
            assert overwritten_size == len(b"new-version-body")
            assert await inst.read_file("archive/2026/final.md") == b"new-version-body"
            with pytest.raises(FileNotFoundError):
                await inst.read_file("src/v2.md")
            with pytest.raises(FileNotFoundError):
                await inst.move_file("src/nope.md", "archive/other.md")

            in_grep = await inst.grep_files(WorkspaceGrepQuery(pattern="关键指标", root="input"))
            assert in_grep["path"] == "/input"
            assert in_grep["matched_files"] == 1
            assert in_grep["matches"][0]["path"] == "/input/brief.txt"
            assert in_grep["matches"][0]["workspace_path"] == "/input/brief.txt"
            assert in_grep["matches"][0]["lines"] == ["2:关键指标: 42"]

            in_files = await inst.grep_files(
                WorkspaceGrepQuery(pattern="42", path="/input/brief.txt", output_mode="files_with_matches", root="input")
            )
            assert in_files["path"] == "/input/brief.txt"
            assert in_files["files"] == [{"path": "/input/brief.txt", "workspace_path": "/input/brief.txt"}]
        finally:
            await inst.destroy()
            await backend.aclose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_opensandbox_instance_primitives_and_input_grep(tmp_path: Path) -> None:
    import shlex
    from types import SimpleNamespace

    from app.services.sandbox.opensandbox import OpenSandboxInstance

    ws_root = tmp_path / "workspace"
    in_root = tmp_path / "input"
    ws_root.mkdir(parents=True)
    in_root.mkdir(parents=True)

    def _map_path(remote_path: str) -> Path:
        if remote_path.startswith("/workspace/"):
            return ws_root / remote_path[len("/workspace/") :]
        if remote_path == "/workspace":
            return ws_root
        if remote_path.startswith("/input/"):
            return in_root / remote_path[len("/input/") :]
        if remote_path == "/input":
            return in_root
        raise ValueError(remote_path)

    class _FakeFiles:
        async def read_bytes(self, path: str) -> bytes:
            target = _map_path(path)
            if not target.is_file():
                raise FileNotFoundError(path)
            return target.read_bytes()

        async def write_file(self, path: str, data: bytes, mode: int = 644) -> None:
            target = _map_path(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)

        async def delete_files(self, paths: list[str]) -> None:
            for p in paths:
                target = _map_path(p)
                if target.exists():
                    target.unlink()

        async def create_directories(self, entries) -> None:
            for entry in entries:
                _map_path(entry.path).mkdir(parents=True, exist_ok=True)

    class _FakeCommands:
        def __init__(self) -> None:
            self.seen_envs: list[dict[str, str]] = []

        async def run(self, command: str, opts=None):
            envs = dict(getattr(opts, "envs", None) or {})
            self.seen_envs.append(envs)
            run_env = {**os.environ, **envs}
            parts = shlex.split(command)
            assert parts[:2] == ["python", "-c"]
            py_src = parts[2]
            if run_env.get("YP_GREP_ROOT") == "/input":
                run_env["YP_GREP_ROOT"] = str(in_root)
            elif run_env.get("YP_GREP_ROOT") == "/workspace":
                run_env["YP_GREP_ROOT"] = str(ws_root)
            else:
                py_src = py_src.replace("base = '/workspace'", f"base = {repr(str(ws_root))}")
            proc = subprocess.run(
                [sys.executable, "-c", py_src],
                capture_output=True,
                text=True,
                env=run_env,
            )
            return SimpleNamespace(
                exit_code=proc.returncode,
                error=None,
                result=[],
                logs=SimpleNamespace(
                    stdout=[SimpleNamespace(text=proc.stdout)] if proc.stdout else [],
                    stderr=[SimpleNamespace(text=proc.stderr)] if proc.stderr else [],
                ),
            )

    async def scenario() -> None:
        fake_cmds = _FakeCommands()
        fake_sandbox = SimpleNamespace(id="osbx-1", files=_FakeFiles(), commands=fake_cmds)
        fake_interp = SimpleNamespace()
        fake_ctx = SimpleNamespace(id="ctx-1")
        inst = OpenSandboxInstance(fake_sandbox, fake_interp, fake_ctx)
        assert isinstance(inst, SandboxInstance)

        await inst.write_input_file("doc.txt", "alpha\ntarget-line\n".encode("utf-8"))
        assert await inst.read_input_file("doc.txt") == b"alpha\ntarget-line\n"
        with pytest.raises(FileNotFoundError):
            await inst.read_input_file("nope.txt")
        with pytest.raises(ValueError):
            await inst.read_input_file("../bad.txt")

        await inst.write_file("a/b.txt", b"payload-1")
        (ws_root / "a" / "dir_only").mkdir(parents=True)
        with pytest.raises(ValueError):
            await inst.delete_file("a/dir_only")
        with pytest.raises(FileNotFoundError):
            await inst.delete_file("a/missing.txt")

        moved = await inst.move_file("a/b.txt", "dest/nested/c.txt")
        assert moved == len(b"payload-1")
        assert await inst.read_file("dest/nested/c.txt") == b"payload-1"
        with pytest.raises(FileNotFoundError):
            await inst.read_file("a/b.txt")

        await inst.write_file("a/second.txt", b"payload-22")
        with pytest.raises(ValueError):
            await inst.move_file("a/second.txt", "dest/nested/c.txt", overwrite=False)
        overwritten = await inst.move_file("a/second.txt", "dest/nested/c.txt", overwrite=True)
        assert overwritten == len(b"payload-22")
        assert await inst.read_file("dest/nested/c.txt") == b"payload-22"

        await inst.delete_file("dest/nested/c.txt")
        with pytest.raises(FileNotFoundError):
            await inst.read_file("dest/nested/c.txt")

        grep_res = await inst.grep_files(WorkspaceGrepQuery(pattern="target-line", root="input"))
        assert fake_cmds.seen_envs[-1]["YP_GREP_ROOT"] == "/input"
        assert grep_res["path"] == "/input"
        assert grep_res["matches"][0]["path"] == "/input/doc.txt"
        assert grep_res["matches"][0]["workspace_path"] == "/input/doc.txt"
        assert grep_res["matches"][0]["lines"] == ["2:target-line"]

    asyncio.run(scenario())


@pytest.mark.slow
def test_workspace_tools_unified_readonly_input_access_and_write_rejection(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import (
        edit_workspace_file_tool,
        glob_workspace_files_tool,
        grep_workspace_files_tool,
        read_workspace_file_tool,
        write_workspace_file_tool,
    )
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            handle = await manager.acquire_for_run(sessions, claimed, settings)
            await handle.instance.write_input_file("spec.md", "# 规范\nSLA=99.9%\n第三行\n".encode("utf-8"))
            await handle.instance.write_input_file("data.csv", "col1,col2\n1,2\n".encode("utf-8"))

            reader = read_workspace_file_tool(ctx)
            globber = glob_workspace_files_tool(ctx)
            grepper = grep_workspace_files_tool(ctx)
            writer = write_workspace_file_tool(ctx)
            editor = edit_workspace_file_tool(ctx)

            read_res = json.loads(await invoke_tool(reader, ctx, {"path": "/input/spec.md", "start_line": 1, "max_lines": 10}))
            assert read_res["path"] == "/input/spec.md"
            assert read_res["workspace_path"] == "/input/spec.md"
            assert "   2\tSLA=99.9%" in read_res["content"]

            glob_all = json.loads(await invoke_tool(globber, ctx, {"path": "/input"}))
            assert glob_all["path"] == "/input"
            assert {item["path"] for item in glob_all["files"]} == {"/input/spec.md", "/input/data.csv"}
            assert all(item["workspace_path"] == item["path"] for item in glob_all["files"])

            glob_md = json.loads(await invoke_tool(globber, ctx, {"pattern": "*.md", "path": "/input"}))
            assert [item["path"] for item in glob_md["files"]] == ["/input/spec.md"]

            grep_in = json.loads(await invoke_tool(grepper, ctx, {"pattern": "SLA=", "path": "/input", "fixed_strings": True}))
            assert grep_in["path"] == "/input"
            assert grep_in["matched_files"] == 1
            assert grep_in["matches"][0]["path"] == "/input/spec.md"
            assert grep_in["matches"][0]["workspace_path"] == "/input/spec.md"
            assert grep_in["matches"][0]["lines"] == ["2:SLA=99.9%"]

            grep_single = json.loads(await invoke_tool(grepper, ctx, {"pattern": "col1", "path": "/input/data.csv"}))
            assert grep_single["path"] == "/input/data.csv"
            assert grep_single["matches"][0]["path"] == "/input/data.csv"

            expected_ro = "/input 为只读外部输入目录，请将生成或修改后的文件写入 /workspace"
            for bad_target in ("/input", "/input/spec.md"):
                with pytest.raises(ModelRetry) as w_exc:
                    await invoke_tool(writer, ctx, {"path": bad_target, "content": "overwrite"})
                assert str(w_exc.value) == expected_ro
                with pytest.raises(ModelRetry) as e_exc:
                    await invoke_tool(editor, ctx, {"path": bad_target, "old_text": "a", "new_text": "b"})
                assert str(e_exc.value) == expected_ro
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_read_workspace_file_multimodal_vision_and_non_vision_rejection(tmp_path: Path) -> None:
    from dataclasses import dataclass
    from decimal import Decimal
    from pydantic_ai.messages import BinaryContent

    from app.core.enums.model import ModelCapability
    from app.models.provider import ModelCatalog, ProviderConnection
    from app.models.session import AgentSession
    from app.services.runs.lifecycle import claim_run, create_run
    from app.services.tools.builtin.workspace import read_workspace_file_tool
    from pydantic_ai import ModelRetry
    from app.services.tools.registry import ToolContext

    png_bytes = (
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
        b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0\x00\x00\x03\x01\x01\x00"
        b"\x18\xdd\x8d\xb0\x00\x00\x00\x00IEND\xaeB`\x82"
    )
    jpg_bytes = b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00\xff\xd9"

    async def scenario() -> None:
        engine, sessions, _, _, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            async with sessions.begin() as db:
                db.add(
                    ProviderConnection(
                        id=1,
                        name="p1",
                        name_key="p1",
                        kind="openai_chat",
                        base_url="http://127.0.0.1:9999/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=10,
                        provider_id=1,
                        external_id="vision-model",
                        display_name="Vision Model",
                        verified_capabilities=[ModelCapability.TEXT.value, ModelCapability.TOOLS.value, ModelCapability.VISION.value],
                        context_window=65536,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=11,
                        provider_id=1,
                        external_id="text-model",
                        display_name="Text Model",
                        verified_capabilities=[ModelCapability.TEXT.value, ModelCapability.TOOLS.value],
                        context_window=65536,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(AgentSession(id="s-vis", owner_id=1, agent_id=1, thread_id="t-vis", title="vis"))
                db.add(AgentSession(id="s-txt", owner_id=1, agent_id=1, thread_id="t-txt", title="txt"))
                run_vis = await create_run(
                    db,
                    1,
                    input_text="vision",
                    agent_id=1,
                    session_id="s-vis",
                    thread_id="t-vis",
                    model_id=10,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed_vis = await claim_run(db, run_vis.id)
                run_txt = await create_run(
                    db,
                    1,
                    input_text="text only",
                    agent_id=1,
                    session_id="s-txt",
                    thread_id="t-txt",
                    model_id=11,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed_txt = await claim_run(db, run_txt.id)

            handle_vis = await manager.acquire_for_run(sessions, claimed_vis, settings)
            await handle_vis.instance.write_file("charts/plot.png", png_bytes)
            await handle_vis.instance.write_input_file("photo.jpg", jpg_bytes)
            await handle_vis.instance.write_file("charts/huge.png", b"\x89PNG\r\n\x1a\n" + b"0" * (5 * 1024 * 1024))

            handle_txt = await manager.acquire_for_run(sessions, claimed_txt, settings)
            await handle_txt.instance.write_file("charts/plot.png", png_bytes)

            ctx_vis = ToolContext(sessions, claimed_vis.id, 1, claimed_vis.lease_token, settings=settings, sandbox_manager=manager)
            reader_vis = read_workspace_file_tool(ctx_vis)

            ws_blocks = await invoke_tool(reader_vis, ctx_vis, {"path": "charts/plot.png"})
            assert isinstance(ws_blocks, list)
            assert len(ws_blocks) == 2
            assert isinstance(ws_blocks[0], str)
            meta = json.loads(ws_blocks[0])
            assert meta == {
                "path": "charts/plot.png",
                "workspace_path": "/workspace/charts/plot.png",
                "media_type": "image/png",
                "byte_size": len(png_bytes),
                "vision": True,
            }
            assert isinstance(ws_blocks[1], BinaryContent)
            assert ws_blocks[1].media_type == "image/png"
            assert ws_blocks[1].data == png_bytes

            in_blocks = await invoke_tool(reader_vis, ctx_vis, {"path": "/input/photo.jpg"})
            assert isinstance(in_blocks, list)
            in_meta = json.loads(in_blocks[0])
            assert in_meta == {
                "path": "/input/photo.jpg",
                "workspace_path": "/input/photo.jpg",
                "media_type": "image/jpeg",
                "byte_size": len(jpg_bytes),
                "vision": True,
            }
            assert isinstance(in_blocks[1], BinaryContent)
            assert in_blocks[1].media_type == "image/jpeg"
            assert in_blocks[1].data == jpg_bytes

            with pytest.raises(ModelRetry, match="execute_python"):
                await invoke_tool(reader_vis, ctx_vis, {"path": "charts/huge.png"})

            ctx_txt = ToolContext(sessions, claimed_txt.id, 1, claimed_txt.lease_token, settings=settings, sandbox_manager=manager)
            reader_txt = read_workspace_file_tool(ctx_txt)
            with pytest.raises(ModelRetry) as no_vis_exc:
                await invoke_tool(reader_txt, ctx_txt, {"path": "charts/plot.png"})
            assert str(no_vis_exc.value) == "当前模型不支持视觉图片直接查看，请改用 execute_python（如 Pillow）检查图片尺寸或像素属性"

            @dataclass(frozen=True)
            class _VisionOverrideContext(ToolContext):
                supports_vision: bool = False

            ctx_override_true = _VisionOverrideContext(
                sessions, claimed_txt.id, 1, claimed_txt.lease_token, settings=settings, sandbox_manager=manager, supports_vision=True
            )
            reader_override = read_workspace_file_tool(ctx_override_true)
            override_blocks = await invoke_tool(reader_override, ctx_override_true, {"path": "charts/plot.png"})
            assert isinstance(override_blocks, list) and isinstance(override_blocks[1], BinaryContent)

            ctx_override_false = _VisionOverrideContext(
                sessions, claimed_vis.id, 1, claimed_vis.lease_token, settings=settings, sandbox_manager=manager, supports_vision=False
            )
            reader_override_false = read_workspace_file_tool(ctx_override_false)
            with pytest.raises(ModelRetry, match="不支持视觉图片直接查看"):
                await invoke_tool(reader_override_false, ctx_override_false, {"path": "charts/plot.png"})
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_edit_workspace_file_atomic_multi_edit_and_rollback_on_failure(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import edit_workspace_file_tool
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            handle = await manager.acquire_for_run(sessions, claimed, settings)
            original = (
                "title = 'v1'\r\n"
                + "\r\n".join(f"pad_{i} = {i}" for i in range(1, 14))
                + "\r\ntag = 'OLD'\r\ntag = 'OLD'\r\nfooter = 'draft'\r\n"
            ).encode("utf-8")
            await handle.instance.write_file("src/multi.py", original)
            editor = edit_workspace_file_tool(ctx)

            with pytest.raises(ModelRetry, match="2"):
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "src/multi.py",
                        "edits": [
                            {"old_text": "title = 'v1'", "new_text": "title = 'v2'"},
                            {"old_text": "missing_needle", "new_text": "x"},
                        ],
                    },
                )
            assert await handle.instance.read_file("src/multi.py") == original

            with pytest.raises(ModelRetry, match="2"):
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "src/multi.py",
                        "edits": [
                            {"old_text": "title = 'v1'", "new_text": "title = 'v2'"},
                            {"old_text": "tag = 'OLD'", "new_text": "tag = 'NEW'"},
                        ],
                    },
                )
            assert await handle.instance.read_file("src/multi.py") == original

            with pytest.raises(ModelRetry, match="2"):
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "src/multi.py",
                        "edits": [
                            {"old_text": "title = 'v1'", "new_text": "title = 'v2'"},
                            {"old_text": "  17\tfooter = 'draft'", "new_text": "footer = 'final'"},
                        ],
                    },
                )
            assert await handle.instance.read_file("src/multi.py") == original

            with pytest.raises(ModelRetry):
                await invoke_tool(editor, ctx, {"path": "src/multi.py", "edits": []})
            with pytest.raises(ModelRetry):
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "src/multi.py",
                        "edits": [{"old_text": f"a{i}", "new_text": f"b{i}"} for i in range(51)],
                    },
                )

            res = json.loads(
                await invoke_tool(editor, 
                    ctx,
                    {
                        "path": "src/multi.py",
                        "edits": [
                            {"old_text": "title = 'v1'", "new_text": "title = 'v2'\nsubtitle = 'ready'"},
                            {"old_text": "tag = 'OLD'", "new_text": "tag = 'NEW'", "replace_all": True},
                            {"old_text": "footer = 'draft'", "new_text": "footer = 'final'"},
                        ],
                    },
                )
            )
            assert res["replacements"] == 4
            assert res["first_edit_line"] == 1
            assert res["edits_applied"] == 3
            assert "   1\ttitle = 'v2'" in res["preview"]
            assert "   2\tsubtitle = 'ready'" in res["preview"]
            assert "footer = 'final'" in res["preview"]
            assert "..." in res["preview"]

            updated = await handle.instance.read_file("src/multi.py")
            assert b"\r\n" in updated
            decoded = updated.decode("utf-8")
            assert "title = 'v2'\r\nsubtitle = 'ready'\r\n" in decoded
            assert decoded.count("tag = 'NEW'") == 2
            assert "footer = 'final'\r\n" in decoded
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_delete_and_move_workspace_file_tools(tmp_path: Path) -> None:
    from app.services.tools.builtin.workspace import (
        delete_workspace_file_tool,
        move_workspace_file_tool,
        write_workspace_file_tool,
    )
    from pydantic_ai import ModelRetry

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings, manager = await _create_workspace_run_env(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx)
            deleter = delete_workspace_file_tool(ctx)
            mover = move_workspace_file_tool(ctx)

            assert deleter.name == "delete_workspace_file"
            assert mover.name == "move_workspace_file"
            assert "delete_session_file" in deleter.description
            assert "delete_session_file" in mover.description

            await invoke_tool(writer, ctx, {"path": "drafts/temp.md", "content": "temp content\n"})
            await invoke_tool(writer, ctx, {"path": "drafts/keep.md", "content": "keep content\n"})

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(deleter, ctx, {"path": "/input/a.txt"})
            with pytest.raises(ModelRetry):
                await invoke_tool(deleter, ctx, {"path": "drafts"})

            del_res = json.loads(await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"}))
            assert del_res == {
                "deleted": True,
                "path": "drafts/temp.md",
                "workspace_path": "/workspace/drafts/temp.md",
            }
            with pytest.raises(ModelRetry):
                await invoke_tool(deleter, ctx, {"path": "drafts/temp.md"})

            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(mover, ctx, {"source_path": "/input/a.txt", "destination_path": "out/a.txt"})
            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(mover, ctx, {"source_path": "drafts/keep.md", "destination_path": "/input/keep.md"})

            move_res = json.loads(
                await invoke_tool(mover, ctx, {"source_path": "drafts/keep.md", "destination_path": "final/nested/doc.md"})
            )
            assert move_res["moved"] is True
            assert move_res["source_path"] == "drafts/keep.md"
            assert move_res["destination_path"] == "final/nested/doc.md"
            assert move_res["destination_workspace_path"] == "/workspace/final/nested/doc.md"
            assert move_res["byte_size"] == len(b"keep content\n")

            await invoke_tool(writer, ctx, {"path": "drafts/v2.md", "content": "v2 content\n"})
            with pytest.raises(ModelRetry):
                await invoke_tool(mover, 
                    ctx,
                    {
                        "source_path": "drafts/v2.md",
                        "destination_path": "final/nested/doc.md",
                        "overwrite": False,
                    },
                )
            overwrite_res = json.loads(
                await invoke_tool(mover, 
                    ctx,
                    {
                        "source_path": "drafts/v2.md",
                        "destination_path": "final/nested/doc.md",
                        "overwrite": True,
                    },
                )
            )
            assert overwrite_res["moved"] is True
            assert overwrite_res["byte_size"] == len(b"v2 content\n")
        finally:
            await manager.aclose()
            await engine.dispose()

    asyncio.run(scenario())


def test_context_multimodal_tool_message_token_counting_and_old_image_folding() -> None:
    from pydantic_ai.messages import BinaryContent, ImageUrl, ModelRequest, ToolReturnPart, UserPromptPart

    from app.services.harness.context import (
        count_context_tokens,
        estimate_context_budget,
        mask_old_tool_observations,
    )

    text_only_msg = ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name="read_workspace_file",
                content=json.dumps({"path": "charts/a.png", "workspace_path": "/workspace/charts/a.png"}, ensure_ascii=False),
                tool_call_id="tc-text",
            )
        ]
    )
    img_url_msg = ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name="read_workspace_file",
                content=[
                    json.dumps(
                        {
                            "path": "charts/a.png",
                            "workspace_path": "/workspace/charts/a.png",
                            "media_type": "image/png",
                            "byte_size": 128,
                            "vision": True,
                        },
                        ensure_ascii=False,
                    ),
                    BinaryContent(data=b"AAA", media_type="image/png"),
                ],
                tool_call_id="tc-img-1",
            )
        ]
    )
    two_img_msg = ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name="read_workspace_file",
                content=[
                    "two images",
                    BinaryContent(data=b"AAA", media_type="image/png"),
                    ImageUrl(url="data:image/png;base64,BBBB"),
                ],
                tool_call_id="tc-img-2",
            )
        ]
    )

    tokens_one = count_context_tokens([img_url_msg])
    tokens_two = count_context_tokens([two_img_msg])
    assert tokens_one >= 2048
    assert tokens_two >= 4096
    assert tokens_one - count_context_tokens([text_only_msg]) >= 2000

    budget = estimate_context_budget(
        [ModelRequest(parts=[UserPromptPart(content="inspect")]), img_url_msg],
        None,
        [],
        context_window=32000,
        output_reserve=4000,
        input_limit=28000,
    )
    assert budget["components"]["images"]["tokens"] == 2048

    recent_img = ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name="read_workspace_file",
                content=[
                    json.dumps({"workspace_path": "/workspace/charts/recent.png"}, ensure_ascii=False),
                    BinaryContent(data=b"CCC", media_type="image/png"),
                ],
                tool_call_id="tc-img-recent",
            )
        ]
    )
    msgs = [
        ModelRequest(parts=[UserPromptPart(content="check images")]),
        img_url_msg,
        *[
            ModelRequest(
                parts=[ToolReturnPart(tool_name="glob_workspace_files", content=f"ok-{i}", tool_call_id=f"tc-ok-{i}")]
            )
            for i in range(5)
        ],
        recent_img,
    ]

    not_folded = mask_old_tool_observations(msgs, input_budget=20000, keep_recent_tools=6)
    assert isinstance(not_folded[1].parts[0].content, list)

    folded = mask_old_tool_observations(msgs, input_budget=6000, keep_recent_tools=6)
    assert isinstance(folded[1].parts[0].content, str)
    assert "read_workspace_file" in folded[1].parts[0].content
    assert "/workspace/charts/a.png" in folded[1].parts[0].content
    assert isinstance(folded[-1].parts[0].content, list)
    assert count_context_tokens(msgs) - count_context_tokens(folded) >= 2000
