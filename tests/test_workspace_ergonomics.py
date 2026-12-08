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
