# -*- coding: utf-8 -*-
"""验证本地 bwrap 隔离后端与容器内安全文件助手 sandbox/loom_fs.py。"""

import asyncio
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

import pytest

from app.core.settings import CodeSandboxSettings
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import ComputeExecRequest, SandboxConfigurationError
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    extract_safe_tar_gz,
    resolve_mount_plan,
    validate_sandbox_relpath,
)
from tests.support.paths import REPO_ROOT


@pytest.mark.anyio
async def test_real_bwrap_provider_stateless_python_bash_and_snapshot_roundtrip(tmp_path: Path) -> None:
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    cs = CodeSandboxSettings(
        backend="bwrap",
        storage_dir=str(tmp_path / "sandbox"),
    )
    provider = LocalBwrapBackend(cs)
    plan1 = resolve_mount_plan(tenant_id=1, scope_key="u1:session:bwrap-test", workspace_mode="shared", settings=cs)
    inst1 = await provider.provision(plan1, ttl_seconds=120)
    store1 = provider.open_workspace_storage(inst1)
    try:
        await store1.write_bytes("drafts/note.txt", b"hello-bwrap")
        await store1.write_input_file("brief.txt", b"readonly-data")
        assert [e.path for e in await store1.list_entries("input")] == ["brief.txt"]
        assert all("brief.txt" not in entry.path for entry in await store1.list_entries("workspace"))

        py1 = await inst1.execute(
            ComputeExecRequest(
                language="python",
                source=(
                    "import os\nfrom pathlib import Path\n"
                    "assert Path('/input/brief.txt').read_text() == 'readonly-data'\n"
                    "try:\n    Path('/input/hack.txt').write_text('x')\n"
                    "    raise AssertionError('/input must be read-only')\n"
                    "except OSError:\n    pass\n"
                    "os.makedirs('figs', exist_ok=True)\nstate_val = 7 * 6\n"
                    "open('figs/v.txt', 'w').write(str(state_val))\nprint('VAL', state_val)\n"
                ),
                timeout_seconds=15,
            )
        )
        assert py1.exit_code == 0, py1.stderr
        assert "VAL 42" in py1.stdout

        py2 = await inst1.execute(
            ComputeExecRequest(
                language="python",
                source=(
                    "from pathlib import Path\n"
                    "assert 'state_val' not in globals(), 'stateless python must not leak globals'\n"
                    "print('AGAIN', Path('figs/v.txt').read_text().strip())\n"
                ),
                timeout_seconds=15,
            )
        )
        assert py2.exit_code == 0, py2.stderr
        assert "AGAIN 42" in py2.stdout

        b1 = await inst1.execute(
            ComputeExecRequest(
                language="bash",
                source="cat drafts/note.txt && cat /input/brief.txt && cp figs/v.txt /workspace/result.txt",
                timeout_seconds=15,
            )
        )
        assert b1.exit_code == 0, b1.stderr
        assert "hello-bwrap" in b1.stdout and "readonly-data" in b1.stdout
        assert await store1.read_bytes("result.txt") == b"42"

        assert (await inst1.execute(ComputeExecRequest(language="bash", source="echo nope > /input/nope.txt", timeout_seconds=15))).exit_code != 0
        assert (await inst1.execute(ComputeExecRequest(language="bash", source="touch /ctrl/pwn", timeout_seconds=15))).exit_code != 0

        snap_file = tmp_path / "bwrap_snap.tar.gz"
        await store1.export_snapshot_tar_to_file(snap_file)
        assert snap_file.stat().st_size > 0

        await store1.delete_input_file("brief.txt")
        assert await store1.list_entries("input") == []
    finally:
        await inst1.destroy()

    plan2 = resolve_mount_plan(tenant_id=1, scope_key="u1:session:bwrap-test-2", workspace_mode="shared", settings=cs)
    inst2 = await provider.provision(plan2, ttl_seconds=120)
    store2 = provider.open_workspace_storage(inst2)
    try:
        await store2.import_snapshot_tar_from_file(snap_file)
        assert await store2.read_bytes("drafts/note.txt") == b"hello-bwrap"
        assert await store2.read_bytes("figs/v.txt") == b"42"
        assert await store2.read_bytes("result.txt") == b"42"
        assert await store2.list_entries("input") == []
    finally:
        await inst2.destroy()
        await provider.aclose()


@pytest.mark.anyio
async def test_bwrap_backend_fail_closed_when_full_isolation_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """bwrap 完整命名空间不可用时默认 fail-closed 拒绝降级裸宿主机，显式 allow_unsafe_fallback=True 才允许。"""
    monkeypatch.setattr("app.services.sandbox.backends.bwrap._probe_bwrap_mode", lambda _bin: "none")

    settings = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"))
    strict_backend = LocalBwrapBackend(settings)
    assert not hasattr(strict_backend, "run_ephemeral_command")
    with pytest.raises(SandboxConfigurationError):
        await strict_backend.provision(
            resolve_mount_plan(tenant_id=1, scope_key="u1:session:fail-closed", workspace_mode="shared", settings=settings),
            ttl_seconds=60,
        )

    unsafe_backend = LocalBwrapBackend(settings, allow_unsafe_fallback=True)
    inst = await unsafe_backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:opt-in", workspace_mode="shared", settings=settings),
        ttl_seconds=60,
    )
    try:
        res = await inst.execute(ComputeExecRequest(language="python", source="print('opt-in-ok')", timeout_seconds=10))
        assert res.exit_code == 0 and "opt-in-ok" in res.stdout
    finally:
        await unsafe_backend.aclose()


@pytest.mark.anyio
async def test_bwrap_parallel_exec_python_calls_do_not_race(tmp_path: Path) -> None:
    """无状态单次子进程模型下，同一沙箱内并发多次 execute(python) 互不串扰。"""
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    cs = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"))
    backend = LocalBwrapBackend(cs)
    inst = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:parallel-py", workspace_mode="shared", settings=cs),
        ttl_seconds=60,
    )
    store = backend.open_workspace_storage(inst)
    try:
        results = await asyncio.gather(
            *(
                inst.execute(
                    ComputeExecRequest(
                        language="python",
                        source=f"from pathlib import Path\nPath('out_{idx}.txt').write_text('v{idx}')\nprint('OK-{idx}')",
                        timeout_seconds=15,
                    )
                )
                for idx in range(4)
            )
        )
        for idx, res in enumerate(results):
            assert res.exit_code == 0, res.stderr
            assert f"OK-{idx}" in res.stdout
            assert await store.read_bytes(f"out_{idx}.txt") == f"v{idx}".encode()
    finally:
        await backend.aclose()


def test_loom_fs_helper_blocks_symlinks_enforces_quota_and_handles_tar(tmp_path: Path) -> None:
    """容器内安全文件助手 sandbox/loom_fs.py 拒绝符号链接读写删移，并校验配额与 tar 往返。"""
    helper = REPO_ROOT / "sandbox" / "loom_fs.py"
    ws = tmp_path / "workspace"
    inp = tmp_path / "input"
    skills = tmp_path / "skills"
    for d in (ws, inp, skills):
        d.mkdir()
    secret = tmp_path / "host_secret.txt"
    secret.write_text("TOP-SECRET", encoding="utf-8")
    (ws / "escape.txt").symlink_to(secret)
    (ws / "sub").mkdir()
    (ws / "sub" / "linkdir").symlink_to(tmp_path)

    def _run_helper(*args: str) -> dict:
        proc = subprocess.run(
            [sys.executable, "-B", str(helper), *args],
            capture_output=True,
            text=True,
            check=True,
            env={
                **os.environ,
                "PYTHONPATH": str(REPO_ROOT / "app" / "services" / "sandbox"),
                "LOOM_WORKSPACE_ROOT": str(ws),
                "LOOM_INPUT_ROOT": str(inp),
                "LOOM_SKILLS_ROOT": str(skills),
            },
        )
        return json.loads(proc.stdout)

    res_sym = _run_helper("check_read", "workspace", "escape.txt")
    assert res_sym["ok"] is False and res_sym["error_type"] == "ValueError"
    res_missing = _run_helper("check_read", "workspace", "no_such_file.txt")
    assert res_missing["ok"] is False and res_missing["error_type"] == "FileNotFoundError"

    stage = tmp_path / "stage.bin"
    stage.write_bytes(b"hello-safe")
    res_w = _run_helper("write", "notes/a.txt", str(stage), "0", "10", "1024")
    assert res_w["ok"] is True and res_w["byte_size"] == 10
    assert (ws / "notes" / "a.txt").read_bytes() == b"hello-safe"
    res_sym_w = _run_helper("write", "sub/linkdir/pwn.txt", str(stage), "0", "10", "1024")
    assert res_sym_w["ok"] is False and res_sym_w["error_type"] == "ValueError"
    assert not (tmp_path / "pwn.txt").exists()
    res_quota = _run_helper("write", "notes/b.txt", str(stage), "0", "1", "1024")
    assert res_quota["ok"] is False and res_quota["error_type"] == "ValueError"

    tar_path = tmp_path / "export.tar.gz"
    res_exp = _run_helper("export_tar", str(tar_path), "10", "1024")
    assert res_exp["ok"] is True and tar_path.is_file()
    (ws / "notes" / "a.txt").unlink()
    res_imp = _run_helper("import_tar", str(tar_path), "10", "1024")
    assert res_imp["ok"] is True
    assert (ws / "notes" / "a.txt").read_bytes() == b"hello-safe"


def test_validate_sandbox_relpath_ssot_rejects_nested_internal_and_prefixed_paths() -> None:
    """validate_sandbox_relpath 拒绝任意层级 .loom-* 与绝对前缀路径。"""
    assert validate_sandbox_relpath("drafts/a.md") == "drafts/a.md"
    for bad in ("sub/.loom-meta", ".loom-hidden", "/workspace/a.md", "../escape"):
        with pytest.raises(ValueError):
            validate_sandbox_relpath(bad)


def test_tar_extract_and_loom_fs_preserve_hidden_files_and_reject_absolute_or_internal(tmp_path: Path) -> None:
    """tar 恢复精确剥离 ./ 前缀：保留 .env，拒绝 /etc/passwd 与 .loom-internal，且支持 copy_read/write_ro/LOOM_OUT_FILE。"""

    def _make_tar(entries: list[tuple[str, bytes]]) -> bytes:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            for name, data in entries:
                info = tarfile.TarInfo(name=name)
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
        return buf.getvalue()

    ok_tar = _make_tar([("./.env", b"KEY=1\n"), ("./notes/a.txt", b"hi")])
    assert extract_safe_tar_gz(ok_tar) == {".env": b"KEY=1\n", "notes/a.txt": b"hi"}

    for bad_name in ("/etc/passwd", "./.loom-internal", ".loom-meta", "../escape"):
        with pytest.raises(ValueError):
            extract_safe_tar_gz(_make_tar([(bad_name, b"x")]))

    helper = REPO_ROOT / "sandbox" / "loom_fs.py"
    ws = tmp_path / "ws"
    inp = tmp_path / "inp"
    skills = tmp_path / "skills"
    for d in (ws, inp, skills):
        d.mkdir()

    def _run_out_file(*args: str) -> dict:
        out_file = tmp_path / f"out-{len(list(tmp_path.glob('out-*')))}.json"
        subprocess.run(
            [sys.executable, "-B", str(helper), *args],
            capture_output=True,
            text=True,
            check=True,
            env={
                **os.environ,
                "PYTHONPATH": str(REPO_ROOT / "app" / "services" / "sandbox"),
                "LOOM_WORKSPACE_ROOT": str(ws),
                "LOOM_INPUT_ROOT": str(inp),
                "LOOM_SKILLS_ROOT": str(skills),
                "LOOM_OUT_FILE": str(out_file),
            },
        )
        return json.loads(out_file.read_text(encoding="utf-8"))

    stage_in = tmp_path / "in.bin"
    stage_in.write_bytes(b"readonly-payload")
    assert _run_out_file("write_ro", "input", "brief.txt", str(stage_in))["ok"] is True
    stage_out = tmp_path / "read.bin"
    assert _run_out_file("copy_read", "input", "brief.txt", str(stage_out))["ok"] is True
    assert stage_out.read_bytes() == b"readonly-payload"

    ok_tar_path = tmp_path / "ok.tar.gz"
    ok_tar_path.write_bytes(ok_tar)
    assert _run_out_file("import_tar", str(ok_tar_path), "10", "4096")["ok"] is True
    assert (ws / ".env").read_bytes() == b"KEY=1\n"

    bad_tar_path = tmp_path / "bad.tar.gz"
    bad_tar_path.write_bytes(_make_tar([("/etc/passwd", b"root:x")]))
    bad_res = _run_out_file("import_tar", str(bad_tar_path), "10", "4096")
    assert bad_res["ok"] is False and bad_res["error_type"] == "ValueError"


@pytest.mark.anyio
async def test_bwrap_aclose_preserves_persistent_workspace_and_validates_sandbox_id(tmp_path: Path) -> None:
    """LocalBwrapBackend.aclose() 保留持久化会话工作区目录，仅清理临时目录；connect 拒绝非法 instance_id。"""
    if shutil.which("bwrap") is None:
        pytest.skip("bwrap 未安装")

    cs = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"))
    backend = LocalBwrapBackend(cs)
    inst = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:keep", workspace_mode="shared", settings=cs),
        ttl_seconds=60,
    )
    store = backend.open_workspace_storage(inst)
    await store.write_bytes("keep.txt", b"do-not-delete")
    sid = inst.instance_id
    root_dir = inst._state.root_dir
    assert await backend.connect("../../etc") is None
    assert await backend.connect("not-a-bwrap-id") is None

    await backend.aclose()
    assert root_dir.is_dir()
    assert (root_dir / "workspace" / "keep.txt").read_bytes() == b"do-not-delete"

    reconnected = await backend.connect(sid)
    assert reconnected is not None
    assert await backend.open_workspace_storage(reconnected).read_bytes("keep.txt") == b"do-not-delete"
    await reconnected.destroy()


def test_workspace_quota_constants_raised_to_1gib_and_5000_files() -> None:
    """沙箱工作区配额常量提升至 1 GiB 与 5000 文件。"""
    assert MAX_WORKSPACE_BYTES == 1024**3
    assert MAX_WORKSPACE_FILES == 5000


@pytest.mark.anyio
async def test_bwrap_streaming_tar_file_roundtrip_and_safety(tmp_path: Path) -> None:
    """LocalWorkspaceStorageAdapter 流式文件导出/恢复支持多块大文件、忽略软链并强制校验路径与容量上限。"""
    cs = CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sbx"))
    backend = LocalBwrapBackend(cs, allow_unsafe_fallback=True)
    inst1 = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:stream-1", workspace_mode="shared", settings=cs),
        ttl_seconds=60,
    )
    inst2 = await backend.provision(
        resolve_mount_plan(tenant_id=1, scope_key="u1:session:stream-2", workspace_mode="shared", settings=cs),
        ttl_seconds=60,
    )
    store1 = backend.open_workspace_storage(inst1)
    store2 = backend.open_workspace_storage(inst2)
    assert store1.workspace_dir is not None and store2.workspace_dir is not None
    try:
        big_payload = (b"0123456789abcdef" * 8192) + b"tail-marker"  # > 128 KiB (多块 64 KiB 流式读取)
        await store1.write_bytes("drafts/note.txt", b"hello-stream")
        await store1.write_bytes(".env", b"TOKEN=safe\n")
        await store1.write_bytes("bins/chunked.bin", big_payload)
        secret = tmp_path / "outside.txt"
        secret.write_bytes(b"SECRET")
        (store1.workspace_dir / "escape.link").symlink_to(secret)

        export_file = tmp_path / "workspace-export.tar.gz"
        written = await store1.export_snapshot_tar_to_file(export_file)
        assert written > 0
        assert written == export_file.stat().st_size

        await store2.import_snapshot_tar_from_file(export_file)
        assert await store2.read_bytes("drafts/note.txt") == b"hello-stream"
        assert await store2.read_bytes(".env") == b"TOKEN=safe\n"
        assert await store2.read_bytes("bins/chunked.bin") == big_payload
        assert not (store2.workspace_dir / "escape.link").exists()

        # 不存在或 0 字节文件应静默跳过
        await store2.import_snapshot_tar_from_file(tmp_path / "missing.tar.gz")
        empty_file = tmp_path / "empty.tar.gz"
        empty_file.write_bytes(b"")
        await store2.import_snapshot_tar_from_file(empty_file)

        # 拒绝包含软链或非法路径的恶意 tar
        sym_tar = tmp_path / "sym.tar.gz"
        with tarfile.open(sym_tar, "w:gz") as tf:
            info = tarfile.TarInfo(name="bad.link")
            info.type = tarfile.SYMTYPE
            info.linkname = "/etc/passwd"
            tf.addfile(info)
        with pytest.raises(ValueError):
            await store2.import_snapshot_tar_from_file(sym_tar)

        for bad_name in ("/etc/passwd", "../escape.txt", ".loom-internal"):
            bad_tar = tmp_path / f"bad-{abs(hash(bad_name))}.tar.gz"
            with tarfile.open(bad_tar, "w:gz") as tf:
                info = tarfile.TarInfo(name=bad_name)
                info.size = 1
                tf.addfile(info, io.BytesIO(b"x"))
            with pytest.raises(ValueError):
                await store2.import_snapshot_tar_from_file(bad_tar)

        # 超容量与超文件数限制应拒绝导出/导入且不残留临时文件
        store1._max_workspace_bytes = 32
        store2._max_workspace_bytes = 32
        with pytest.raises(ValueError):
            await store1.export_snapshot_tar_to_file(tmp_path / "too-big.tar.gz")
        with pytest.raises(ValueError):
            await store2.import_snapshot_tar_from_file(export_file)
        assert not list(store2.workspace_dir.rglob(".loom-tmp-*"))

        store1._max_workspace_bytes = 1024**3
        store2._max_workspace_bytes = 1024**3
        store1._max_workspace_files = 1
        store2._max_workspace_files = 1
        with pytest.raises(ValueError):
            await store1.export_snapshot_tar_to_file(tmp_path / "too-many.tar.gz")
        with pytest.raises(ValueError):
            await store2.import_snapshot_tar_from_file(export_file)
    finally:
        await inst1.destroy()
        await inst2.destroy()
        await backend.aclose()
