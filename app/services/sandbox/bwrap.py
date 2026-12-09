import asyncio
import json
import os
import shutil
import stat
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.core.settings import CodeSandboxSettings, resolve_sandbox_root
from app.services.sandbox.contract import (
    MAX_CODE_BYTES,
    MAX_COMMAND_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    SandboxExecResult,
    SandboxFileEntry,
    build_safe_tar_gz,
    extract_safe_tar_gz,
    truncate_text,
    validate_input_filename,
    validate_sandbox_relpath,
    validate_skill_relpath,
)
from app.services.sandbox.grep_kernel import WorkspaceGrepQuery, grep_directory
from app.services.sandbox.resources import remove_tree


_BWRAP_REPL_SOURCE = """import json
import os
import sys
import traceback

proto_out = os.fdopen(os.dup(1), "w", encoding="utf-8", buffering=1)
proto_in = sys.stdin
namespace = {"__name__": "__main__"}
workspace = os.environ["YP_WORKSPACE"]
ctrl_dir = os.environ["YP_CTRL"]

for raw_line in proto_in:
    raw_line = raw_line.strip()
    if not raw_line:
        continue
    req = json.loads(raw_line)
    seq = req["seq"]
    code_path = req["code_path"]
    out_file = open(os.path.join(ctrl_dir, "stdout"), "wb")
    err_file = open(os.path.join(ctrl_dir, "stderr"), "wb")
    os.dup2(out_file.fileno(), 1)
    os.dup2(err_file.fileno(), 2)
    sys.stdout = open(1, "w", encoding="utf-8", errors="replace", closefd=False)
    sys.stderr = open(2, "w", encoding="utf-8", errors="replace", closefd=False)
    exit_code = 0
    try:
        os.chdir(workspace)
        with open(code_path, "r", encoding="utf-8") as handle:
            source = handle.read()
        compiled = compile(source, "<execute_python>", "exec")
        exec(compiled, namespace, namespace)
    except SystemExit as exc:
        if exc.code is None:
            exit_code = 0
        elif isinstance(exc.code, int):
            exit_code = exc.code
        else:
            print(exc.code, file=sys.stderr)
            exit_code = 1
    except BaseException:
        traceback.print_exc()
        exit_code = 1
    finally:
        try:
            sys.stdout.flush()
            sys.stderr.flush()
            sys.stdout.close()
            sys.stderr.close()
        except Exception:
            pass
        out_file.close()
        err_file.close()
    proto_out.write(json.dumps({"seq": seq, "exit_code": exit_code}) + "\\n")
    proto_out.flush()
"""


def _probe_bwrap_mode(bwrap_bin: str | None) -> str:
    if not bwrap_bin:
        return "none"
    for mode, flags in (
        ("full", ["--unshare-pid", "--unshare-ipc", "--unshare-uts", "--unshare-net", "--die-with-parent"]),
        ("mount", ["--die-with-parent"]),
    ):
        cmd = [bwrap_bin, *flags]
        for sysdir in ("/usr", "/bin", "/lib", "/lib64", "/etc"):
            if Path(sysdir).exists():
                cmd.extend(["--ro-bind", sysdir, sysdir])
        cmd.extend(["--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev", "/bin/true"])
        try:
            res = subprocess.run(cmd, capture_output=True, timeout=5)
            if res.returncode == 0:
                return mode
        except Exception:
            continue
    return "none"


def _read_bounded(path: Path, max_bytes: int) -> tuple[str, bool]:
    if not path.is_file() or path.is_symlink():
        return "", False
    with path.open("rb") as stream:
        raw = stream.read(max_bytes + 1)
    return raw[:max_bytes].decode("utf-8", errors="replace"), len(raw) > max_bytes


class LocalBwrapInstance:
    def __init__(
        self,
        sandbox_id: str,
        root_dir: Path,
        *,
        bwrap_bin: str | None,
        bwrap_mode: str,
        registry: dict[str, "LocalBwrapInstance"],
    ) -> None:
        self.sandbox_id = sandbox_id
        self.context_id: str | None = f"bwrap-{sandbox_id}"
        self.root_dir = root_dir
        self.workspace_dir = root_dir / "workspace"
        self.inputs_dir = root_dir / "input"
        self.skills_dir = root_dir / "skills"
        self.ctrl_dir = root_dir / "ctrl"
        self._bwrap_bin = bwrap_bin
        self._bwrap_mode = bwrap_mode
        self._registry = registry
        self._repl_proc: asyncio.subprocess.Process | None = None
        self._seq = 0
        for d in (self.workspace_dir, self.inputs_dir, self.skills_dir, self.ctrl_dir):
            d.mkdir(mode=0o755, parents=True, exist_ok=True)
        (self.ctrl_dir / "kernel.py").write_text(_BWRAP_REPL_SOURCE, encoding="utf-8")

    def _wrap_command(self, inner: list[str], *, cwd_inside: str) -> tuple[list[str], dict[str, str]]:
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "HOME": "/tmp",
            "TMPDIR": "/tmp",
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "LANG": "C.UTF-8",
            "YP_WORKSPACE": "/workspace" if self._bwrap_mode != "none" else str(self.workspace_dir),
            "YP_CTRL": "/ctrl" if self._bwrap_mode != "none" else str(self.ctrl_dir),
        }
        if self._bwrap_mode == "none" or not self._bwrap_bin:
            return inner, env
        flags = (
            ["--unshare-pid", "--unshare-ipc", "--unshare-uts", "--unshare-net", "--die-with-parent"]
            if self._bwrap_mode == "full"
            else ["--die-with-parent"]
        )
        cmd = [self._bwrap_bin, *flags]
        for sysdir in ("/usr", "/bin", "/lib", "/lib64", "/etc", "/opt"):
            if Path(sysdir).exists():
                cmd.extend(["--ro-bind", sysdir, sysdir])
        venv_prefix = Path(sys.prefix).resolve()
        if venv_prefix.exists() and not any(str(venv_prefix).startswith(p) for p in ("/usr", "/opt")):
            cmd.extend(["--ro-bind", str(venv_prefix), str(venv_prefix)])
        cmd.extend(
            [
                "--tmpfs",
                "/tmp",
                "--proc",
                "/proc",
                "--dev",
                "/dev",
                "--bind",
                str(self.workspace_dir),
                "/workspace",
                "--ro-bind",
                str(self.inputs_dir),
                "/input",
                "--ro-bind",
                str(self.skills_dir),
                "/skills",
                "--bind",
                str(self.ctrl_dir),
                "/ctrl",
                "--chdir",
                cwd_inside,
                *inner,
            ]
        )
        return cmd, env

    async def _ensure_repl(self) -> asyncio.subprocess.Process:
        if self._repl_proc is not None and self._repl_proc.returncode is None:
            return self._repl_proc
        kernel_arg = "/ctrl/kernel.py" if self._bwrap_mode != "none" else str(self.ctrl_dir / "kernel.py")
        cmd, env = self._wrap_command([sys.executable, "-B", "-u", kernel_arg], cwd_inside="/workspace")
        cwd = None if self._bwrap_mode != "none" else str(self.workspace_dir)
        self._repl_proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
            env=env,
        )
        return self._repl_proc

    async def _kill_repl(self) -> None:
        if self._repl_proc is None:
            return
        proc = self._repl_proc
        self._repl_proc = None
        if proc.stdin is not None and not proc.stdin.is_closing():
            with suppress(Exception):
                proc.stdin.close()
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            with suppress(Exception):
                await asyncio.wait_for(proc.wait(), timeout=3)

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
        if not isinstance(code, str) or not code.strip():
            raise ValueError("待执行的 Python 代码不能为空")
        if len(code.encode("utf-8")) > MAX_CODE_BYTES:
            raise ValueError("Python 代码不能超过 64 KiB")
        if timeout_seconds <= 0:
            raise ValueError("代码执行超时配置无效")
        started = time.perf_counter()
        proc = await self._ensure_repl()
        self._seq += 1
        seq = self._seq

        def _prep() -> None:
            (self.ctrl_dir / "cell.py").write_text(code, encoding="utf-8")
            (self.ctrl_dir / "stdout").unlink(missing_ok=True)
            (self.ctrl_dir / "stderr").unlink(missing_ok=True)

        await asyncio.to_thread(_prep)
        assert proc.stdin is not None and proc.stdout is not None
        cell_path = "/ctrl/cell.py" if self._bwrap_mode != "none" else str(self.ctrl_dir / "cell.py")
        try:
            proc.stdin.write((json.dumps({"seq": seq, "code_path": cell_path}) + "\n").encode("utf-8"))
            await proc.stdin.drain()
            raw_reply = await asyncio.wait_for(proc.stdout.readline(), timeout=timeout_seconds)
        except TimeoutError:
            await self._kill_repl()
            raise
        if not raw_reply:
            await self._kill_repl()
            raise RuntimeError("本地 bwrap Python 内核异常退出")
        reply = json.loads(raw_reply.decode("utf-8"))
        exit_code = int(reply.get("exit_code", 1))
        duration_ms = max(1, int((time.perf_counter() - started) * 1000))

        def _collect() -> tuple[str, bool, str, bool]:
            out_t, out_tr = _read_bounded(self.ctrl_dir / "stdout", MAX_STDOUT_BYTES)
            err_t, err_tr = _read_bounded(self.ctrl_dir / "stderr", MAX_STDERR_BYTES)
            return out_t, out_tr, err_t, err_tr

        out_t, out_tr, err_t, err_tr = await asyncio.to_thread(_collect)
        return SandboxExecResult(
            exit_code=exit_code,
            stdout=out_t,
            stderr=err_t,
            stdout_truncated=out_tr,
            stderr_truncated=err_tr,
            duration_ms=duration_ms,
        )

    async def exec_bash(
        self,
        command: str,
        *,
        cwd: str = "/workspace",
        timeout_seconds: int,
        env: dict[str, str] | None = None,
    ) -> SandboxExecResult:
        if not isinstance(command, str) or not command.strip():
            raise ValueError("待执行的 Bash 命令不能为空")
        if len(command.encode("utf-8")) > MAX_COMMAND_BYTES:
            raise ValueError("Bash 命令不能超过 16 KiB")
        if timeout_seconds <= 0:
            raise ValueError("命令执行超时配置无效")
        rel_cwd = ""
        if cwd and cwd.strip() != "/workspace":
            cleaned = cwd.strip()
            rel_cwd = validate_sandbox_relpath(
                cleaned.removeprefix("/workspace/") if cleaned.startswith("/workspace/") else cleaned
            )
        cwd_inside = f"/workspace/{rel_cwd}" if rel_cwd else "/workspace"
        host_cwd = self.workspace_dir / rel_cwd if rel_cwd else self.workspace_dir
        started = time.perf_counter()
        cmd, proc_env = self._wrap_command(["/bin/bash", "-c", command], cwd_inside=cwd_inside)
        if self._bwrap_mode == "none":
            proc_env.update(
                {
                    "WORKSPACE_DIR": str(self.workspace_dir),
                    "INPUT_DIR": str(self.inputs_dir),
                    "SKILLS_DIR": str(self.skills_dir),
                }
            )
        if env:
            proc_env.update(env)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=None if self._bwrap_mode != "none" else str(host_cwd),
            env=proc_env,
        )
        try:
            raw_out, raw_err = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
        except TimeoutError:
            with suppress(ProcessLookupError):
                proc.kill()
            with suppress(Exception):
                await proc.wait()
            raise
        duration_ms = max(1, int((time.perf_counter() - started) * 1000))
        exit_code = proc.returncode if proc.returncode is not None else 1
        out_t, out_tr = truncate_text(raw_out.decode("utf-8", errors="replace"), MAX_STDOUT_BYTES)
        err_t, err_tr = truncate_text(raw_err.decode("utf-8", errors="replace"), MAX_STDERR_BYTES)
        return SandboxExecResult(
            exit_code=exit_code,
            stdout=out_t,
            stderr=err_t,
            stdout_truncated=out_tr,
            stderr_truncated=err_tr,
            duration_ms=duration_ms,
        )

    def _safe_host_path(self, rel_path: str) -> Path:
        clean = validate_sandbox_relpath(rel_path)
        base = self.workspace_dir.resolve()
        current = base
        for part in clean.split("/"):
            candidate = current / part
            if candidate.is_symlink():
                raise ValueError("不允许访问或写入符号链接路径")
            current = candidate
        resolved = current.resolve()
        if not resolved.is_relative_to(base) or resolved == base:
            raise ValueError("目标路径超出 /workspace 允许边界")
        return resolved

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        def _do() -> int:
            target = self._safe_host_path(rel_path)
            existing = target.lstat().st_size if target.exists() else 0
            entries = self._list_sync()
            total_bytes = sum(e.byte_size for e in entries)
            adding = 0 if target.exists() else 1
            new_size = (existing + len(data)) if append else len(data)
            if len(entries) + adding > MAX_WORKSPACE_FILES or total_bytes - existing + new_size > MAX_WORKSPACE_BYTES:
                raise ValueError("工作区文件数量或容量超过上限")
            target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            with target.open("ab" if append else "wb") as stream:
                stream.write(data)
            os.chmod(target, 0o644)
            return target.lstat().st_size

        return await asyncio.to_thread(_do)

    async def read_file(self, rel_path: str) -> bytes:
        def _do() -> bytes:
            target = self._safe_host_path(rel_path)
            if not target.is_file() or target.is_symlink():
                raise FileNotFoundError(f"工作区文件不存在：{rel_path}")
            return target.read_bytes()

        return await asyncio.to_thread(_do)

    async def delete_file(self, rel_path: str) -> None:
        def _do() -> None:
            target = self._safe_host_path(rel_path)
            if target.is_symlink():
                raise ValueError("不允许删除符号链接路径")
            if target.is_dir():
                raise ValueError(f"不允许删除目录：{rel_path}")
            if not target.exists():
                raise FileNotFoundError(f"工作区文件不存在：{rel_path}")
            if not target.is_file():
                raise ValueError(f"目标不是常规文件：{rel_path}")
            target.unlink()

        await asyncio.to_thread(_do)

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int:
        src_clean = validate_sandbox_relpath(src_rel_path)
        dst_clean = validate_sandbox_relpath(dst_rel_path)
        if src_clean == dst_clean:
            raise ValueError("源路径与目标路径不能相同")

        def _do() -> int:
            src = self._safe_host_path(src_clean)
            dst = self._safe_host_path(dst_clean)
            if src.is_symlink():
                raise ValueError("不允许移动符号链接路径")
            if src.is_dir():
                raise ValueError(f"不允许移动目录：{src_clean}")
            if not src.exists():
                raise FileNotFoundError(f"工作区源文件不存在：{src_clean}")
            if not src.is_file():
                raise ValueError(f"源路径不是常规文件：{src_clean}")
            if dst.is_symlink():
                raise ValueError("不允许覆盖符号链接路径")
            if dst.is_dir():
                raise ValueError(f"目标路径已存在同名目录：{dst_clean}")
            if dst.exists() and not overwrite:
                raise ValueError(f"目标文件已存在：{dst_clean}")
            dst.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            os.replace(src, dst)
            os.chmod(dst, 0o644)
            return int(dst.lstat().st_size)

        return await asyncio.to_thread(_do)

    def _list_sync(self) -> list[SandboxFileEntry]:
        items: list[SandboxFileEntry] = []
        base = self.workspace_dir.resolve()
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [
                d
                for d in sorted(dirnames)
                if not d.startswith(".yp-") and not (Path(dirpath) / d).is_symlink()
            ]
            for fname in sorted(filenames):
                if fname.startswith(".yp-"):
                    continue
                full = Path(dirpath) / fname
                if full.is_symlink():
                    continue
                try:
                    st = full.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    items.append(
                        SandboxFileEntry(
                            path=full.relative_to(base).as_posix(),
                            byte_size=st.st_size,
                            mtime_ns=int(st.st_mtime_ns),
                        )
                    )
        return items

    async def list_files(self) -> list[SandboxFileEntry]:
        return await asyncio.to_thread(self._list_sync)

    async def grep_files(self, query: WorkspaceGrepQuery) -> dict[str, Any]:
        if query.root not in {"workspace", "input", "skills"}:
            raise ValueError("root 必须为 workspace、input 或 skills")
        target_dir = self.inputs_dir if query.root == "input" else self.skills_dir if query.root == "skills" else self.workspace_dir
        return await asyncio.to_thread(grep_directory, target_dir, query)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        clean = validate_input_filename(filename)

        def _do() -> int:
            self.inputs_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
            target = self.inputs_dir / clean
            if target.is_symlink():
                raise ValueError("不允许写入符号链接输入文件")
            if target.exists():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)
            target.write_bytes(data)
            os.chmod(target, 0o444)
            return len(data)

        return await asyncio.to_thread(_do)

    async def read_input_file(self, filename: str) -> bytes:
        clean = validate_input_filename(filename)

        def _do() -> bytes:
            base = self.inputs_dir.resolve()
            target = base / clean
            if target.is_symlink():
                raise ValueError("不允许读取符号链接输入文件")
            resolved = target.resolve()
            if not resolved.is_relative_to(base) or resolved == base:
                raise ValueError("目标路径超出 /input 允许边界")
            if not resolved.is_file():
                raise FileNotFoundError(f"输入文件不存在：{clean}")
            return resolved.read_bytes()

        return await asyncio.to_thread(_do)

    async def delete_input_file(self, filename: str) -> None:
        clean = validate_input_filename(filename)

        def _do() -> None:
            target = self.inputs_dir / clean
            if target.exists() or target.is_symlink():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)

        await asyncio.to_thread(_do)

    async def list_input_files(self) -> list[SandboxFileEntry]:
        def _do() -> list[SandboxFileEntry]:
            if not self.inputs_dir.is_dir():
                return []
            items: list[SandboxFileEntry] = []
            for entry in sorted(self.inputs_dir.iterdir(), key=lambda p: p.name):
                if entry.name.startswith(".") or entry.is_symlink():
                    continue
                try:
                    st = entry.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    items.append(SandboxFileEntry(path=entry.name, byte_size=st.st_size, mtime_ns=int(st.st_mtime_ns)))
            return items

        return await asyncio.to_thread(_do)

    def _safe_skill_host_path(self, rel_path: str) -> Path:
        clean = validate_skill_relpath(rel_path)
        base = self.skills_dir.resolve()
        current = base
        for part in clean.split("/"):
            candidate = current / part
            if candidate.is_symlink():
                raise ValueError("不允许访问或写入符号链接技能路径")
            current = candidate
        resolved = current.resolve()
        if not resolved.is_relative_to(base) or resolved == base:
            raise ValueError("目标路径超出 /skills 允许边界")
        return resolved

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        def _do() -> int:
            self.skills_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
            target = self._safe_skill_host_path(rel_path)
            target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            if target.exists():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)
            target.write_bytes(data)
            os.chmod(target, 0o444)
            return len(data)

        return await asyncio.to_thread(_do)

    async def read_skill_file(self, rel_path: str) -> bytes:
        def _do() -> bytes:
            target = self._safe_skill_host_path(rel_path)
            if target.is_symlink() or not target.is_file():
                raise FileNotFoundError(f"技能文件不存在：{rel_path}")
            return target.read_bytes()

        return await asyncio.to_thread(_do)

    async def delete_skill_file(self, rel_path: str) -> None:
        def _do() -> None:
            target = self._safe_skill_host_path(rel_path)
            if target.exists() or target.is_symlink():
                with suppress(OSError):
                    os.chmod(target, 0o600)
                target.unlink(missing_ok=True)
            base = self.skills_dir.resolve()
            parent = target.parent
            while parent != base and parent.is_relative_to(base):
                try:
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent

        await asyncio.to_thread(_do)

    async def list_skill_files(self) -> list[SandboxFileEntry]:
        def _do() -> list[SandboxFileEntry]:
            if not self.skills_dir.is_dir():
                return []
            base = self.skills_dir.resolve()
            items: list[SandboxFileEntry] = []
            for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
                dirnames[:] = [
                    d for d in sorted(dirnames) if not d.startswith(".") and not (Path(dirpath) / d).is_symlink()
                ]
                for fname in sorted(filenames):
                    if fname.startswith("."):
                        continue
                    full = Path(dirpath) / fname
                    if full.is_symlink():
                        continue
                    try:
                        st = full.lstat()
                    except FileNotFoundError:
                        continue
                    if stat.S_ISREG(st.st_mode):
                        items.append(
                            SandboxFileEntry(
                                path=full.relative_to(base).as_posix(),
                                byte_size=st.st_size,
                                mtime_ns=int(st.st_mtime_ns),
                            )
                        )
            return items

        return await asyncio.to_thread(_do)

    async def export_workspace_tar(self) -> bytes:
        def _do() -> bytes:
            files: dict[str, bytes] = {}
            for entry in self._list_sync():
                files[entry.path] = (self.workspace_dir / entry.path).read_bytes()
            return build_safe_tar_gz(files)

        return await asyncio.to_thread(_do)

    async def import_workspace_tar(self, archive: bytes) -> None:
        def _do() -> None:
            for rel, content in extract_safe_tar_gz(archive).items():
                target = self._safe_host_path(rel)
                target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
                target.write_bytes(content)
                os.chmod(target, 0o644)

        await asyncio.to_thread(_do)

    async def renew(self, ttl_seconds: int) -> None:
        return None

    async def destroy(self) -> None:
        self._registry.pop(self.sandbox_id, None)
        await self._kill_repl()
        if self.root_dir.exists():
            with suppress(OSError):
                await asyncio.to_thread(remove_tree, self.root_dir)


class LocalBwrapBackend:
    backend_name = "bwrap"

    def __init__(self, settings: CodeSandboxSettings) -> None:
        self._settings = settings
        self._bwrap_bin = shutil.which("bwrap")
        self._bwrap_mode = _probe_bwrap_mode(self._bwrap_bin)
        self._instances: dict[str, LocalBwrapInstance] = {}

    def _base_root(self) -> Path:
        root = resolve_sandbox_root(self._settings.storage_dir) / "bwrap-instances"
        root.mkdir(mode=0o755, parents=True, exist_ok=True)
        return root

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> LocalBwrapInstance:
        sid = f"bwrap-{uuid4().hex}"
        root_dir = self._base_root() / sid
        inst = LocalBwrapInstance(
            sid,
            root_dir,
            bwrap_bin=self._bwrap_bin,
            bwrap_mode=self._bwrap_mode,
            registry=self._instances,
        )
        self._instances[sid] = inst
        return inst

    async def connect_session_sandbox(self, sandbox_id: str, *, context_id: str | None) -> LocalBwrapInstance | None:
        inst = self._instances.get(sandbox_id)
        if inst is not None and inst.root_dir.is_dir():
            return inst
        candidate = self._base_root() / sandbox_id
        if candidate.is_dir() and not candidate.is_symlink():
            inst = LocalBwrapInstance(
                sandbox_id,
                candidate,
                bwrap_bin=self._bwrap_bin,
                bwrap_mode=self._bwrap_mode,
                registry=self._instances,
            )
            self._instances[sandbox_id] = inst
            return inst
        return None

    async def run_ephemeral_command(
        self,
        *,
        image: str,
        command: list[str],
        files: dict[str, bytes],
        stdin_bytes: bytes,
        timeout_seconds: int,
        env: dict[str, str] | None = None,
        allowed_egress_hosts: tuple[str, ...] = (),
    ) -> tuple[int, bytes, bytes]:
        inst = await self.create_session_sandbox(scope_key="ephemeral", ttl_seconds=timeout_seconds)
        try:
            for rel, raw in files.items():
                clean = rel.lstrip("/")
                if clean.startswith("app/"):
                    clean = clean.removeprefix("app/")
                await inst.write_file(clean, raw)
            proc_env = {
                "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
                "HOME": "/tmp",
                "TMPDIR": "/tmp",
                "PYTHONUNBUFFERED": "1",
                **(env or {}),
            }
            rewritten_cmd = [
                (
                    sys.executable
                    if idx == 0 and part == "python" and (inst._bwrap_mode == "none" or shutil.which("python") is None)
                    else part.replace("/app/", "/workspace/")
                    if inst._bwrap_mode != "none"
                    else part.replace("/app/", f"{inst.workspace_dir}/")
                )
                for idx, part in enumerate(command)
            ]
            wrapped, merged_env = inst._wrap_command(rewritten_cmd, cwd_inside="/workspace")
            merged_env.update(proc_env)
            proc = await asyncio.create_subprocess_exec(
                *wrapped,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=None if inst._bwrap_mode != "none" else str(inst.workspace_dir),
                env=merged_env,
            )
            try:
                stdout, stderr = await asyncio.wait_for(proc.communicate(stdin_bytes), timeout=timeout_seconds)
            except TimeoutError:
                with suppress(ProcessLookupError):
                    proc.kill()
                with suppress(Exception):
                    await proc.wait()
                raise
            return (proc.returncode if proc.returncode is not None else 1), stdout, stderr
        finally:
            await inst.destroy()

    async def aclose(self) -> None:
        for inst in list(self._instances.values()):
            await inst.destroy()
