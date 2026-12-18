import asyncio
import os
import re
import resource
import shutil
import stat
import subprocess
import sys
import tarfile
import time
from collections.abc import Callable, Sequence
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from app.core.settings import CodeSandboxSettings, resolve_sandbox_root
from app.services.sandbox.contract import (
    MAX_CODE_BYTES,
    MAX_COMMAND_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    BackendCapabilities,
    MountPlan,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxExecResult,
    SandboxFileEntry,
    SandboxResourceSpec,
    SandboxSkillMount,
    build_safe_tar_gz,
    extract_safe_tar_gz,
    remove_tree,
    scope_workspace_subpath,
    truncate_text,
    validate_input_filename,
    validate_mount_plan_against_capabilities,
    validate_sandbox_relpath,
    validate_skill_relpath,
)


_BASE_BWRAP_FLAGS = (
    "--unshare-pid",
    "--unshare-ipc",
    "--unshare-uts",
    "--die-with-parent",
    "--new-session",
)
_FULL_BWRAP_FLAGS = (*_BASE_BWRAP_FLAGS, "--unshare-net")


def _bwrap_flags(network_deny: bool) -> tuple[str, ...]:
    return _FULL_BWRAP_FLAGS if network_deny else _BASE_BWRAP_FLAGS


def _build_host_ro_bind_args() -> tuple[str, ...]:
    args: list[str] = []
    for sysdir in ("/usr", "/bin", "/lib", "/lib64", "/etc", "/opt"):
        if Path(sysdir).exists():
            args.extend(["--ro-bind", sysdir, sysdir])
    venv_prefix = Path(sys.prefix).resolve()
    if venv_prefix.exists() and not any(str(venv_prefix).startswith(p) for p in ("/usr", "/opt")):
        args.extend(["--ro-bind", str(venv_prefix), str(venv_prefix)])
    return tuple(args)


_HOST_RO_BIND_ARGS: tuple[str, ...] = _build_host_ro_bind_args()
_CHILD_MAX_NOFILE = 512
_BWRAP_ID_RE = re.compile(r"^bwrap-[0-9a-f]{32}$")


def _probe_bwrap_mode(bwrap_bin: str | None) -> str:
    if not bwrap_bin:
        return "none"
    cmd = [bwrap_bin, *_FULL_BWRAP_FLAGS]
    for sysdir in ("/usr", "/bin", "/lib", "/lib64", "/etc"):
        if Path(sysdir).exists():
            cmd.extend(["--ro-bind", sysdir, sysdir])
    cmd.extend(["--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev", "/bin/true"])
    try:
        res = subprocess.run(cmd, capture_output=True, timeout=5, check=False)
        if res.returncode == 0:
            return "full"
    except Exception:
        return "none"
    return "none"


def _make_rlimit_preexec(
    timeout_seconds: int,
    *,
    max_open_files: int = _CHILD_MAX_NOFILE,
    max_file_bytes: int = MAX_WORKSPACE_BYTES,
) -> Callable[[], None]:
    # 注意：刻意不设 RLIMIT_AS，因 OpenBLAS/PyMuPDF 虚拟内存映射常超过 1 GiB，设低会直接触发 MemoryError
    cpu_limit = max(1, int(timeout_seconds) + 5)

    def _apply_limits() -> None:
        for limit_kind, desired in (
            (resource.RLIMIT_NOFILE, max(64, int(max_open_files))),
            (resource.RLIMIT_FSIZE, max(1024, int(max_file_bytes))),
            (resource.RLIMIT_CPU, cpu_limit),
        ):
            with suppress(OSError, ValueError):
                _, hard = resource.getrlimit(limit_kind)
                target = desired if hard == resource.RLIM_INFINITY else min(desired, hard)
                resource.setrlimit(limit_kind, (target, hard))

    return _apply_limits


class LocalBwrapInstance:
    def __init__(
        self,
        sandbox_id: str,
        root_dir: Path,
        *,
        bwrap_bin: str | None,
        bwrap_mode: str,
        registry: dict[str, "LocalBwrapInstance"],
        network_deny: bool = False,
        skill_mounts: Sequence[SandboxSkillMount] = (),
        workspace_dir: Path | None = None,
        workspace_readonly: bool = False,
        max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
        max_workspace_files: int = MAX_WORKSPACE_FILES,
        max_open_files: int = _CHILD_MAX_NOFILE,
        mount_plan: MountPlan | None = None,
        provisioning_identity: ProvisioningIdentity | None = None,
    ) -> None:
        self.sandbox_id = sandbox_id
        self.root_dir = root_dir
        self.workspace_dir = workspace_dir if workspace_dir is not None else (root_dir / "workspace")
        self.inputs_dir = root_dir / "input"
        self.skills_dir = root_dir / "skills"
        self.ctrl_dir = root_dir / "ctrl"
        self._bwrap_bin = bwrap_bin
        self._bwrap_mode = bwrap_mode
        self._registry = registry
        self._network_deny = network_deny
        self._workspace_readonly = workspace_readonly
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._max_open_files = max(64, int(max_open_files))
        self.mount_plan = mount_plan
        self.provisioning_identity = provisioning_identity
        self._skill_mounts: dict[str, Path] = {mount.name: mount.host_dir.resolve() for mount in skill_mounts}
        dirs_to_create: list[Path] = [self.inputs_dir, self.skills_dir, self.ctrl_dir]
        if workspace_readonly:
            if workspace_dir is None:
                dirs_to_create.append(self.workspace_dir)
        else:
            dirs_to_create.extend((self.workspace_dir, self.workspace_dir / "output"))
        for d in dirs_to_create:
            d.mkdir(mode=0o755, parents=True, exist_ok=True)

    def _wrap_command(
        self,
        inner: list[str],
        *,
        cwd_inside: str,
    ) -> tuple[list[str], dict[str, str]]:
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "HOME": "/tmp",
            "TMPDIR": "/tmp",
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "LANG": "C.UTF-8",
        }
        if self._bwrap_mode != "full" or not self._bwrap_bin:
            return inner, env
        cmd = [self._bwrap_bin, *_bwrap_flags(self._network_deny), *_HOST_RO_BIND_ARGS]
        cmd.extend(
            [
                "--tmpfs",
                "/tmp",
                "--proc",
                "/proc",
                "--dev",
                "/dev",
                "--ro-bind" if self._workspace_readonly else "--bind",
                str(self.workspace_dir),
                "/workspace",
                "--ro-bind",
                str(self.inputs_dir),
                "/input",
                "--ro-bind",
                str(self.skills_dir),
                "/skills",
                *[
                    arg
                    for name, host_dir in sorted(self._skill_mounts.items())
                    for arg in ("--ro-bind", str(host_dir), f"/skills/{name}")
                ],
                "--ro-bind",
                str(self.ctrl_dir),
                "/ctrl",
                "--chdir",
                cwd_inside,
                *inner,
            ]
        )
        return cmd, env

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
        if not isinstance(code, str) or not code.strip():
            raise ValueError("待执行的 Python 代码不能为空")
        if len(code.encode("utf-8")) > MAX_CODE_BYTES:
            raise ValueError("Python 代码不能超过 64 KiB")
        if timeout_seconds <= 0:
            raise ValueError("代码执行超时配置无效")

        started = time.perf_counter()
        cell_name = f"cell-{uuid4().hex}.py"
        cell_file = self.ctrl_dir / cell_name

        def _write_cell() -> None:
            cell_file.write_text(code, encoding="utf-8")

        await asyncio.to_thread(_write_cell)
        cell_arg = f"/ctrl/{cell_name}" if self._bwrap_mode == "full" else str(cell_file)
        cmd, proc_env = self._wrap_command([sys.executable, "-B", cell_arg], cwd_inside="/workspace")
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=None if self._bwrap_mode == "full" else str(self.workspace_dir),
                env=proc_env,
                preexec_fn=_make_rlimit_preexec(
                    timeout_seconds,
                    max_open_files=self._max_open_files,
                    max_file_bytes=self._max_workspace_bytes,
                ),
            )
            try:
                raw_out, raw_err = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
            except (TimeoutError, asyncio.CancelledError):
                with suppress(ProcessLookupError):
                    proc.kill()
                with suppress(Exception):
                    await asyncio.wait_for(proc.wait(), timeout=2)
                raise
        finally:
            with suppress(OSError):
                await asyncio.to_thread(cell_file.unlink, missing_ok=True)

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
        cleaned_cwd = (cwd or "/workspace").strip()
        if cleaned_cwd and cleaned_cwd not in {".", "/workspace", "/workspace/"}:
            rel_cwd = validate_sandbox_relpath(
                cleaned_cwd.removeprefix("/workspace/") if cleaned_cwd.startswith("/workspace/") else cleaned_cwd
            )
            host_cwd = self._safe_host_path(rel_cwd)
        else:
            host_cwd = self.workspace_dir
        cwd_inside = f"/workspace/{rel_cwd}" if rel_cwd else "/workspace"
        started = time.perf_counter()
        cmd, proc_env = self._wrap_command(["/bin/bash", "-c", command], cwd_inside=cwd_inside)
        if self._bwrap_mode != "full":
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
            cwd=None if self._bwrap_mode == "full" else str(host_cwd),
            env=proc_env,
            preexec_fn=_make_rlimit_preexec(
                timeout_seconds,
                max_open_files=self._max_open_files,
                max_file_bytes=self._max_workspace_bytes,
            ),
        )
        try:
            raw_out, raw_err = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
        except (TimeoutError, asyncio.CancelledError):
            with suppress(ProcessLookupError):
                proc.kill()
            with suppress(Exception):
                await asyncio.wait_for(proc.wait(), timeout=2)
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
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

        def _do() -> int:
            target = self._safe_host_path(rel_path)
            if target.is_dir():
                raise ValueError(f"目标路径已存在同名目录：{rel_path}")
            existing = target.lstat().st_size if target.exists() else 0
            entries = self._list_sync()
            total_bytes = sum(e.byte_size for e in entries)
            adding = 0 if target.exists() else 1
            new_size = (existing + len(data)) if append else len(data)
            if len(entries) + adding > self._max_workspace_files or total_bytes - existing + new_size > self._max_workspace_bytes:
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

    async def stat_entry(self, root: str, rel: str) -> tuple[bool, int | None] | None:
        """O(1) 单路径元信息探测，避免 exists/stat 退化为全量递归扫描。"""
        base_map = {"workspace": self.workspace_dir, "input": self.inputs_dir, "skills": self.skills_dir}
        base = base_map.get(root)
        if base is None:
            return None

        def _do() -> tuple[bool, int | None] | None:
            if root == "skills" and self._skill_mounts:
                parts = [p for p in rel.split("/") if p]
                if parts and parts[0] in self._skill_mounts:
                    mount_base = self._skill_mounts[parts[0]]
                    current = mount_base
                    for part in parts[1:]:
                        if part in {".", ".."} or part.startswith(".yp-"):
                            return None
                        candidate = current / part
                        if candidate.is_symlink():
                            return None
                        current = candidate
                    if not current.exists():
                        return None
                    resolved = current.resolve()
                    if not resolved.is_relative_to(mount_base):
                        return None
                    if current.is_dir():
                        return (True, None)
                    if current.is_file():
                        return (False, int(current.lstat().st_size))
                    return None
            resolved_base = base.resolve()
            current = resolved_base
            for part in rel.split("/"):
                if not part or part in {".", ".."} or part.startswith(".yp-"):
                    return None
                candidate = current / part
                if candidate.is_symlink():
                    return None
                current = candidate
            if not current.exists():
                return None
            resolved = current.resolve()
            if not resolved.is_relative_to(resolved_base) or resolved == resolved_base:
                return None
            if current.is_dir():
                return (True, None)
            if current.is_file():
                return (False, int(current.lstat().st_size))
            return None

        return await asyncio.to_thread(_do)

    async def delete_file(self, rel_path: str) -> None:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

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
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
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

    def _resolve_mounted_skill_path(self, clean_rel: str) -> Path | None:
        if not self._skill_mounts:
            return None
        parts = clean_rel.split("/", 1)
        if len(parts) != 2 or parts[0] not in self._skill_mounts:
            return None
        mount_base = self._skill_mounts[parts[0]]
        current = mount_base
        for part in parts[1].split("/"):
            candidate = current / part
            if candidate.is_symlink():
                raise ValueError("不允许访问或写入符号链接技能路径")
            current = candidate
        resolved = current.resolve()
        if not resolved.is_relative_to(mount_base) or resolved == mount_base:
            raise ValueError("目标路径超出 /skills 允许边界")
        return resolved

    async def read_skill_file(self, rel_path: str) -> bytes:
        def _do() -> bytes:
            clean = validate_skill_relpath(rel_path)
            mounted = self._resolve_mounted_skill_path(clean)
            target = mounted if mounted is not None else self._safe_skill_host_path(rel_path)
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
            by_path: dict[str, SandboxFileEntry] = {}
            if self.skills_dir.is_dir():
                base = self.skills_dir.resolve()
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
                            rel = full.relative_to(base).as_posix()
                            by_path[rel] = SandboxFileEntry(path=rel, byte_size=st.st_size, mtime_ns=int(st.st_mtime_ns))
            for skill_name, mount_base in sorted(self._skill_mounts.items()):
                if not mount_base.is_dir():
                    continue
                for dirpath, dirnames, filenames in os.walk(mount_base, followlinks=False):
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
                            rel = f"{skill_name}/{full.relative_to(mount_base).as_posix()}"
                            by_path[rel] = SandboxFileEntry(path=rel, byte_size=st.st_size, mtime_ns=int(st.st_mtime_ns))
            return [by_path[k] for k in sorted(by_path)]

        return await asyncio.to_thread(_do)

    async def export_workspace_tar_to_file(self, dest: Path) -> int:
        def _do() -> int:
            base = self.workspace_dir.resolve()
            count = 0
            total = 0
            with tarfile.open(dest, "w:gz") as archive:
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
                        rel = validate_sandbox_relpath(full.relative_to(base).as_posix())
                        try:
                            fd = os.open(full, os.O_RDONLY | os.O_NOFOLLOW)
                        except OSError:
                            continue
                        try:
                            st = os.fstat(fd)
                            if not stat.S_ISREG(st.st_mode):
                                continue
                            count += 1
                            total += int(st.st_size)
                            if count > MAX_WORKSPACE_FILES or total > MAX_WORKSPACE_BYTES:
                                raise ValueError("工作区快照超过文件数量或容量上限")
                            info = tarfile.TarInfo(name=rel)
                            info.size = int(st.st_size)
                            info.mode = 0o644
                            with os.fdopen(fd, "rb") as stream:
                                fd = -1
                                archive.addfile(info, stream)
                        finally:
                            if fd >= 0:
                                os.close(fd)
            return int(dest.stat().st_size)

        return await asyncio.to_thread(_do)

    async def import_workspace_tar_from_file(self, src: Path) -> None:
        def _do() -> None:
            try:
                if not src.is_file() or src.stat().st_size <= 0:
                    return
            except OSError:
                return
            count = 0
            total = 0
            with tarfile.open(src, "r:gz") as archive:
                for member in archive:
                    if member.isdir():
                        continue
                    if not member.isfile() or member.issym() or member.islnk():
                        raise ValueError(f"快照包含不允许的条目类型：{member.name}")
                    raw_name = member.name
                    while raw_name.startswith("./"):
                        raw_name = raw_name[2:]
                    if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
                        raise ValueError(f"快照路径非法：{member.name}")
                    clean = validate_sandbox_relpath(raw_name)
                    if member.size < 0 or member.size > MAX_WORKSPACE_BYTES:
                        raise ValueError(f"快照文件体积非法：{clean}")
                    count += 1
                    if count > MAX_WORKSPACE_FILES:
                        raise ValueError("工作区快照超过安全恢复容量上限")
                    stream = archive.extractfile(member)
                    if stream is None:
                        continue
                    target = self._safe_host_path(clean)
                    if target.is_dir():
                        raise ValueError(f"目标路径已存在同名目录：{clean}")
                    target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
                    tmp_target = target.parent / f".yp-tmp-{uuid4().hex}"
                    try:
                        with stream, tmp_target.open("wb") as out:
                            while True:
                                chunk = stream.read(65536)
                                if not chunk:
                                    break
                                total += len(chunk)
                                if total > MAX_WORKSPACE_BYTES:
                                    raise ValueError("工作区快照超过安全恢复容量上限")
                                out.write(chunk)
                        os.chmod(tmp_target, 0o644)
                        os.replace(tmp_target, target)
                    except BaseException:
                        with suppress(OSError):
                            tmp_target.unlink(missing_ok=True)
                        raise

        await asyncio.to_thread(_do)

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
        if not await asyncio.to_thread(self.root_dir.is_dir):
            raise FileNotFoundError(f"本地 bwrap 沙箱目录已不存在：{self.sandbox_id}")
        return None

    async def destroy(self) -> None:
        self._registry.pop(self.sandbox_id, None)
        if await asyncio.to_thread(self.root_dir.exists):
            with suppress(OSError):
                await asyncio.to_thread(remove_tree, self.root_dir)


class LocalBwrapBackend:
    backend_name = "bwrap"
    supports_native_skill_mounts = True
    supports_background_commands = False

    def __init__(self, settings: CodeSandboxSettings, *, allow_unsafe_fallback: bool = False) -> None:
        self._settings = settings
        self._allow_unsafe_fallback = allow_unsafe_fallback
        self._bwrap_bin = shutil.which("bwrap")
        self._bwrap_mode: str | None = None
        self._probe_lock = asyncio.Lock()
        self._instances: dict[str, LocalBwrapInstance] = {}

    async def _ensure_isolation_available(self) -> str:
        if self._bwrap_mode is None:
            async with self._probe_lock:
                if self._bwrap_mode is None:
                    self._bwrap_mode = await asyncio.to_thread(_probe_bwrap_mode, self._bwrap_bin)
        if self._bwrap_mode != "full" and not self._allow_unsafe_fallback:
            raise SandboxConfigurationError(
                "本地 bwrap 完整命名空间隔离不可用（拒绝降级为裸宿主机进程）；请安装或授权 bubblewrap，或切换 OpenSandbox 后端"
            )
        return self._bwrap_mode

    @property
    def supports_persistent_workspace_volumes(self) -> bool:
        return bool(self._settings.workspace_dir.strip())

    def _capabilities_for_mode(self, mode: str | None) -> BackendCapabilities:
        full_ns = mode == "full"
        if mode is None:
            full_ns = bool(self._bwrap_bin) or not self._allow_unsafe_fallback
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=full_ns or self._allow_unsafe_fallback,
            supports_readonly_input=True,
            supports_network_deny=full_ns,
            supports_native_skill_mounts=True,
            supports_persistent_workspace_volumes=self.supports_persistent_workspace_volumes,
            supports_background_commands=False,
            supports_pid_isolation=full_ns,
            supports_resource_limits=True,
            supports_mount_plan=True,
        )

    @property
    def capabilities(self) -> BackendCapabilities:
        return self._capabilities_for_mode(self._bwrap_mode)

    def resolve_workspace_host_dir(self, scope_key: str) -> Path | None:
        if not self.supports_persistent_workspace_volumes:
            return None
        return Path(self._settings.workspace_dir.strip()).expanduser() / scope_workspace_subpath(scope_key)

    def _base_root(self) -> Path:
        root = resolve_sandbox_root(self._settings.storage_dir) / "bwrap-instances"
        root.mkdir(mode=0o755, parents=True, exist_ok=True)
        return root

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts: Sequence[SandboxSkillMount] = (),
        resource_spec: SandboxResourceSpec | None = None,
        lease_id: int | None = None,
        workspace_readonly: bool = False,
        workspace_source_scope_key: str | None = None,
        mount_plan: MountPlan | None = None,
        provisioning_identity: ProvisioningIdentity | None = None,
    ) -> LocalBwrapInstance:
        del ttl_seconds, resource_spec, lease_id
        mode = await self._ensure_isolation_available()
        if mount_plan is not None:
            validate_mount_plan_against_capabilities(mount_plan, self._capabilities_for_mode(mode))
            eff_readonly = mount_plan.workspace_mount.read_only
            eff_network_deny = mount_plan.network_deny
            eff_skill_mounts: Sequence[SandboxSkillMount] = mount_plan.skill_mounts or skill_mounts
            eff_source_scope = mount_plan.workspace_source_scope_key or workspace_source_scope_key
            eff_max_bytes = mount_plan.limits.max_workspace_bytes
            eff_max_files = mount_plan.limits.max_workspace_files
            eff_max_nofile = mount_plan.limits.max_open_files
        else:
            eff_readonly = workspace_readonly
            eff_network_deny = self._settings.enable_network_deny_policy
            eff_skill_mounts = skill_mounts
            eff_source_scope = workspace_source_scope_key
            eff_max_bytes = self._settings.workspace_max_bytes
            eff_max_files = self._settings.workspace_max_files
            eff_max_nofile = _CHILD_MAX_NOFILE
            if eff_network_deny and mode != "full":
                raise SandboxConfigurationError(
                    "沙箱后端 bwrap 无法满足无外网隔离约束（network_deny=True），拒绝降级启动"
                )
        sid = f"bwrap-{uuid4().hex}"
        persistent_ws_dir = self.resolve_workspace_host_dir(eff_source_scope or scope_key)

        def _create_sync() -> LocalBwrapInstance:
            root_dir = self._base_root() / sid
            effective_ws_dir = persistent_ws_dir
            if eff_readonly and effective_ws_dir is not None and not effective_ws_dir.exists():
                effective_ws_dir = None
            return LocalBwrapInstance(
                sid,
                root_dir,
                bwrap_bin=self._bwrap_bin,
                bwrap_mode=mode,
                registry=self._instances,
                network_deny=eff_network_deny,
                skill_mounts=eff_skill_mounts,
                workspace_dir=effective_ws_dir,
                workspace_readonly=eff_readonly,
                max_workspace_bytes=eff_max_bytes,
                max_workspace_files=eff_max_files,
                max_open_files=eff_max_nofile,
                mount_plan=mount_plan,
                provisioning_identity=provisioning_identity,
            )

        inst = await asyncio.to_thread(_create_sync)
        self._instances[sid] = inst
        return inst

    async def connect_session_sandbox(self, sandbox_id: str) -> LocalBwrapInstance | None:
        mode = await self._ensure_isolation_available()
        if not isinstance(sandbox_id, str) or not _BWRAP_ID_RE.fullmatch(sandbox_id):
            return None
        inst = self._instances.get(sandbox_id)
        if inst is not None and await asyncio.to_thread(inst.root_dir.is_dir):
            return inst

        def _connect_sync() -> LocalBwrapInstance | None:
            base = self._base_root().resolve()
            candidate = base / sandbox_id
            if candidate.is_dir() and not candidate.is_symlink() and candidate.resolve().is_relative_to(base):
                return LocalBwrapInstance(
                    sandbox_id,
                    candidate,
                    bwrap_bin=self._bwrap_bin,
                    bwrap_mode=mode,
                    registry=self._instances,
                    network_deny=self._settings.enable_network_deny_policy,
                )
            return None

        inst = await asyncio.to_thread(_connect_sync)
        if inst is not None:
            self._instances[sandbox_id] = inst
        return inst

    async def aclose(self) -> None:
        # 保留持久化会话目录（由休眠/销毁租约流程按 DB 状态回收）
        self._instances.clear()
