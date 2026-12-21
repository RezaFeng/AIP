# -*- coding: utf-8 -*-
"""基于 bubblewrap 的本地命名空间隔离沙箱后端。"""

from __future__ import annotations
import asyncio
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import time
from uuid import uuid4
from app.core.settings import CodeSandboxSettings, resolve_sandbox_root
from app.services.sandbox.compute import ComputeExecRequest, ComputeInstance, ComputeInstanceStatus, SandboxExecResult
import app.services.sandbox.mounts as _sm
from app.services.sandbox.storage import LocalPosixWorkspaceStorage, WorkspacePathLockRegistry

_BASE_BWRAP_FLAGS = ("--unshare-pid", "--unshare-ipc", "--unshare-uts", "--die-with-parent", "--new-session")
_FULL_BWRAP_FLAGS = (*_BASE_BWRAP_FLAGS, "--unshare-net")
_CHILD_MAX_NOFILE, _CHILD_MAX_NPROC, _DEFAULT_TMP_MAX_BYTES = 512, 256, 256 * 1024 * 1024
_BWRAP_ID_RE, _VENV = re.compile(r"^bwrap-[0-9a-f]{32}$"), Path(sys.prefix).resolve()
_HOST_RO_BIND_ARGS: tuple[str, ...] = tuple(a for p in ("/usr", "/bin", "/lib", "/lib64", "/etc", "/opt") if Path(p).exists() for a in ("--ro-bind", p, p)) + (
    ("--ro-bind", str(_VENV), str(_VENV)) if _VENV.exists() and not str(_VENV).startswith(("/usr", "/opt")) else ()
)


def _probe_bwrap_mode(bwrap_bin: str | None) -> str:
    if not bwrap_bin:
        return "none"
    binds = [a for p in ("/usr", "/bin", "/lib", "/lib64", "/etc") if Path(p).exists() for a in ("--ro-bind", p, p)]
    cmd = [bwrap_bin, *_FULL_BWRAP_FLAGS, *binds, "--size", str(_DEFAULT_TMP_MAX_BYTES), "--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev", "/bin/true"]
    with suppress(Exception):
        return "full" if subprocess.run(cmd, capture_output=True, timeout=5, check=False).returncode == 0 else "none"
    return "none"


def _make_rlimit_preexec(
    timeout_s: int, *, max_open_files: int = _CHILD_MAX_NOFILE, max_file_bytes: int = 256 * 1024 * 1024, max_processes: int = _CHILD_MAX_NPROC
) -> Callable[[], None]:
    tasks, uid = 0, os.getuid()
    with suppress(OSError):
        for e in os.scandir("/proc"):
            with suppress(OSError):
                if e.name.isdigit() and e.stat().st_uid == uid:
                    tasks += len(os.listdir(f"/proc/{e.name}/task"))
    lims = (
        (resource.RLIMIT_NOFILE, max(64, max_open_files)),
        (resource.RLIMIT_FSIZE, max(1024, max_file_bytes)),
        (resource.RLIMIT_NPROC, tasks + max(64, max_processes)),
        (resource.RLIMIT_CPU, max(1, timeout_s + 5)),
    )

    def _apply() -> None:
        for kind, val in lims:
            with suppress(OSError, ValueError):
                _, hard = resource.getrlimit(kind)
                resource.setrlimit(kind, (val if hard == resource.RLIM_INFINITY else min(val, hard), hard))

    return _apply


@dataclass(slots=True)
class _BwrapMountState:
    scope_key: str
    root_dir: Path
    skill_mounts: dict[str, Path]
    workspace_readonly: bool
    network_deny: bool
    max_workspace_bytes: int
    max_workspace_files: int
    rlimits: tuple[int, int, int] = (_CHILD_MAX_NOFILE, _CHILD_MAX_NPROC, _DEFAULT_TMP_MAX_BYTES)
    mount_plan: _sm.MountPlan | None = None
    provisioning_identity: _sm.ProvisioningIdentity | None = None

    @property
    def workspace_dir(self) -> Path:
        return self.root_dir / "workspace"


class LocalBwrapComputeInstance:
    def __init__(
        self, instance_id: str, state: _BwrapMountState, *, bwrap_bin: str | None, bwrap_mode: str, registry: dict[str, LocalBwrapComputeInstance]
    ) -> None:
        self.instance_id, self._state, self._bwrap_bin, self._bwrap_mode, self._registry = instance_id, state, bwrap_bin, bwrap_mode, registry
        self._active_procs: dict[str, asyncio.subprocess.Process] = {}
        self._destroyed = False
        for name in ("input", "skills", "ctrl", "workspace", *(("workspace/output",) if not state.workspace_readonly else ())):
            (state.root_dir / name).mkdir(mode=0o755, parents=True, exist_ok=True)

    def _safe_cwd(self, raw: str) -> tuple[str, Path]:
        ws, cleaned = self._state.root_dir / "workspace", (raw or "/workspace").strip()
        if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
            return "/workspace", ws
        rel, base, cur = _sm.validate_sandbox_relpath(cleaned.removeprefix("/workspace/")), ws.resolve(), ws.resolve()
        for part in rel.split("/"):
            if (cur := cur / part).is_symlink():
                raise ValueError("不允许访问符号链接工作目录")
        if not (resolved := cur.resolve()).is_relative_to(base) or resolved == base:
            raise ValueError("目标工作目录超出 /workspace 允许边界")
        return f"/workspace/{rel}", resolved

    def _wrap_command(self, inner: list[str], *, cwd_inside: str) -> tuple[list[str], dict[str, str]]:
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
        st, r = self._state, self._state.root_dir
        sk_binds = [a for n, hd in sorted(st.skill_mounts.items()) for a in ("--ro-bind", str(hd), f"/skills/{n}")]
        return [
            self._bwrap_bin,
            *(_FULL_BWRAP_FLAGS if st.network_deny else _BASE_BWRAP_FLAGS),
            *_HOST_RO_BIND_ARGS,
            "--size",
            str(max(16 * 1024 * 1024, int(st.rlimits[2]))),
            "--tmpfs",
            "/tmp",
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--ro-bind" if st.workspace_readonly else "--bind",
            str(r / "workspace"),
            "/workspace",
            "--ro-bind",
            str(r / "input"),
            "/input",
            "--ro-bind",
            str(r / "skills"),
            "/skills",
            *sk_binds,
            "--ro-bind",
            str(r / "ctrl"),
            "/ctrl",
            "--chdir",
            cwd_inside,
            *inner,
        ], env

    async def execute(self, request: ComputeExecRequest) -> SandboxExecResult:
        if request.timeout_seconds <= 0 or not isinstance(request.source, str) or not request.source.strip():
            raise ValueError("执行参数或待执行代码/命令无效")
        exec_key, started, cell_file, r, full = request.execution_id or uuid4().hex, time.perf_counter(), None, self._state.root_dir, self._bwrap_mode == "full"
        cwd_inside, host_cwd = self._safe_cwd(request.cwd)
        if request.language == "python":
            if len(request.source.encode("utf-8")) > _sm.MAX_CODE_BYTES:
                raise ValueError("Python 代码不能超过 64 KiB")
            cell_file = r / "ctrl" / (cell_name := f"cell-{uuid4().hex}.py")
            await asyncio.to_thread(cell_file.write_text, request.source, "utf-8")
            cmd, proc_env = self._wrap_command([sys.executable, "-B", f"/ctrl/{cell_name}" if full else str(cell_file)], cwd_inside=cwd_inside)
        elif request.language == "bash":
            if len(request.source.encode("utf-8")) > _sm.MAX_COMMAND_BYTES:
                raise ValueError("Bash 命令不能超过 16 KiB")
            cmd, proc_env = self._wrap_command(["/bin/bash", "-c", request.source], cwd_inside=cwd_inside)
            if not full:
                proc_env.update({"WORKSPACE_DIR": str(r / "workspace"), "INPUT_DIR": str(r / "input"), "SKILLS_DIR": str(r / "skills")})
        else:
            raise ValueError(f"不支持的计算执行语言：{request.language}")
        if request.env:
            proc_env.update(request.env)
        try:
            preexec = _make_rlimit_preexec(
                request.timeout_seconds,
                max_open_files=self._state.rlimits[0],
                max_file_bytes=self._state.max_workspace_bytes,
                max_processes=self._state.rlimits[1],
            )
            proc = await asyncio.create_subprocess_exec(
                *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, cwd=None if full else str(host_cwd), env=proc_env, preexec_fn=preexec
            )
            self._active_procs[exec_key] = proc
            try:
                raw_out, raw_err = await asyncio.wait_for(proc.communicate(), timeout=request.timeout_seconds)
            except (TimeoutError, asyncio.CancelledError):
                with suppress(ProcessLookupError):
                    proc.kill()
                with suppress(Exception):
                    await asyncio.wait_for(proc.wait(), timeout=2)
                raise
            finally:
                self._active_procs.pop(exec_key, None)
        finally:
            if cell_file is not None:
                with suppress(OSError):
                    await asyncio.to_thread(cell_file.unlink, missing_ok=True)
        out_t, out_tr = _sm.truncate_text(raw_out.decode("utf-8", errors="replace"), _sm.MAX_STDOUT_BYTES)
        err_t, err_tr = _sm.truncate_text(raw_err.decode("utf-8", errors="replace"), _sm.MAX_STDERR_BYTES)
        return SandboxExecResult(
            proc.returncode if proc.returncode is not None else 1, out_t, err_t, out_tr, err_tr, max(1, int((time.perf_counter() - started) * 1000))
        )

    async def cancel(self, execution_id: str | None = None) -> bool:
        targets = ([p] if (p := self._active_procs.get(execution_id)) else []) if execution_id is not None else list(self._active_procs.values())
        cancelled = False
        for proc in targets:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                    cancelled = True
        return cancelled

    async def inspect(self) -> ComputeInstanceStatus:
        alive, ident, plan = (
            (not self._destroyed and await asyncio.to_thread(self._state.root_dir.is_dir)),
            self._state.provisioning_identity,
            self._state.mount_plan,
        )
        return ComputeInstanceStatus(
            self.instance_id,
            "bwrap",
            "running" if alive else "stopped",
            self._state.workspace_readonly,
            self._state.network_deny,
            ident.generation if ident else None,
            ident.creation_marker if ident else None,
            False,
            float(plan.resource_spec.cpus) if plan else None,
            int(plan.resource_spec.memory_mib) if plan else None,
            tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in plan.skill_mounts)) if plan else None,
        )

    async def destroy(self) -> None:
        self._destroyed = True
        await self.cancel(None)
        self._registry.pop(self.instance_id, None)
        with suppress(OSError):
            if await asyncio.to_thread(self._state.root_dir.exists):
                await asyncio.to_thread(_sm.remove_tree, self._state.root_dir)


class LocalBwrapBackend:
    backend_name, supports_native_skill_mounts, supports_background_commands = "bwrap", True, False

    def __init__(self, settings: CodeSandboxSettings, *, allow_unsafe_fallback: bool = False) -> None:
        self._settings, self._allow_unsafe_fallback = settings, allow_unsafe_fallback
        self._bwrap_bin, self._bwrap_mode, self._probe_lock = shutil.which("bwrap"), None, asyncio.Lock()
        self._instances: dict[str, LocalBwrapComputeInstance] = {}

    async def _ensure_isolation(self) -> str:
        if self._bwrap_mode is None:
            async with self._probe_lock:
                if self._bwrap_mode is None:
                    self._bwrap_mode = await asyncio.to_thread(_probe_bwrap_mode, self._bwrap_bin)
        if self._bwrap_mode != "full" and not self._allow_unsafe_fallback:
            raise _sm.SandboxConfigurationError("本地 bwrap 完整命名空间隔离不可用（拒绝降级为裸宿主机进程）；请安装 bubblewrap 或切换 OpenSandbox")
        return self._bwrap_mode

    def _caps(self, mode: str | None) -> _sm.BackendCapabilities:
        full_ns = (mode == "full") if mode is not None else (bool(self._bwrap_bin) or not self._allow_unsafe_fallback)
        return _sm.BackendCapabilities(self.backend_name, full_ns or self._allow_unsafe_fallback, True, full_ns, True, supports_pid_isolation=full_ns)

    @property
    def capabilities(self) -> _sm.BackendCapabilities:
        return self._caps(self._bwrap_mode)

    def _base_root(self) -> Path:
        (root := resolve_sandbox_root(self._settings.storage_dir) / "bwrap-instances").mkdir(mode=0o755, parents=True, exist_ok=True)
        return root

    def _build_bwrap_instance(
        self,
        sid: str,
        root_dir: Path,
        *,
        mode: str,
        mount_plan: _sm.MountPlan | None,
        contract: _sm.ProvisionedSandboxContract | None = None,
        identity: _sm.ProvisioningIdentity | None = None,
    ) -> LocalBwrapComputeInstance:
        lim = mount_plan.limits if mount_plan else None
        max_b = lim.max_workspace_bytes if lim else self._settings.workspace_max_bytes
        ro = bool(contract.workspace_readonly) if contract else bool(mount_plan.workspace_mount.read_only if mount_plan else False)
        net = bool(contract.network_deny) if contract else bool(mount_plan.network_deny if mount_plan else self._settings.enable_network_deny_policy)
        rlims = (
            lim.max_open_files if lim else _CHILD_MAX_NOFILE,
            lim.max_processes if lim else _CHILD_MAX_NPROC,
            lim.tmp_max_bytes if lim else min(max(64 * 1024 * 1024, int(max_b)), 1024 * 1024 * 1024),
        )
        state = _BwrapMountState(
            contract.scope_key if contract else (mount_plan.scope_key if mount_plan else sid),
            root_dir,
            {m.name: m.host_dir.resolve() for m in mount_plan.skill_mounts} if mount_plan else {},
            ro,
            net,
            max_b,
            lim.max_workspace_files if lim else self._settings.workspace_max_files,
            rlims,
            mount_plan if (identity is not None or contract is not None) else None,
            identity,
        )
        return LocalBwrapComputeInstance(sid, state, bwrap_bin=self._bwrap_bin, bwrap_mode=mode, registry=self._instances)

    async def provision(
        self, mount_plan: _sm.MountPlan, identity: _sm.ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800
    ) -> LocalBwrapComputeInstance:
        del ttl_seconds
        mode, sid = await self._ensure_isolation(), f"bwrap-{uuid4().hex}"
        _sm.validate_mount_plan_against_capabilities(mount_plan, self._caps(mode))
        self._instances[sid] = (
            inst := await asyncio.to_thread(
                lambda: self._build_bwrap_instance(sid, self._base_root() / sid, mode=mode, mount_plan=mount_plan, identity=identity)
            )
        )
        return inst

    async def connect(
        self, instance_id: str, *, provisioned_contract: _sm.ProvisionedSandboxContract | None = None, mount_plan: _sm.MountPlan | None = None
    ) -> LocalBwrapComputeInstance | None:
        mode = await self._ensure_isolation()
        if not isinstance(instance_id, str) or not _BWRAP_ID_RE.fullmatch(instance_id):
            return None
        if (inst := self._instances.get(instance_id)) is not None and await asyncio.to_thread(inst._state.root_dir.is_dir):
            return inst

        def _connect() -> LocalBwrapComputeInstance | None:
            base, cand = self._base_root().resolve(), self._base_root().resolve() / instance_id
            if cand.is_dir() and not cand.is_symlink() and cand.resolve().is_relative_to(base):
                return self._build_bwrap_instance(instance_id, cand, mode=mode, mount_plan=mount_plan, contract=provisioned_contract)
            return None

        if (inst := await asyncio.to_thread(_connect)) is not None:
            self._instances[instance_id] = inst
        return inst

    def _as_bwrap(self, instance: ComputeInstance) -> LocalBwrapComputeInstance:
        if not isinstance(instance, LocalBwrapComputeInstance):
            raise TypeError(f"期望 LocalBwrapComputeInstance，收到 {type(instance).__name__}")
        return instance

    def open_workspace_storage(
        self, instance: ComputeInstance, *, scope_key: str | None = None, lock_registry: WorkspacePathLockRegistry | None = None
    ) -> LocalPosixWorkspaceStorage:
        st, r = (inst := self._as_bwrap(instance))._state, inst._state.root_dir
        return LocalPosixWorkspaceStorage(
            scope_key=scope_key or st.scope_key,
            workspace_dir=r / "workspace",
            inputs_dir=r / "input",
            skills_dir=r / "skills",
            skill_mounts=st.skill_mounts,
            workspace_readonly=st.workspace_readonly,
            max_workspace_bytes=st.max_workspace_bytes,
            max_workspace_files=st.max_workspace_files,
            lock_registry=lock_registry,
        )

    async def renew_instance(self, instance: ComputeInstance, ttl_seconds: int) -> None:
        del ttl_seconds
        if not await asyncio.to_thread(self._as_bwrap(instance)._state.root_dir.is_dir):
            raise FileNotFoundError(f"本地 bwrap 沙箱目录已不存在：{instance.instance_id}")

    async def aclose(self) -> None:
        self._instances.clear()
