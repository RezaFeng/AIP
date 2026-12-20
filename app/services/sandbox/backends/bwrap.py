from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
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
from app.services.sandbox.compute import (
    ComputeExecRequest,
    ComputeInstance,
    ComputeInstanceStatus,
    SandboxExecResult,
)
from app.services.sandbox.mounts import (
    MAX_CODE_BYTES,
    MAX_COMMAND_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    MAX_WORKSPACE_BYTES,
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxSkillMount,
    remove_tree,
    scope_workspace_subpath,
    truncate_text,
    validate_mount_plan_against_capabilities,
    validate_sandbox_relpath,
)
from app.services.sandbox.storage import LocalWorkspaceStorageAdapter, WorkspacePathLockRegistry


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
_CHILD_MAX_NPROC = 256
_DEFAULT_TMP_MAX_BYTES = 256 * 1024 * 1024
_BWRAP_ID_RE = re.compile(r"^bwrap-[0-9a-f]{32}$")


def _current_uid_task_count() -> int:
    """估算当前宿主机同 UID 活跃线程数，避免 Linux per-UID RLIMIT_NPROC 低于宿主已有线程时误伤 bwrap 自身 clone。"""
    try:
        uid = os.getuid()
        total = 0
        with os.scandir("/proc") as entries:
            for entry in entries:
                if not entry.name.isdigit():
                    continue
                try:
                    if entry.stat().st_uid != uid:
                        continue
                    total += len(os.listdir(f"/proc/{entry.name}/task"))
                except OSError:
                    continue
        return total
    except OSError:
        return 0


def _probe_bwrap_mode(bwrap_bin: str | None) -> str:
    if not bwrap_bin:
        return "none"
    cmd = [bwrap_bin, *_FULL_BWRAP_FLAGS]
    for sysdir in ("/usr", "/bin", "/lib", "/lib64", "/etc"):
        if Path(sysdir).exists():
            cmd.extend(["--ro-bind", sysdir, sysdir])
    cmd.extend(["--size", str(_DEFAULT_TMP_MAX_BYTES), "--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev", "/bin/true"])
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
    max_processes: int = _CHILD_MAX_NPROC,
) -> Callable[[], None]:
    # 注意：刻意不设 RLIMIT_AS，因 OpenBLAS/PyMuPDF 虚拟内存映射常超过 1 GiB，设低会直接触发 MemoryError；
    # RLIMIT_NPROC 在 Linux 下按真实 UID 全局计数，结合当前 UID 活跃任务数留出受控增量上限以防 fork 炸弹同时不误伤 bwrap 自身。
    cpu_limit = max(1, int(timeout_seconds) + 5)
    nproc_budget = max(64, int(max_processes))
    nproc_limit = _current_uid_task_count() + nproc_budget

    def _apply_limits() -> None:
        for limit_kind, desired in (
            (resource.RLIMIT_NOFILE, max(64, int(max_open_files))),
            (resource.RLIMIT_FSIZE, max(1024, int(max_file_bytes))),
            (resource.RLIMIT_NPROC, nproc_limit),
            (resource.RLIMIT_CPU, cpu_limit),
        ):
            with suppress(OSError, ValueError):
                _, hard = resource.getrlimit(limit_kind)
                target = desired if hard == resource.RLIM_INFINITY else min(desired, hard)
                resource.setrlimit(limit_kind, (target, hard))

    return _apply_limits


@dataclass(slots=True)
class _BwrapMountState:
    """内部受控宿主机挂载目录描述，仅由 LocalBwrapComputeInstance 与 LocalBwrapBackend.open_workspace_storage 共享。"""

    scope_key: str
    root_dir: Path
    workspace_dir: Path
    inputs_dir: Path
    skills_dir: Path
    ctrl_dir: Path
    skill_mounts: dict[str, Path]
    workspace_readonly: bool
    network_deny: bool
    max_workspace_bytes: int
    max_workspace_files: int
    max_open_files: int
    has_persistent_workspace: bool
    max_processes: int = _CHILD_MAX_NPROC
    tmp_max_bytes: int = _DEFAULT_TMP_MAX_BYTES
    mount_plan: MountPlan | None = None
    provisioning_identity: ProvisioningIdentity | None = None


class LocalBwrapComputeInstance:
    """基于 bubblewrap 命名空间隔离的纯计算实例（严格仅暴露 execute / cancel / inspect / destroy 四个核心方法）。"""

    def __init__(
        self,
        instance_id: str,
        state: _BwrapMountState,
        *,
        bwrap_bin: str | None,
        bwrap_mode: str,
        registry: dict[str, "LocalBwrapComputeInstance"],
    ) -> None:
        self.instance_id = instance_id
        self._state = state
        self._bwrap_bin = bwrap_bin
        self._bwrap_mode = bwrap_mode
        self._registry = registry
        self._active_procs: dict[str, asyncio.subprocess.Process] = {}
        self._destroyed = False

        dirs_to_create: list[Path] = [state.inputs_dir, state.skills_dir, state.ctrl_dir]
        if state.workspace_readonly:
            if not state.has_persistent_workspace:
                dirs_to_create.append(state.workspace_dir)
        else:
            dirs_to_create.extend((state.workspace_dir, state.workspace_dir / "output"))
        for d in dirs_to_create:
            d.mkdir(mode=0o755, parents=True, exist_ok=True)

    def _safe_workspace_cwd(self, raw_cwd: str) -> tuple[str, Path]:
        cleaned = (raw_cwd or "/workspace").strip()
        if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
            return "/workspace", self._state.workspace_dir
        rel = validate_sandbox_relpath(
            cleaned.removeprefix("/workspace/") if cleaned.startswith("/workspace/") else cleaned
        )
        base = self._state.workspace_dir.resolve()
        current = base
        for part in rel.split("/"):
            candidate = current / part
            if candidate.is_symlink():
                raise ValueError("不允许访问符号链接工作目录")
            current = candidate
        resolved = current.resolve()
        if not resolved.is_relative_to(base) or resolved == base:
            raise ValueError("目标工作目录超出 /workspace 允许边界")
        return f"/workspace/{rel}", resolved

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
        cmd = [self._bwrap_bin, *_bwrap_flags(self._state.network_deny), *_HOST_RO_BIND_ARGS]
        cmd.extend(
            [
                "--size",
                str(max(16 * 1024 * 1024, int(self._state.tmp_max_bytes))),
                "--tmpfs",
                "/tmp",
                "--proc",
                "/proc",
                "--dev",
                "/dev",
                "--ro-bind" if self._state.workspace_readonly else "--bind",
                str(self._state.workspace_dir),
                "/workspace",
                "--ro-bind",
                str(self._state.inputs_dir),
                "/input",
                "--ro-bind",
                str(self._state.skills_dir),
                "/skills",
                *[
                    arg
                    for name, host_dir in sorted(self._state.skill_mounts.items())
                    for arg in ("--ro-bind", str(host_dir), f"/skills/{name}")
                ],
                "--ro-bind",
                str(self._state.ctrl_dir),
                "/ctrl",
                "--chdir",
                cwd_inside,
                *inner,
            ]
        )
        return cmd, env

    async def execute(self, request: ComputeExecRequest) -> SandboxExecResult:
        if request.timeout_seconds <= 0:
            raise ValueError("执行超时配置无效")
        exec_key = request.execution_id or uuid4().hex
        started = time.perf_counter()
        cell_file: Path | None = None

        if request.language == "python":
            if not isinstance(request.source, str) or not request.source.strip():
                raise ValueError("待执行的 Python 代码不能为空")
            if len(request.source.encode("utf-8")) > MAX_CODE_BYTES:
                raise ValueError("Python 代码不能超过 64 KiB")
            cell_name = f"cell-{uuid4().hex}.py"
            cell_file = self._state.ctrl_dir / cell_name
            await asyncio.to_thread(cell_file.write_text, request.source, "utf-8")
            cell_arg = f"/ctrl/{cell_name}" if self._bwrap_mode == "full" else str(cell_file)
            cwd_inside, host_cwd = self._safe_workspace_cwd(request.cwd)
            cmd, proc_env = self._wrap_command([sys.executable, "-B", cell_arg], cwd_inside=cwd_inside)
        elif request.language == "bash":
            if not isinstance(request.source, str) or not request.source.strip():
                raise ValueError("待执行的 Bash 命令不能为空")
            if len(request.source.encode("utf-8")) > MAX_COMMAND_BYTES:
                raise ValueError("Bash 命令不能超过 16 KiB")
            cwd_inside, host_cwd = self._safe_workspace_cwd(request.cwd)
            cmd, proc_env = self._wrap_command(["/bin/bash", "-c", request.source], cwd_inside=cwd_inside)
            if self._bwrap_mode != "full":
                proc_env.update(
                    {
                        "WORKSPACE_DIR": str(self._state.workspace_dir),
                        "INPUT_DIR": str(self._state.inputs_dir),
                        "SKILLS_DIR": str(self._state.skills_dir),
                    }
                )
        else:
            raise ValueError(f"不支持的计算执行语言：{request.language}")

        if request.env:
            proc_env.update(dict(request.env))

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=None if self._bwrap_mode == "full" else str(host_cwd),
                env=proc_env,
                preexec_fn=_make_rlimit_preexec(
                    request.timeout_seconds,
                    max_open_files=self._state.max_open_files,
                    max_file_bytes=self._state.max_workspace_bytes,
                    max_processes=self._state.max_processes,
                ),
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

    async def cancel(self, execution_id: str | None = None) -> bool:
        if execution_id is not None:
            targets = [proc] if (proc := self._active_procs.get(execution_id)) is not None else []
        else:
            targets = list(self._active_procs.values())
        cancelled_any = False
        for proc in targets:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                    cancelled_any = True
        return cancelled_any

    async def inspect(self) -> ComputeInstanceStatus:
        alive = not self._destroyed and await asyncio.to_thread(self._state.root_dir.is_dir)
        ident = self._state.provisioning_identity
        plan = self._state.mount_plan
        proven_cpus = float(plan.resource_spec.cpus) if plan is not None else None
        proven_mem = int(plan.resource_spec.memory_mib) if plan is not None else None
        proven_skills = (
            tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in plan.skill_mounts))
            if plan is not None
            else None
        )
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="bwrap",
            state="running" if alive else "stopped",
            workspace_readonly=self._state.workspace_readonly,
            network_deny=self._state.network_deny,
            provisioning_generation=ident.generation if ident is not None else None,
            creation_marker=ident.creation_marker if ident is not None else None,
            has_persistent_workspace=self._state.has_persistent_workspace,
            cpus=proven_cpus,
            memory_mib=proven_mem,
            skill_mount_hashes=proven_skills,
        )

    async def destroy(self) -> None:
        self._destroyed = True
        await self.cancel(None)
        self._registry.pop(self.instance_id, None)
        if await asyncio.to_thread(self._state.root_dir.exists):
            with suppress(OSError):
                await asyncio.to_thread(remove_tree, self._state.root_dir)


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
        self._instances: dict[str, LocalBwrapComputeInstance] = {}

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
            supports_resource_limits=False,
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

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> LocalBwrapComputeInstance:
        del ttl_seconds
        mode = await self._ensure_isolation_available()
        validate_mount_plan_against_capabilities(mount_plan, self._capabilities_for_mode(mode))
        eff_readonly = mount_plan.workspace_mount.read_only
        eff_network_deny = mount_plan.network_deny
        eff_skill_mounts: Sequence[SandboxSkillMount] = mount_plan.skill_mounts
        eff_source_scope = mount_plan.workspace_source_scope_key or mount_plan.scope_key
        eff_max_bytes = mount_plan.limits.max_workspace_bytes
        eff_max_files = mount_plan.limits.max_workspace_files
        eff_max_nofile = mount_plan.limits.max_open_files
        eff_max_nproc = mount_plan.limits.max_processes
        eff_tmp_max_bytes = mount_plan.limits.tmp_max_bytes

        sid = f"bwrap-{uuid4().hex}"
        persistent_ws_dir = self.resolve_workspace_host_dir(eff_source_scope)

        def _create_sync() -> LocalBwrapComputeInstance:
            root_dir = self._base_root() / sid
            effective_ws_dir = persistent_ws_dir
            has_persistent = effective_ws_dir is not None
            if eff_readonly and effective_ws_dir is not None and not effective_ws_dir.exists():
                effective_ws_dir = None
                has_persistent = False
            ws_dir = effective_ws_dir if effective_ws_dir is not None else (root_dir / "workspace")
            state = _BwrapMountState(
                scope_key=mount_plan.scope_key,
                root_dir=root_dir,
                workspace_dir=ws_dir,
                inputs_dir=root_dir / "input",
                skills_dir=root_dir / "skills",
                ctrl_dir=root_dir / "ctrl",
                skill_mounts={mount.name: mount.host_dir.resolve() for mount in eff_skill_mounts},
                workspace_readonly=eff_readonly,
                network_deny=eff_network_deny,
                max_workspace_bytes=eff_max_bytes,
                max_workspace_files=eff_max_files,
                max_open_files=eff_max_nofile,
                has_persistent_workspace=has_persistent,
                max_processes=eff_max_nproc,
                tmp_max_bytes=eff_tmp_max_bytes,
                mount_plan=mount_plan,
                provisioning_identity=identity,
            )
            return LocalBwrapComputeInstance(
                sid,
                state,
                bwrap_bin=self._bwrap_bin,
                bwrap_mode=mode,
                registry=self._instances,
            )

        inst = await asyncio.to_thread(_create_sync)
        self._instances[sid] = inst
        return inst

    async def connect(
        self,
        instance_id: str,
        *,
        provisioned_contract: ProvisionedSandboxContract | None = None,
        mount_plan: MountPlan | None = None,
    ) -> LocalBwrapComputeInstance | None:
        mode = await self._ensure_isolation_available()
        if not isinstance(instance_id, str) or not _BWRAP_ID_RE.fullmatch(instance_id):
            return None
        inst = self._instances.get(instance_id)
        if inst is not None and await asyncio.to_thread(inst._state.root_dir.is_dir):
            return inst

        eff_readonly = (
            bool(provisioned_contract.workspace_readonly)
            if provisioned_contract is not None
            else (bool(mount_plan.workspace_mount.read_only) if mount_plan is not None else False)
        )
        eff_network_deny = (
            bool(provisioned_contract.network_deny)
            if provisioned_contract is not None
            else (bool(mount_plan.network_deny) if mount_plan is not None else self._settings.enable_network_deny_policy)
        )
        eff_scope_key = (
            provisioned_contract.scope_key
            if provisioned_contract is not None
            else (mount_plan.scope_key if mount_plan is not None else instance_id)
        )
        eff_source_scope = (
            (mount_plan.workspace_source_scope_key or mount_plan.scope_key)
            if mount_plan is not None
            else (provisioned_contract.scope_key if provisioned_contract is not None else None)
        )
        eff_skill_mounts = (
            {mount.name: mount.host_dir.resolve() for mount in mount_plan.skill_mounts}
            if mount_plan is not None
            else {}
        )
        eff_max_bytes = (
            mount_plan.limits.max_workspace_bytes if mount_plan is not None else self._settings.workspace_max_bytes
        )
        eff_max_files = (
            mount_plan.limits.max_workspace_files if mount_plan is not None else self._settings.workspace_max_files
        )
        eff_max_nofile = mount_plan.limits.max_open_files if mount_plan is not None else _CHILD_MAX_NOFILE
        eff_max_nproc = mount_plan.limits.max_processes if mount_plan is not None else _CHILD_MAX_NPROC
        eff_tmp_max_bytes = (
            mount_plan.limits.tmp_max_bytes
            if mount_plan is not None
            else min(max(64 * 1024 * 1024, int(eff_max_bytes)), 1024 * 1024 * 1024)
        )
        persistent_ws_dir = self.resolve_workspace_host_dir(eff_source_scope) if eff_source_scope else None

        def _connect_sync() -> LocalBwrapComputeInstance | None:
            base = self._base_root().resolve()
            candidate = base / instance_id
            if candidate.is_dir() and not candidate.is_symlink() and candidate.resolve().is_relative_to(base):
                effective_ws_dir = persistent_ws_dir
                has_persistent = effective_ws_dir is not None
                if eff_readonly and effective_ws_dir is not None and not effective_ws_dir.exists():
                    effective_ws_dir = None
                    has_persistent = False
                ws_dir = effective_ws_dir if effective_ws_dir is not None else (candidate / "workspace")
                state = _BwrapMountState(
                    scope_key=eff_scope_key,
                    root_dir=candidate,
                    workspace_dir=ws_dir,
                    inputs_dir=candidate / "input",
                    skills_dir=candidate / "skills",
                    ctrl_dir=candidate / "ctrl",
                    skill_mounts=eff_skill_mounts,
                    workspace_readonly=eff_readonly,
                    network_deny=eff_network_deny,
                    max_workspace_bytes=eff_max_bytes,
                    max_workspace_files=eff_max_files,
                    max_open_files=eff_max_nofile,
                    has_persistent_workspace=has_persistent,
                    max_processes=eff_max_nproc,
                    tmp_max_bytes=eff_tmp_max_bytes,
                    mount_plan=mount_plan if provisioned_contract is not None else None,
                )
                return LocalBwrapComputeInstance(
                    instance_id,
                    state,
                    bwrap_bin=self._bwrap_bin,
                    bwrap_mode=mode,
                    registry=self._instances,
                )
            return None

        inst = await asyncio.to_thread(_connect_sync)
        if inst is not None:
            self._instances[instance_id] = inst
        return inst

    def open_workspace_storage(
        self,
        instance: ComputeInstance,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> LocalWorkspaceStorageAdapter:
        """为 LocalBwrapComputeInstance 返回受控本地存储适配器，彻底隔离计算与存储接口。"""
        if not isinstance(instance, LocalBwrapComputeInstance):
            raise TypeError(f"期望 LocalBwrapComputeInstance，收到 {type(instance).__name__}")
        state = instance._state
        ws_dir = state.workspace_dir
        if scope_key and self.supports_persistent_workspace_volumes and not state.has_persistent_workspace:
            resolved_ws = self.resolve_workspace_host_dir(scope_key)
            if resolved_ws is not None and (not state.workspace_readonly or resolved_ws.exists()):
                ws_dir = resolved_ws
                state.workspace_dir = resolved_ws
                state.has_persistent_workspace = True
        return LocalWorkspaceStorageAdapter(
            scope_key=scope_key or state.scope_key,
            workspace_dir=ws_dir,
            inputs_dir=state.inputs_dir,
            skills_dir=state.skills_dir,
            skill_mounts=state.skill_mounts,
            workspace_readonly=state.workspace_readonly,
            max_workspace_bytes=state.max_workspace_bytes,
            max_workspace_files=state.max_workspace_files,
            lock_registry=lock_registry,
        )

    async def renew_instance(self, instance: ComputeInstance, ttl_seconds: int) -> None:
        del ttl_seconds
        if not isinstance(instance, LocalBwrapComputeInstance):
            raise TypeError(f"期望 LocalBwrapComputeInstance，收到 {type(instance).__name__}")
        if not await asyncio.to_thread(instance._state.root_dir.is_dir):
            raise FileNotFoundError(f"本地 bwrap 沙箱目录已不存在：{instance.instance_id}")

    async def aclose(self) -> None:
        # 保留持久化会话目录（由休眠/销毁租约流程按 DB 状态回收）
        self._instances.clear()


__all__ = [
    "LocalBwrapBackend",
    "LocalBwrapComputeInstance",
]
