# -*- coding: utf-8 -*-
"""OpenSandbox 远端隔离沙箱后端（复用 yp_fs.py，流式 Tar 快照）。"""

from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing, asynccontextmanager, suppress
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import re
import shlex
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4
from opensandbox import Sandbox
from opensandbox.config import ConnectionConfig
from opensandbox.exceptions import SandboxApiException, SandboxException
from opensandbox.manager import SandboxManager
from opensandbox.models.execd import Execution, ExecutionHandlers, RunCommandOpts
from opensandbox.models.filesystem import DirectoryListEntry, SearchEntry, WriteEntry
from opensandbox.models.sandboxes import PVC, NetworkPolicy, SandboxFilter, Volume
from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings
from app.services.sandbox.compute import ComputeExecRequest, ComputeInstance, ComputeInstanceStatus, SandboxExecResult
import app.services.sandbox.mounts as _sm
from app.services.sandbox.storage import StorageRoot, WorkspacePathLockRegistry, WorkspaceStorage

_RF, _OPT, _WE = RunCallFailure, RunCommandOpts, WriteEntry
SANDBOX_KEEPALIVE_ENTRYPOINT, SANDBOX_FS_HELPER, _PARTIAL_CAP = ["sleep", "infinity"], "/opt/code-sandbox/yp_fs.py", 16 * 1024
_MISS_TOKS, _DEAD = ("not_found", "notfound", "expired", "terminated", "killed"), {"TERMINATED", "KILLED", "STOPPED"}
_MKEYS = ("y_point_deployment", "y_point_tenant", "y_point_lease_id", "y_point_generation", "y_point_marker")


def _parse_service_url(url: str) -> tuple[str, str]:
    if not (raw := (url or "").strip()):
        raise _sm.SandboxConfigurationError("未配置 SANDBOX_SERVICE_URL")
    if "://" not in raw:
        return "http", raw.rstrip("/")
    p = urlsplit(raw)
    return (p.scheme.lower() or "http"), p.netloc + p.path.rstrip("/")


def _sanitize_metadata_label(value: str) -> str:
    suf = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8]
    cleaned = re.sub(r"^[^A-Za-z0-9]+|[^A-Za-z0-9]+$", "", re.sub(r"[^A-Za-z0-9._-]+", "-", value))
    if cleaned == value and 1 <= len(cleaned) <= 63:
        return cleaned
    return f"{pre}-{suf}" if (pre := cleaned[: 62 - len(suf)].rstrip("._-")) else f"scope-{suf}"


def _format_streams(ex: Execution) -> tuple[int, str, str]:
    def _join(msgs: Sequence[Any]) -> str:
        out, last = [], ""
        for m in msgs:
            out.append(("\n" if (m.text and last and last not in "\r\n" and m.text[0] not in "\r\n") else "") + m.text)
            last = m.text[-1] if m.text else last
        return "".join(out).replace("\r\n", "\n").replace("\r", "\n").rstrip("\n")

    out = [t for t in (_join(ex.logs.stdout),) if t] + [str(r.text).rstrip("\n") for r in ex.result if getattr(r, "text", None)]
    err = [t for t in (_join(ex.logs.stderr),) if t]
    if ex.error is not None:
        err.append("\n".join(ex.error.traceback or ()) or f"{ex.error.name}: {ex.error.value}")
        return (int(ex.error.exit_code) if (ex.error.exit_code is not None and ex.error.exit_code != 0) else 1), "\n".join(out), "\n".join(err)
    return (int(ex.exit_code) if ex.exit_code is not None else 0), "\n".join(out), "\n".join(err)


def _is_missing_err(exc: Exception) -> bool:
    if isinstance(exc, SandboxApiException):
        if exc.status_code in (404, 410) or any(t in str(getattr(exc.error, "code", "") or "").lower() for t in _MISS_TOKS):
            return True
    return any(t in str(exc).lower() for t in ("404", "not found", "does not exist", "expired", "terminated"))


async def _run_cmd(sb: Sandbox, cmd: str, *, opts: RunCommandOpts, wait_s: int, reg: dict[str, str] | None = None, key: str | None = None) -> Execution:
    eid: list[str | None] = [None]
    bufs: list[list[str]] = [[], []]
    lens = [0, 0]

    async def _on_init(ev: Any) -> None:
        if i := getattr(ev, "id", None):
            eid[0] = str(i)
            if reg is not None and key is not None:
                reg[key] = str(i)

    async def _cap(idx: int, m: Any) -> None:
        if (txt := getattr(m, "text", None)) and lens[idx] < _PARTIAL_CAP:
            bufs[idx].append(chunk := str(txt)[: _PARTIAL_CAP - lens[idx]])
            lens[idx] += len(chunk)

    try:
        hdl = ExecutionHandlers(on_init=_on_init, on_stdout=lambda m: _cap(0, m), on_stderr=lambda m: _cap(1, m))
        return await asyncio.wait_for(sb.commands.run(cmd, opts=opts, handlers=hdl), timeout=wait_s)
    except (TimeoutError, asyncio.CancelledError) as exc:
        if eid[0]:
            with suppress(Exception):
                await asyncio.wait_for(sb.commands.interrupt(eid[0]), timeout=2)
        if isinstance(exc, TimeoutError):
            raise _sm.SandboxCommandTimeoutError("沙箱命令执行超时", stdout="\n".join(bufs[0]), stderr="\n".join(bufs[1])) from None
        raise
    finally:
        if reg is not None and key is not None:
            reg.pop(key, None)


class OpenSandboxComputeInstance:
    def __init__(
        self,
        sandbox: Sandbox,
        *,
        max_workspace_bytes: int = _sm.MAX_WORKSPACE_BYTES,
        max_workspace_files: int = _sm.MAX_WORKSPACE_FILES,
        workspace_readonly: bool = False,
        network_deny: bool = False,
        mount_plan: _sm.MountPlan | None = None,
        provisioning_identity: _sm.ProvisioningIdentity | None = None,
    ) -> None:
        self._sandbox, self.instance_id = sandbox, str(sandbox.id)
        self._max_bytes, self._max_files = max(1, int(max_workspace_bytes)), max(1, int(max_workspace_files))
        self._workspace_readonly, self._network_deny = workspace_readonly, network_deny
        self._mount_plan, self._provisioning_identity = mount_plan, provisioning_identity
        self._active_exec_ids: dict[str, str] = {}
        self._destroyed = False

    async def execute(self, request: ComputeExecRequest) -> SandboxExecResult:
        if request.timeout_seconds <= 0 or not isinstance(request.source, str) or not request.source.strip():
            raise ValueError("执行参数或待执行代码/命令无效")
        key, started, raw_cwd = request.execution_id or uuid4().hex, time.perf_counter(), (request.cwd or "/workspace").strip()
        cwd = (
            "/workspace"
            if (not raw_cwd or raw_cwd in {".", "/workspace", "/workspace/"})
            else f"/workspace/{_sm.validate_sandbox_relpath(raw_cwd.removeprefix('/workspace/'))}"
        )
        opts = _OPT(working_directory=cwd, timeout=timedelta(seconds=request.timeout_seconds), envs=dict(request.env) if request.env else None)
        cell: str | None = None
        try:
            if request.language == "python":
                if len(request.source.encode("utf-8")) > _sm.MAX_CODE_BYTES:
                    raise ValueError("Python 代码不能超过 64 KiB")
                await self._sandbox.files.write_file((cell := f"/tmp/.yp-cell-{uuid4().hex}.py"), request.source.encode("utf-8"), mode=600)
                cmdline = shlex.join(["python", "-B", cell])
            elif request.language == "bash":
                if len(request.source.encode("utf-8")) > _sm.MAX_COMMAND_BYTES:
                    raise ValueError("Bash 命令不能超过 16 KiB")
                cmdline = request.source
            else:
                raise ValueError(f"不支持的计算执行语言：{request.language}")
            ex = await _run_cmd(self._sandbox, cmdline, opts=opts, wait_s=request.timeout_seconds + 2, reg=self._active_exec_ids, key=key)
        except SandboxException as exc:
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, f"沙箱执行失败：{exc}") from None
        finally:
            if cell is not None:
                with suppress(Exception):
                    await self._sandbox.files.delete_files([cell])
        code, raw_out, raw_err = _format_streams(ex)
        out, out_tr = _sm.truncate_text(raw_out, _sm.MAX_STDOUT_BYTES)
        err, err_tr = _sm.truncate_text(raw_err, _sm.MAX_STDERR_BYTES)
        return SandboxExecResult(code, out, err, out_tr, err_tr, max(1, int((time.perf_counter() - started) * 1000)))

    async def cancel(self, execution_id: str | None = None) -> bool:
        ok = False
        for rid in [self._active_exec_ids.get(execution_id) or execution_id] if execution_id is not None else list(self._active_exec_ids.values()):
            with suppress(Exception):
                await asyncio.wait_for(self._sandbox.commands.interrupt(rid), timeout=2)
                ok = True
        return ok

    async def inspect(self) -> ComputeInstanceStatus:
        state, plan, ident = ("stopped" if self._destroyed else "running"), self._mount_plan, self._provisioning_identity
        if not self._destroyed and callable((gi := getattr(self._sandbox, "get_info", None))):
            try:
                raw = str(getattr(getattr(await gi(), "status", None), "state", "") or "").upper()
                state = "stopped" if raw in (*_DEAD, "EXPIRED") else ("running" if raw else state)
            except Exception as exc:
                state = "stopped" if _is_missing_err(exc) else "unknown"
        return ComputeInstanceStatus(
            self.instance_id,
            "opensandbox",
            state,
            self._workspace_readonly,
            self._network_deny,
            ident.generation if ident else None,
            ident.creation_marker if ident else None,
            False,
            float(plan.resource_spec.cpus) if plan else None,
            int(plan.resource_spec.memory_mib) if plan else None,
            tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in plan.skill_mounts)) if plan else None,
        )

    async def destroy(self) -> None:
        self._destroyed = True
        for op in (lambda: self.cancel(None), self._sandbox.kill, self._sandbox.close):
            with suppress(Exception):
                await op()


class _OpenSandboxRemoteWorkspaceStorage:
    workspace_dir: Path | None = None

    def __init__(
        self,
        sandbox: Sandbox,
        *,
        max_workspace_bytes: int = _sm.MAX_WORKSPACE_BYTES,
        max_workspace_files: int = _sm.MAX_WORKSPACE_FILES,
        workspace_readonly: bool = False,
    ) -> None:
        self._sb, self._ro = sandbox, workspace_readonly
        self._max_bytes, self._max_files = max(1, int(max_workspace_bytes)), max(1, int(max_workspace_files))

    @asynccontextmanager
    async def _tmp(self, prefix: str, label: str, suffix: str = "") -> AsyncGenerator[str, None]:
        path = f"/tmp/.yp-{prefix}-{uuid4().hex}{suffix}"
        try:
            yield path
        except SandboxException as exc:
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, f"{label}失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sb.files.delete_files([path])

    async def _run_fs_helper(self, subcmd: str, *args: str, action_label: str, timeout_seconds: int = 30) -> dict[str, Any]:
        async with self._tmp("out", action_label, ".json") as out_p:
            opts = _OPT(working_directory="/workspace", timeout=timedelta(seconds=timeout_seconds), envs={"YP_OUT_FILE": out_p})
            code, _, err = _format_streams(
                await _run_cmd(self._sb, shlex.join(["python", "-B", SANDBOX_FS_HELPER, subcmd, *args]), opts=opts, wait_s=timeout_seconds + 2)
            )
            if code != 0:
                raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, f"{action_label}失败：{err.strip() or f'exit={code}'}")
            raw = await self._sb.files.read_bytes(out_p)
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, f"{action_label}输出无法解析：{exc}") from None
        if not isinstance(payload, dict) or not payload.get("ok"):
            msg, et = str((payload or {}).get("message") or f"{action_label}失败"), (payload or {}).get("error_type")
            raise (
                (FileNotFoundError if et == "FileNotFoundError" else ValueError)(msg)
                if et in ("FileNotFoundError", "ValueError")
                else _sm.SandboxExecutionError(_RF.REMOTE_ERROR, msg)
            )
        return payload

    async def _stream_to_local(self, remote_path: str, dest: Path, *, max_bytes: int | None, chunk_size: int = 65536) -> int:
        total, stream = 0, await self._sb.files.read_bytes_stream(remote_path, chunk_size=chunk_size)
        async with aclosing(stream):
            with dest.open("wb") as out:
                async for chunk in stream:
                    if chunk:
                        if max_bytes is not None and (total := total + len(chunk)) > max_bytes:
                            raise ValueError(f"文件超过大小上限（{max_bytes} B）")
                        await asyncio.to_thread(out.write, chunk)
        return total

    async def list_entries(self, root: StorageRoot = "workspace") -> list[_sm.SandboxFileEntry]:
        mt = lambda e: int(m.timestamp() * 1_000_000_000) if (m := getattr(e, "modified_at", None)) is not None else 0  # noqa: E731
        try:
            if root == "input":
                raw = await self._sb.files.list_directory(DirectoryListEntry(path="/input", depth=1))
                return sorted(
                    (_sm.SandboxFileEntry(n, int(e.size), mt(e)) for e in raw if e.entry_type == "file" and (n := Path(e.path).name) and not n.startswith(".")),
                    key=lambda x: x.path,
                )
            sroot = "/skills" if root == "skills" else "/workspace"
            out = [
                _sm.SandboxFileEntry(rel, int(e.size), mt(e))
                for e in await self._sb.files.search(SearchEntry(path=sroot, pattern="*"))
                if e.entry_type == "file"
                and e.path.startswith(f"{sroot}/")
                and (rel := e.path[len(sroot) + 1 :])
                and not any(p.startswith(".") if root == "skills" else (p.startswith(".yp-") or p == ".pydantic-ai-harness") for p in rel.split("/"))
            ]
            return sorted(out, key=lambda x: x.path)
        except SandboxException as exc:
            if _is_missing_err(exc):
                return []
            raise

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        if root not in ("workspace", "input", "skills") or not rel_path:
            return None
        try:
            info = (await self._sb.files.get_file_info([abs_p := f"/{root}/{rel_path}"])).get(abs_p)
        except SandboxException as exc:
            if _is_missing_err(exc):
                return None
            raise
        if info is None:
            return None
        if (getattr(info, "entry_type", None) or getattr(info, "type", None)) == "directory" or getattr(info, "is_dir", False):
            return (True, None)
        return (False, int(sz) if (sz := getattr(info, "size", None)) is not None else None)

    def _clean(self, root: StorageRoot, rel_path: str) -> str:
        return (
            _sm.validate_input_filename(rel_path)
            if root == "input"
            else (_sm.validate_skill_relpath(rel_path) if root == "skills" else _sm.validate_sandbox_relpath(rel_path))
        )

    async def _stage_read(self, root: StorageRoot, rel_path: str, *, max_bytes: int | None, dest: Path | None = None, chunk_size: int = 65536) -> Any:
        clean = self._clean(root, rel_path)
        lbl = "沙箱流式读取文件" if (dest is not None and root == "workspace") else "沙箱读取文件"
        async with self._tmp("read", lbl) as stage:
            payload = await self._run_fs_helper("copy_read", root, clean, stage, action_label=lbl)
            if max_bytes is not None and int(payload.get("byte_size") or 0) > max_bytes:
                raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean}")
            if dest is not None and root == "workspace":
                return await self._stream_to_local(stage, dest, max_bytes=max_bytes, chunk_size=chunk_size)
            data = await self._sb.files.read_bytes(stage)
            if max_bytes is not None and len(data) > max_bytes:
                raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean}")
            if dest is not None:
                await asyncio.to_thread(dest.write_bytes, data)
                return len(data)
            return data

    async def read_bytes(self, rel_path: str, *, root: StorageRoot = "workspace", max_bytes: int | None = None) -> bytes:
        return await self._stage_read(root, rel_path, max_bytes=max_bytes)

    async def copy_file_to_local(
        self, rel_path: str, dest: Path, *, root: StorageRoot = "workspace", max_bytes: int | None = None, chunk_size: int = 65536
    ) -> int:
        return await self._stage_read(root, rel_path, max_bytes=max_bytes, dest=dest, chunk_size=chunk_size)

    def _assert_writable(self) -> None:
        if self._ro:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

    async def write_bytes(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        self._assert_writable()
        clean = _sm.validate_sandbox_relpath(rel_path)
        if len(data) > self._max_bytes:
            raise ValueError(f"工作区文件超过 {self._max_bytes} 字节限制")
        async with self._tmp("stage", "沙箱写入文件") as stage:
            await self._sb.files.write_file(stage, data, mode=600)
            return int(
                (
                    await self._run_fs_helper(
                        "write", clean, stage, "1" if append else "0", str(self._max_files), str(self._max_bytes), action_label="沙箱写入文件"
                    )
                )["byte_size"]
            )

    async def make_dir(self, rel_path: str) -> None:
        self._assert_writable()
        try:
            await self._sb.files.create_directories([_WE(path=f"/workspace/{_sm.validate_sandbox_relpath(rel_path)}", mode=755)])
        except SandboxException as exc:
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, f"沙箱创建目录失败：{exc}") from None

    async def delete_file(self, rel_path: str) -> None:
        self._assert_writable()
        await self._run_fs_helper("delete", _sm.validate_sandbox_relpath(rel_path), action_label="沙箱删除文件")

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int:
        self._assert_writable()
        src, dst = _sm.validate_sandbox_relpath(src_rel_path), _sm.validate_sandbox_relpath(dst_rel_path)
        if src == dst:
            raise ValueError("源路径与目标路径不能相同")
        return int((await self._run_fs_helper("move", src, dst, "1" if overwrite else "0", action_label="沙箱移动文件"))["byte_size"])

    async def _ro_op(self, root: str, fn: Callable[[], Awaitable[Any]]) -> Any:
        tgt, opts = ("/input" if root == "input" else "/skills"), _OPT(working_directory="/workspace", timeout=timedelta(seconds=5))
        with suppress(Exception):
            await _run_cmd(self._sb, f"chmod u+w {tgt}" if tgt == "/input" else f"chmod -R u+w {tgt}", opts=opts, wait_s=7)
        try:
            return await fn()
        finally:
            cmd = f"chmod 0444 {tgt}/* 2>/dev/null; chmod 0555 {tgt}" if tgt == "/input" else f"chmod -R a-w {tgt}"
            with suppress(Exception):
                await _run_cmd(self._sb, cmd, opts=opts, wait_s=7)

    async def _ro_write(self, root: StorageRoot, raw: str, data: bytes) -> int:
        clean = self._clean(root, raw)
        async with self._tmp("stage", f"沙箱写入{root}") as stage:
            await self._sb.files.write_file(stage, data, mode=600)
            return int((await self._ro_op(root, lambda: self._run_fs_helper("write_ro", root, clean, stage, action_label=f"沙箱写入{root}")))["byte_size"])

    async def _ro_del(self, root: StorageRoot, raw: str) -> None:
        clean = self._clean(root, raw)

        async def _go() -> None:
            with suppress(Exception):
                await self._sb.files.delete_files([f"/{root}/{clean}"])

        await self._ro_op(root, _go)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        return await self._ro_write("input", filename, data)

    async def delete_input_file(self, filename: str) -> None:
        await self._ro_del("input", filename)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        return await self._ro_write("skills", rel_path, data)

    async def delete_skill_file(self, rel_path: str) -> None:
        await self._ro_del("skills", rel_path)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        async with self._tmp("ws", "导出工作区快照", ".tar.gz") as tmp:
            await self._run_fs_helper("export_tar", tmp, str(self._max_files), str(self._max_bytes), action_label="导出工作区快照")
            return await self._stream_to_local(tmp, dest, max_bytes=self._max_bytes)

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        if not await asyncio.to_thread(lambda: src.is_file() and src.stat().st_size > 0):
            return
        async with self._tmp("ws", "恢复工作区快照", ".tar.gz") as tmp:
            with src.open("rb") as fp:
                await self._sb.files.write_file(tmp, fp, mode=600)
            await self._run_fs_helper("import_tar", tmp, str(self._max_files), str(self._max_bytes), action_label="恢复工作区快照")


def _as_osb(instance: ComputeInstance) -> OpenSandboxComputeInstance:
    if not isinstance(instance, OpenSandboxComputeInstance):
        raise TypeError(f"期望 OpenSandboxComputeInstance，收到 {type(instance).__name__}")
    return instance


class OpenSandboxBackend:
    backend_name, supports_background_commands = "opensandbox", True

    def __init__(self, settings: CodeSandboxSettings, *, supports_network_deny: bool = True, deployment_id: str | None = None) -> None:
        self._settings, self._supports_network_deny = settings, bool(supports_network_deny)
        self.deployment_id = (deployment_id or "").strip() or _sm.current_deployment_id(settings)
        proto, domain = _parse_service_url(settings.service_url)
        self._connection_config = ConnectionConfig(
            domain=domain, api_key=settings.service_api_key or None, protocol=proto, request_timeout=timedelta(seconds=60)
        )
        self._cold_start_sem = asyncio.Semaphore(max(1, int(settings.max_concurrent_creates)))

    @property
    def supports_native_skill_mounts(self) -> bool:
        return bool(self._settings.skill_cache_volume.strip())

    @property
    def capabilities(self) -> _sm.BackendCapabilities:
        return _sm.BackendCapabilities(
            self.backend_name,
            True,
            True,
            self._supports_network_deny,
            self.supports_native_skill_mounts,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    def _network_policy(self, *, network_deny: bool | None = None) -> NetworkPolicy | None:
        deny = self._settings.enable_network_deny_policy if network_deny is None else bool(network_deny)
        return NetworkPolicy(default_action="deny", egress=[]) if deny else None

    def _build_skill_volumes(self, skill_mounts: Sequence[_sm.SandboxSkillMount]) -> list[Volume]:
        if not (claim := self._settings.skill_cache_volume.strip()) or not skill_mounts:
            return []
        vols: list[Volume] = []
        for idx, m in enumerate(sorted(skill_mounts, key=lambda x: x.name)):
            if "/" in (clean := _sm.validate_skill_relpath(m.name)):
                raise ValueError(f"非法的 Skill 挂载目录名：{m.name}")
            vols.append(
                Volume(
                    name=f"skill-{idx}",
                    pvc=PVC(claim_name=claim, create_if_not_exists=False),
                    sub_path=m.volume_sub_path,
                    mount_path=f"/skills/{clean}",
                    read_only=True,
                )
            )
        return vols

    async def provision(
        self, mount_plan: _sm.MountPlan, identity: _sm.ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800
    ) -> OpenSandboxComputeInstance:
        _sm.validate_mount_plan_against_capabilities(mount_plan, self.capabilities)
        spec, vols = mount_plan.resource_spec, self._build_skill_volumes(mount_plan.skill_mounts)
        s_scope = _sanitize_metadata_label(mount_plan.scope_key)
        meta = (
            identity.remote_metadata(sanitized_scope=s_scope)
            if identity
            else {"y_point_managed": "1", "y_point_deployment": self.deployment_id, "y_point_scope": s_scope, "y_point_lease_id": ""}
        )
        net_pol = self._network_policy(network_deny=mount_plan.network_deny)
        sb: Sandbox | None = None
        try:
            async with self._cold_start_sem:
                sb = await Sandbox.create(
                    self._settings.image,
                    entrypoint=SANDBOX_KEEPALIVE_ENTRYPOINT,
                    resource={"cpu": str(spec.cpus), "memory": f"{spec.memory_mib}Mi"},
                    env={"TMPDIR": "/tmp", "MPLCONFIGDIR": "/tmp/matplotlib"},
                    network_policy=net_pol,
                    volumes=vols or None,
                    timeout=timedelta(seconds=max(120, ttl_seconds)),
                    ready_timeout=timedelta(seconds=45),
                    metadata=meta,
                    connection_config=self._connection_config,
                )
            await sb.files.create_directories([_WE(path="/workspace", mode=755), _WE(path="/input", mode=555), _WE(path="/skills", mode=555)])
            return OpenSandboxComputeInstance(
                sb,
                max_workspace_bytes=mount_plan.limits.max_workspace_bytes,
                max_workspace_files=mount_plan.limits.max_workspace_files,
                workspace_readonly=mount_plan.workspace_mount.read_only,
                network_deny=mount_plan.network_deny,
                mount_plan=mount_plan,
                provisioning_identity=identity,
            )
        except BaseException as exc:
            if sb is not None:
                for op in (sb.kill, sb.close):
                    with suppress(Exception):
                        await op()
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise _sm.SandboxConfigurationError(f"独立 OpenSandbox 会话沙箱创建失败：{exc}") from None

    async def connect(
        self, instance_id: str, *, provisioned_contract: _sm.ProvisionedSandboxContract | None = None, mount_plan: _sm.MountPlan | None = None
    ) -> OpenSandboxComputeInstance | None:
        try:
            sb = await Sandbox.connect(instance_id, connection_config=self._connection_config, connect_timeout=timedelta(seconds=10))
            return OpenSandboxComputeInstance(
                sb,
                max_workspace_bytes=mount_plan.limits.max_workspace_bytes if mount_plan else self._settings.workspace_max_bytes,
                max_workspace_files=mount_plan.limits.max_workspace_files if mount_plan else self._settings.workspace_max_files,
                workspace_readonly=bool(provisioned_contract.workspace_readonly) if provisioned_contract else False,
                network_deny=bool(provisioned_contract.network_deny) if provisioned_contract else False,
                mount_plan=mount_plan if provisioned_contract else None,
            )
        except Exception as exc:
            if _is_missing_err(exc):
                return None
            raise _sm.SandboxExecutionError(_RF.CONNECTION_FAILED, f"连接会话沙箱失败：{exc}") from None

    def open_workspace_storage(
        self, instance: ComputeInstance, *, scope_key: str | None = None, lock_registry: WorkspacePathLockRegistry | None = None
    ) -> WorkspaceStorage:
        del scope_key, lock_registry
        inst = _as_osb(instance)
        return _OpenSandboxRemoteWorkspaceStorage(
            inst._sandbox, max_workspace_bytes=inst._max_bytes, max_workspace_files=inst._max_files, workspace_readonly=inst._workspace_readonly
        )

    async def renew_instance(self, instance: ComputeInstance, ttl_seconds: int) -> None:
        await _as_osb(instance)._sandbox.renew(timedelta(seconds=max(60, ttl_seconds)))

    async def release_instance_client(self, instance: ComputeInstance) -> None:
        if isinstance(instance, OpenSandboxComputeInstance):
            with suppress(Exception):
                await instance._sandbox.close()

    async def seal_readonly_workspace(self, instance: ComputeInstance) -> None:
        try:
            code, _, stderr = _format_streams(
                await _run_cmd(
                    _as_osb(instance)._sandbox, "chmod -R a-w /workspace", opts=_OPT(working_directory="/workspace", timeout=timedelta(seconds=10)), wait_s=12
                )
            )
        except Exception as exc:
            raise _sm.SandboxConfigurationError(f"无法在远端沙箱施加只读 /workspace 隔离：{type(exc).__name__}") from None
        if code != 0:
            raise _sm.SandboxConfigurationError(f"无法在远端沙箱施加只读 /workspace 隔离（exit={code}）：{stderr.strip()}")

    @asynccontextmanager
    async def _manager(self) -> AsyncGenerator[SandboxManager, None]:
        mgr = await SandboxManager.create(self._connection_config)
        try:
            yield mgr
        finally:
            with suppress(Exception):
                await mgr.close()

    async def list_managed_sandboxes(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        async with self._manager() as mgr:
            for page in range(1, 51):
                paged = await mgr.list_sandbox_infos(SandboxFilter(metadata={"y_point_managed": "1"}, page=page, page_size=100))
                out.extend(
                    {
                        "id": str(i.id),
                        "state": str(i.status.state) if getattr(i, "status", None) else "",
                        "created_at": getattr(i, "created_at", None),
                        "metadata": dict(i.metadata or {}),
                    }
                    for i in paged.sandbox_infos
                )
                if not getattr(getattr(paged, "pagination", None), "has_next_page", False):
                    break
        return out

    async def kill_remote_sandbox(self, sandbox_id: str) -> None:
        async with self._manager() as mgr:
            try:
                await mgr.kill_sandbox(sandbox_id)
            except Exception as exc:
                if not _is_missing_err(exc):
                    raise

    async def cleanup_provisioning_leak(self, *, identity: _sm.ProvisioningIdentity | None = None, active_sandbox_id: str | None = None) -> dict[str, int]:
        rep = {"killed": 0, "skipped_pool": 0, "skipped_active": 0, "skipped_unproven": 0, "skipped_generation_mismatch": 0}
        if identity is None:
            return rep
        try:
            managed = await self.list_managed_sandboxes()
        except Exception:
            return rep
        tl, tt, tg = str(identity.lease_id), str(int(identity.tenant_id)), str(identity.generation)
        for item in managed:
            sid, meta = str(item.get("id") or "").strip(), item.get("metadata")
            if not sid or str(item.get("state") or "").upper() in _DEAD:
                continue
            if not isinstance(meta, dict):
                rep["skipped_unproven"] += 1
            elif str(meta.get("y_point_pool") or "").strip():
                rep["skipped_pool"] += 1
            elif active_sandbox_id and sid == active_sandbox_id:
                rep["skipped_active"] += 1
            elif (vals := tuple(str(meta.get(k) or "").strip() for k in _MKEYS))[2] == tl:
                dep, ten, _, gen, mrk = vals
                if not dep or not gen or not mrk or dep != identity.deployment_id or (ten and ten != tt):
                    rep["skipped_unproven"] += 1
                elif gen != tg or mrk != identity.creation_marker:
                    rep["skipped_generation_mismatch"] += 1
                else:
                    with suppress(Exception):
                        await self.kill_remote_sandbox(sid)
                        rep["killed"] += 1
        return rep

    async def aclose(self) -> None:
        return None
