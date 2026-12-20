from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from contextlib import aclosing, suppress
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from loguru import logger
from opensandbox import Sandbox
from opensandbox._async_pool_store import InMemoryAsyncPoolStateStore
from opensandbox.async_redis_pool_store import AsyncRedisPoolStateStore
from opensandbox.config import ConnectionConfig
from opensandbox.exceptions import SandboxApiException, SandboxException
from opensandbox.manager import SandboxManager
from opensandbox.models.execd import (
    Execution,
    ExecutionHandlers,
    RunCommandOpts,
    _format_output_messages,
)
from opensandbox.models.filesystem import DirectoryListEntry, SearchEntry, WriteEntry
from opensandbox.models.sandboxes import PVC, NetworkPolicy, SandboxFilter, Volume
from opensandbox.pool_async import SandboxPoolAsync
from opensandbox.pool_types import AcquirePolicy, PoolCreationSpec

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings
from app.db.redis_client import get_redis_pool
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
    MAX_WORKSPACE_FILES,
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxCommandTimeoutError,
    SandboxConfigurationError,
    SandboxExecutionError,
    SandboxFileEntry,
    SandboxSkillMount,
    current_deployment_id,
    scope_workspace_subpath,
    truncate_text,
    validate_input_filename,
    validate_mount_plan_against_capabilities,
    validate_sandbox_relpath,
    validate_skill_relpath,
)
from app.services.sandbox.storage import StorageRoot, WorkspacePathLockRegistry, WorkspaceStorage


SANDBOX_KEEPALIVE_ENTRYPOINT = ["sleep", "infinity"]
SANDBOX_FS_HELPER = "/opt/code-sandbox/yp_fs.py"


def _parse_service_url(service_url: str) -> tuple[str, str]:
    raw = (service_url or "").strip()
    if not raw:
        raise SandboxConfigurationError("未配置 SANDBOX_SERVICE_URL")
    if "://" not in raw:
        return "http", raw.rstrip("/")
    parsed = urlsplit(raw)
    protocol = parsed.scheme.lower() if parsed.scheme else "http"
    domain = parsed.netloc + parsed.path.rstrip("/")
    return protocol, domain


_METADATA_LABEL_MAX_LEN = 63


def _sanitize_metadata_label(value: str) -> str:
    """将任意 scope 键规范化为符合 K8s label 规则的值（<=63 字符、仅含 [A-Za-z0-9._-]、首尾为字母数字）。"""
    suffix = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8]
    sanitized = re.sub(r"[^A-Za-z0-9._-]+", "-", value)
    cleaned = re.sub(r"^[^A-Za-z0-9]+|[^A-Za-z0-9]+$", "", sanitized)
    if cleaned == value and 1 <= len(cleaned) <= _METADATA_LABEL_MAX_LEN:
        return cleaned
    prefix = cleaned[: _METADATA_LABEL_MAX_LEN - 1 - len(suffix)].rstrip("._-")
    return f"{prefix}-{suffix}" if prefix else f"scope-{suffix}"


def _format_execution_streams(execution: Execution) -> tuple[int, str, str]:
    stdout_parts: list[str] = []
    stdout_text = _format_output_messages(execution.logs.stdout, preserve_fragments=False)
    if stdout_text:
        stdout_parts.append(stdout_text)
    for res in execution.result:
        if getattr(res, "text", None):
            stdout_parts.append(str(res.text).rstrip("\n"))

    stderr_parts: list[str] = []
    stderr_text = _format_output_messages(execution.logs.stderr, preserve_fragments=False)
    if stderr_text:
        stderr_parts.append(stderr_text)

    exit_code = 0
    if execution.error is not None:
        tb = "\n".join(execution.error.traceback or ())
        err_line = f"{execution.error.name}: {execution.error.value}"
        stderr_parts.append(tb if tb else err_line)
        exit_code = execution.error.exit_code if execution.error.exit_code is not None and execution.error.exit_code != 0 else 1
    elif execution.exit_code is not None:
        exit_code = execution.exit_code
    return exit_code, "\n".join(stdout_parts), "\n".join(stderr_parts)


def _is_sandbox_missing_error(exc: Exception) -> bool:
    if isinstance(exc, SandboxApiException):
        if exc.status_code in (404, 410):
            return True
        code = str(getattr(exc.error, "code", "") or "").lower()
        if any(token in code for token in ("not_found", "notfound", "expired", "terminated", "killed")):
            return True
    detail = str(exc).lower()
    return any(token in detail for token in ("404", "not found", "does not exist", "expired", "terminated"))


def _entry_mtime_ns(entry: object) -> int:
    modified_at = getattr(entry, "modified_at", None)
    if modified_at is None:
        return 0
    return int(modified_at.timestamp() * 1_000_000_000)


def _pool_slug(
    image: str,
    cpus: float,
    memory_mib: int,
    *,
    network_deny: bool,
    service_url: str,
) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "-", image).strip("-").lower()[-24:] or "sandbox"
    digest = hashlib.sha256(f"{image}|{cpus}|{memory_mib}|{network_deny}|{service_url}".encode("utf-8")).hexdigest()[:8]
    return f"y-point-{cleaned}-{digest}"


_TIMEOUT_PARTIAL_CAPTURE_BYTES = 16 * 1024


async def _run_command_with_interrupt(
    sandbox: Sandbox,
    command: str,
    *,
    opts: RunCommandOpts,
    wait_timeout: int,
    exec_registry: dict[str, str] | None = None,
    exec_key: str | None = None,
) -> Execution:
    exec_id_holder: list[str | None] = [None]
    stdout_chunks: list[str] = []
    stderr_chunks: list[str] = []
    stdout_len = 0
    stderr_len = 0

    async def _on_init(init_event: Any) -> None:
        exec_id = getattr(init_event, "id", None)
        if exec_id:
            sid = str(exec_id)
            exec_id_holder[0] = sid
            if exec_registry is not None and exec_key is not None:
                exec_registry[exec_key] = sid

    async def _on_stdout(msg: Any) -> None:
        nonlocal stdout_len
        text = getattr(msg, "text", None)
        if not text or stdout_len >= _TIMEOUT_PARTIAL_CAPTURE_BYTES:
            return
        chunk = str(text)[: _TIMEOUT_PARTIAL_CAPTURE_BYTES - stdout_len]
        stdout_chunks.append(chunk)
        stdout_len += len(chunk)

    async def _on_stderr(msg: Any) -> None:
        nonlocal stderr_len
        text = getattr(msg, "text", None)
        if not text or stderr_len >= _TIMEOUT_PARTIAL_CAPTURE_BYTES:
            return
        chunk = str(text)[: _TIMEOUT_PARTIAL_CAPTURE_BYTES - stderr_len]
        stderr_chunks.append(chunk)
        stderr_len += len(chunk)

    try:
        return await asyncio.wait_for(
            sandbox.commands.run(
                command,
                opts=opts,
                handlers=ExecutionHandlers(on_init=_on_init, on_stdout=_on_stdout, on_stderr=_on_stderr),
            ),
            timeout=wait_timeout,
        )
    except TimeoutError:
        exec_id = exec_id_holder[0]
        if exec_id:
            with suppress(Exception):
                await asyncio.wait_for(sandbox.commands.interrupt(exec_id), timeout=2)
        raise SandboxCommandTimeoutError(
            "沙箱命令执行超时",
            stdout="\n".join(stdout_chunks),
            stderr="\n".join(stderr_chunks),
        ) from None
    except asyncio.CancelledError:
        exec_id = exec_id_holder[0]
        if exec_id:
            with suppress(Exception):
                await asyncio.wait_for(sandbox.commands.interrupt(exec_id), timeout=2)
        raise
    finally:
        if exec_registry is not None and exec_key is not None:
            exec_registry.pop(exec_key, None)


class OpenSandboxComputeInstance:
    """OpenSandbox 纯计算实例（严格仅暴露 execute / cancel / inspect / destroy 四个核心方法，零文件/快照存储混合接口）。"""

    def __init__(
        self,
        sandbox: Sandbox,
        *,
        workspace_dir: Path | None = None,
        max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
        max_workspace_files: int = MAX_WORKSPACE_FILES,
        workspace_readonly: bool = False,
        network_deny: bool = False,
        mount_plan: MountPlan | None = None,
        provisioning_identity: ProvisioningIdentity | None = None,
    ) -> None:
        self._sandbox = sandbox
        self.instance_id: str = str(sandbox.id)
        self._workspace_dir: Path | None = workspace_dir
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._workspace_readonly = workspace_readonly
        self._network_deny = network_deny
        self._mount_plan = mount_plan
        self._provisioning_identity = provisioning_identity
        self._sealed_workspace_manifest: str | None = None
        self._active_exec_ids: dict[str, str] = {}
        self._destroyed = False

    async def _compute_readonly_workspace_manifest(self) -> str:
        script = (
            "# YP_VERIFY_RO_WS\n"
            "import hashlib, json, os, stat\n"
            "h = hashlib.sha256()\n"
            "base = '/workspace'\n"
            "st_root = os.lstat(base)\n"
            "if st_root.st_mode & 0o222:\n"
            "    h.update(b'WRITABLE_ROOT\\n')\n"
            "for dp, dns, fns in os.walk(base, followlinks=False):\n"
            "    dns[:] = sorted(d for d in dns if not d.startswith('.yp-'))\n"
            "    rel_dp = os.path.relpath(dp, base)\n"
            "    for d in dns:\n"
            "        full = os.path.join(dp, d)\n"
            "        st = os.lstat(full)\n"
            "        h.update(f'D:{os.path.join(rel_dp, d)}:{st.st_mode & 0o777}\\n'.encode())\n"
            "    for f in sorted(fns):\n"
            "        if f.startswith('.yp-'):\n"
            "            continue\n"
            "        full = os.path.join(dp, f)\n"
            "        st = os.lstat(full)\n"
            "        if stat.S_ISLNK(st.st_mode):\n"
            "            h.update(f'L:{os.path.join(rel_dp, f)}:{os.readlink(full)}\\n'.encode())\n"
            "        elif stat.S_ISREG(st.st_mode):\n"
            "            fh = hashlib.sha256()\n"
            "            with open(full, 'rb') as fp:\n"
            "                while chunk := fp.read(65536):\n"
            "                    fh.update(chunk)\n"
            "            h.update(f'F:{os.path.join(rel_dp, f)}:{st.st_size}:{st.st_mode & 0o777}:{fh.hexdigest()}\\n'.encode())\n"
            "print(json.dumps({'manifest': h.hexdigest()}))\n"
        )
        execution = await _run_command_with_interrupt(
            self._sandbox,
            shlex.join(["python", "-c", script]),
            opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=10)),
            wait_timeout=12,
        )
        exit_code, stdout, stderr = _format_execution_streams(execution)
        if exit_code != 0:
            raise SandboxConfigurationError(
                f"无法校验无卷只读 /workspace 完整性（exit={exit_code}）：{stderr.strip()}"
            )
        try:
            payload = json.loads(stdout.strip().splitlines()[-1])
            manifest = str(payload.get("manifest") or "").strip()
        except Exception as exc:
            raise SandboxConfigurationError(f"无法解析无卷只读 /workspace 清单摘要：{type(exc).__name__}") from None
        if not manifest:
            raise SandboxConfigurationError("无卷只读 /workspace 清单摘要为空")
        return manifest

    async def execute(self, request: ComputeExecRequest) -> SandboxExecResult:
        if request.timeout_seconds <= 0:
            raise ValueError("执行超时配置无效")
        exec_key = request.execution_id or uuid4().hex
        started = time.perf_counter()

        if request.language == "python":
            if not isinstance(request.source, str) or not request.source.strip():
                raise ValueError("待执行的 Python 代码不能为空")
            if len(request.source.encode("utf-8")) > MAX_CODE_BYTES:
                raise ValueError("Python 代码不能超过 64 KiB")
            cell_path = f"/tmp/.yp-cell-{uuid4().hex}.py"
            safe_cwd = self._normalize_cwd(request.cwd)
            try:
                await self._sandbox.files.write_file(cell_path, request.source.encode("utf-8"), mode=600)
                execution = await _run_command_with_interrupt(
                    self._sandbox,
                    shlex.join(["python", "-B", cell_path]),
                    opts=RunCommandOpts(
                        working_directory=safe_cwd,
                        timeout=timedelta(seconds=request.timeout_seconds),
                        envs=dict(request.env) if request.env else None,
                    ),
                    wait_timeout=request.timeout_seconds + 2,
                    exec_registry=self._active_exec_ids,
                    exec_key=exec_key,
                )
            except TimeoutError:
                raise
            except SandboxException as exc:
                raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱代码执行失败：{exc}") from None
            finally:
                with suppress(Exception):
                    await self._sandbox.files.delete_files([cell_path])
        elif request.language == "bash":
            if not isinstance(request.source, str) or not request.source.strip():
                raise ValueError("待执行的 Bash 命令不能为空")
            if len(request.source.encode("utf-8")) > MAX_COMMAND_BYTES:
                raise ValueError("Bash 命令不能超过 16 KiB")
            safe_cwd = self._normalize_cwd(request.cwd)
            try:
                execution = await _run_command_with_interrupt(
                    self._sandbox,
                    request.source,
                    opts=RunCommandOpts(
                        working_directory=safe_cwd,
                        timeout=timedelta(seconds=request.timeout_seconds),
                        envs=dict(request.env) if request.env else None,
                    ),
                    wait_timeout=request.timeout_seconds + 2,
                    exec_registry=self._active_exec_ids,
                    exec_key=exec_key,
                )
            except TimeoutError:
                raise
            except SandboxException as exc:
                raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱命令执行失败：{exc}") from None
        else:
            raise ValueError(f"不支持的计算执行语言：{request.language}")

        duration_ms = max(1, int((time.perf_counter() - started) * 1000))
        if self._workspace_readonly and self._workspace_dir is None and self._sealed_workspace_manifest is not None:
            current_manifest = await self._compute_readonly_workspace_manifest()
            if current_manifest != self._sealed_workspace_manifest:
                await self.destroy()
                raise SandboxConfigurationError(
                    "检测到无卷只读 /workspace 权限或内容被篡改，已销毁沙箱并拒绝继续执行"
                )
        exit_code, raw_out, raw_err = _format_execution_streams(execution)
        stdout, stdout_trunc = truncate_text(raw_out, MAX_STDOUT_BYTES)
        stderr, stderr_trunc = truncate_text(raw_err, MAX_STDERR_BYTES)
        return SandboxExecResult(
            exit_code=exit_code,
            stdout=stdout,
            stderr=stderr,
            stdout_truncated=stdout_trunc,
            stderr_truncated=stderr_trunc,
            duration_ms=duration_ms,
        )

    def _normalize_cwd(self, raw_cwd: str) -> str:
        cleaned = (raw_cwd or "/workspace").strip()
        if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
            return "/workspace"
        rel = validate_sandbox_relpath(
            cleaned.removeprefix("/workspace/") if cleaned.startswith("/workspace/") else cleaned
        )
        return f"/workspace/{rel}"

    async def cancel(self, execution_id: str | None = None) -> bool:
        targets: list[str] = []
        if execution_id is not None:
            mapped = self._active_exec_ids.get(execution_id)
            targets.append(mapped or execution_id)
        else:
            targets.extend(self._active_exec_ids.values())
        if not targets:
            return False
        cancelled_any = False
        for remote_exec_id in targets:
            try:
                await asyncio.wait_for(self._sandbox.commands.interrupt(remote_exec_id), timeout=2)
                cancelled_any = True
            except Exception:
                continue
        return cancelled_any

    async def inspect(self) -> ComputeInstanceStatus:
        state: Any = "stopped" if self._destroyed else "running"
        proven_cpus: float | None = float(self._mount_plan.resource_spec.cpus) if self._mount_plan is not None else None
        proven_mem: int | None = int(self._mount_plan.resource_spec.memory_mib) if self._mount_plan is not None else None
        proven_skills: tuple[tuple[str, str], ...] | None = (
            tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in self._mount_plan.skill_mounts))
            if self._mount_plan is not None
            else None
        )
        if not self._destroyed:
            get_info = getattr(self._sandbox, "get_info", None)
            if callable(get_info):
                try:
                    info = await get_info()
                    raw_state = str(getattr(getattr(info, "status", None), "state", "") or "").upper()
                    if raw_state in {"TERMINATED", "KILLED", "STOPPED", "EXPIRED"}:
                        state = "stopped"
                    elif raw_state:
                        state = "running"
                except Exception as exc:
                    state = "stopped" if _is_sandbox_missing_error(exc) else "unknown"
        ident = self._provisioning_identity
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="opensandbox",
            state=state,
            workspace_readonly=self._workspace_readonly,
            network_deny=self._network_deny,
            provisioning_generation=ident.generation if ident is not None else None,
            creation_marker=ident.creation_marker if ident is not None else None,
            has_persistent_workspace=self._workspace_dir is not None,
            cpus=proven_cpus,
            memory_mib=proven_mem,
            skill_mount_hashes=proven_skills,
        )

    async def destroy(self) -> None:
        self._destroyed = True
        with suppress(Exception):
            await self.cancel(None)
        with suppress(Exception):
            await self._sandbox.kill()
        with suppress(Exception):
            await self._sandbox.close()


class _OpenSandboxRemoteWorkspaceStorage:
    """无共享宿主机卷模式下的私有远端文件传输适配器（仅实现 WorkspaceStorage，不对计算实例或工具层暴露容器文件方法）。"""

    def __init__(
        self,
        sandbox: Sandbox,
        *,
        workspace_dir: Path | None = None,
        max_workspace_bytes: int = MAX_WORKSPACE_BYTES,
        max_workspace_files: int = MAX_WORKSPACE_FILES,
        workspace_readonly: bool = False,
    ) -> None:
        self._sandbox = sandbox
        self.workspace_dir: Path | None = workspace_dir
        self._max_workspace_bytes = max(1, int(max_workspace_bytes))
        self._max_workspace_files = max(1, int(max_workspace_files))
        self._workspace_readonly = workspace_readonly

    async def _run_fs_helper(
        self,
        subcmd: str,
        *args: str,
        envs: dict[str, str] | None = None,
        action_label: str,
        timeout_seconds: int = 30,
    ) -> dict[str, Any]:
        cmdline = shlex.join(["python", "-B", SANDBOX_FS_HELPER, subcmd, *args])
        out_path = f"/tmp/.yp-out-{uuid4().hex}.json"
        merged_envs = {**(envs or {}), "YP_OUT_FILE": out_path}
        try:
            execution = await _run_command_with_interrupt(
                self._sandbox,
                cmdline,
                opts=RunCommandOpts(
                    working_directory="/workspace",
                    timeout=timedelta(seconds=timeout_seconds),
                    envs=merged_envs,
                ),
                wait_timeout=timeout_seconds + 2,
            )
            exit_code, _, raw_err = _format_execution_streams(execution)
            if exit_code != 0:
                raise SandboxExecutionError(
                    RunCallFailure.REMOTE_ERROR,
                    f"{action_label}失败：{raw_err.strip() or f'exit={exit_code}'}",
                )
            raw_bytes = await self._sandbox.files.read_bytes(out_path)
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([out_path])

        if not raw_bytes:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}失败：空返回")
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}输出无法解析：{exc}") from None
        if not payload.get("ok"):
            message = str(payload.get("message") or f"{action_label}失败")
            error_type = payload.get("error_type")
            if error_type == "FileNotFoundError":
                raise FileNotFoundError(message)
            if error_type == "ValueError":
                raise ValueError(message)
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, message)
        return payload

    async def _atomic_read(self, root_name: str, clean_rel: str, *, action_label: str) -> bytes:
        stage_path = f"/tmp/.yp-read-{uuid4().hex}"
        try:
            await self._run_fs_helper("copy_read", root_name, clean_rel, stage_path, action_label=action_label)
            return await self._sandbox.files.read_bytes(stage_path)
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([stage_path])

    async def _chmod_ro_root(self, root_name: str, *, writable: bool) -> None:
        target = "/input" if root_name in ("input", "/input") else "/skills"
        if writable:
            cmd = f"chmod u+w {target}" if target == "/input" else f"chmod -R u+w {target}"
        else:
            cmd = f"chmod 0444 {target}/* 2>/dev/null; chmod 0555 {target}" if target == "/input" else f"chmod -R a-w {target}"
        with suppress(Exception):
            await _run_command_with_interrupt(
                self._sandbox,
                cmd,
                opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=5)),
                wait_timeout=7,
            )

    async def _atomic_write_ro(self, root_name: str, clean_rel: str, data: bytes, *, action_label: str) -> int:
        stage_path = f"/tmp/.yp-stage-{uuid4().hex}"
        try:
            await self._sandbox.files.write_file(stage_path, data, mode=600)
            await self._chmod_ro_root(root_name, writable=True)
            try:
                payload = await self._run_fs_helper("write_ro", root_name, clean_rel, stage_path, action_label=action_label)
                return int(payload["byte_size"])
            finally:
                await self._chmod_ro_root(root_name, writable=False)
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([stage_path])

    async def list_entries(self, root: StorageRoot = "workspace") -> list[SandboxFileEntry]:
        if root == "input":
            try:
                entries = await self._sandbox.files.list_directory(DirectoryListEntry(path="/input", depth=1))
            except SandboxException as exc:
                if _is_sandbox_missing_error(exc):
                    return []
                raise
            items: list[SandboxFileEntry] = []
            for entry in entries:
                name = Path(entry.path).name
                if not name or name.startswith(".") or entry.entry_type != "file":
                    continue
                items.append(SandboxFileEntry(path=name, byte_size=int(entry.size), mtime_ns=_entry_mtime_ns(entry)))
            items.sort(key=lambda item: item.path)
            return items

        search_root = "/skills" if root == "skills" else "/workspace"
        prefix = f"{search_root}/"
        try:
            entries = await self._sandbox.files.search(SearchEntry(path=search_root, pattern="*"))
        except SandboxException as exc:
            if _is_sandbox_missing_error(exc):
                return []
            raise
        items = []
        for entry in entries:
            if entry.entry_type != "file" or not entry.path.startswith(prefix):
                continue
            rel = entry.path[len(prefix) :]
            parts = rel.split("/")
            if root == "skills":
                if not rel or any(part.startswith(".") for part in parts):
                    continue
            else:
                if not rel or any(part.startswith(".yp-") or part == ".pydantic-ai-harness" for part in parts):
                    continue
            items.append(SandboxFileEntry(path=rel, byte_size=int(entry.size), mtime_ns=_entry_mtime_ns(entry)))
        items.sort(key=lambda item: item.path)
        return items

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        if root not in ("workspace", "input", "skills") or not rel_path:
            return None
        abs_path = f"/{root}/{rel_path}"
        try:
            info_map = await self._sandbox.files.get_file_info([abs_path])
        except SandboxException as exc:
            if _is_sandbox_missing_error(exc):
                return None
            raise
        info = info_map.get(abs_path)
        if info is None:
            return None
        entry_type = getattr(info, "entry_type", None) or getattr(info, "type", None)
        if entry_type == "directory" or getattr(info, "is_dir", False):
            return (True, None)
        size = getattr(info, "size", None)
        return (False, int(size) if size is not None else None)

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        if root == "input":
            data = await self._atomic_read("input", validate_input_filename(rel_path), action_label="沙箱读取输入文件")
        elif root == "skills":
            data = await self._atomic_read("skills", validate_skill_relpath(rel_path), action_label="沙箱读取技能文件")
        else:
            data = await self._atomic_read("workspace", validate_sandbox_relpath(rel_path), action_label="沙箱读取文件")
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{rel_path}")
        return data

    async def copy_file_to_local(
        self,
        rel_path: str,
        dest: Path,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
        chunk_size: int = 65536,
    ) -> int:
        if root != "workspace":
            data = await self.read_bytes(rel_path, root=root, max_bytes=max_bytes)
            await asyncio.to_thread(dest.write_bytes, data)
            return len(data)
        clean = validate_sandbox_relpath(rel_path)
        stage_path = f"/tmp/.yp-read-{uuid4().hex}"
        try:
            payload = await self._run_fs_helper(
                "copy_read",
                "workspace",
                clean,
                stage_path,
                action_label="沙箱流式读取文件",
            )
            if max_bytes is not None and int(payload.get("byte_size") or 0) > max_bytes:
                raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean}")
            total = 0
            stream = await self._sandbox.files.read_bytes_stream(stage_path, chunk_size=chunk_size)
            async with aclosing(stream):
                with dest.open("wb") as out:
                    async for chunk in stream:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if max_bytes is not None and total > max_bytes:
                            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{clean}")
                        await asyncio.to_thread(out.write, chunk)
            return total
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱流式读取文件失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([stage_path])

    async def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        append: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        del expected_base_version
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        clean = validate_sandbox_relpath(rel_path)
        if len(data) > self._max_workspace_bytes:
            raise ValueError(f"工作区文件超过 {self._max_workspace_bytes} 字节限制")
        stage_path = f"/tmp/.yp-stage-{uuid4().hex}"
        try:
            await self._sandbox.files.write_file(stage_path, data, mode=600)
            payload = await self._run_fs_helper(
                "write",
                clean,
                stage_path,
                "1" if append else "0",
                str(self._max_workspace_files),
                str(self._max_workspace_bytes),
                action_label="沙箱写入文件",
            )
            return int(payload["byte_size"])
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱写入文件失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([stage_path])

    async def make_dir(self, rel_path: str) -> None:
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        clean = validate_sandbox_relpath(rel_path)
        try:
            await self._sandbox.files.create_directories([WriteEntry(path=f"/workspace/{clean}", mode=755)])
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱创建目录失败：{exc}") from None

    async def delete_file(self, rel_path: str, *, expected_base_version: int | None = None) -> None:
        del expected_base_version
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        clean = validate_sandbox_relpath(rel_path)
        await self._run_fs_helper("delete", clean, action_label="沙箱删除文件")

    async def move_file(
        self,
        src_rel_path: str,
        dst_rel_path: str,
        *,
        overwrite: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        del expected_base_version
        if self._workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        src_clean = validate_sandbox_relpath(src_rel_path)
        dst_clean = validate_sandbox_relpath(dst_rel_path)
        if src_clean == dst_clean:
            raise ValueError("源路径与目标路径不能相同")
        payload = await self._run_fs_helper(
            "move",
            src_clean,
            dst_clean,
            "1" if overwrite else "0",
            action_label="沙箱移动文件",
        )
        return int(payload["byte_size"])

    async def write_input_file(self, filename: str, data: bytes) -> int:
        clean = validate_input_filename(filename)
        return await self._atomic_write_ro("input", clean, data, action_label="沙箱写入输入文件")

    async def delete_input_file(self, filename: str) -> None:
        clean = validate_input_filename(filename)
        await self._chmod_ro_root("input", writable=True)
        try:
            with suppress(Exception):
                await self._sandbox.files.delete_files([f"/input/{clean}"])
        finally:
            await self._chmod_ro_root("input", writable=False)

    async def verify_input_manifest(
        self,
        expected_inputs: Mapping[str, Mapping[str, Any]],
    ) -> tuple[set[str], list[str], bool]:
        """校验容器内 /input 文件清单摘要与只读权限，阻断 10001 用户 chmod u+w 跨轮污染。"""
        script = (
            "import hashlib, json, os, stat\n"
            "base = '/input'\n"
            "res = {'dir_writable': False, 'files': {}, 'rogue': []}\n"
            "try:\n"
            "    st_dir = os.lstat(base)\n"
            "    res['dir_writable'] = bool(st_dir.st_mode & 0o222)\n"
            "    for name in sorted(os.listdir(base)):\n"
            "        if name.startswith('.'):\n"
            "            continue\n"
            "        full = os.path.join(base, name)\n"
            "        st = os.lstat(full)\n"
            "        if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):\n"
            "            res['rogue'].append(name)\n"
            "            continue\n"
            "        h = hashlib.sha256()\n"
            "        with open(full, 'rb') as fp:\n"
            "            while chunk := fp.read(65536):\n"
            "                h.update(chunk)\n"
            "        res['files'][name] = {'size': int(st.st_size), 'sha256': h.hexdigest(), 'writable': bool(st.st_mode & 0o222)}\n"
            "except FileNotFoundError:\n"
            "    pass\n"
            "print(json.dumps(res))\n"
        )
        try:
            execution = await _run_command_with_interrupt(
                self._sandbox,
                shlex.join(["python", "-c", script]),
                opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=10)),
                wait_timeout=12,
            )
            exit_code, stdout, _ = _format_execution_streams(execution)
            if exit_code != 0 or not stdout.strip():
                return set(expected_inputs.keys()), [], True
            payload = json.loads(stdout.strip().splitlines()[-1])
        except Exception:
            return set(expected_inputs.keys()), [], True

        files_map = payload.get("files") if isinstance(payload, dict) else {}
        if not isinstance(files_map, dict):
            files_map = {}
        rogue_raw = payload.get("rogue") if isinstance(payload, dict) else []
        rogue: list[str] = [str(x) for x in rogue_raw if isinstance(x, str)] if isinstance(rogue_raw, list) else []
        perms_tampered = bool(payload.get("dir_writable", False)) if isinstance(payload, dict) else True

        corrupted: set[str] = set()
        for name, meta in expected_inputs.items():
            actual = files_map.get(name)
            if not isinstance(actual, dict):
                corrupted.add(name)
                continue
            if actual.get("writable"):
                perms_tampered = True
            if int(actual.get("size", -1)) != int(meta.get("byte_size", -2)) or str(actual.get("sha256", "")) != str(
                meta.get("sha256", "")
            ):
                corrupted.add(name)
        for name in files_map:
            if name not in expected_inputs and name not in rogue:
                rogue.append(str(name))
        return corrupted, rogue, perms_tampered

    async def reseal_input_permissions(self) -> None:
        await self._chmod_ro_root("input", writable=False)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        clean = validate_skill_relpath(rel_path)
        return await self._atomic_write_ro("skills", clean, data, action_label="沙箱写入技能文件")

    async def delete_skill_file(self, rel_path: str) -> None:
        clean = validate_skill_relpath(rel_path)
        await self._chmod_ro_root("skills", writable=True)
        try:
            with suppress(Exception):
                await self._sandbox.files.delete_files([f"/skills/{clean}"])
        finally:
            await self._chmod_ro_root("skills", writable=False)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        tmp_archive = f"/tmp/.yp-ws-{uuid4().hex}.tar.gz"
        try:
            await self._run_fs_helper(
                "export_tar",
                tmp_archive,
                str(self._max_workspace_files),
                str(self._max_workspace_bytes),
                action_label="导出工作区快照",
            )
            total = 0
            stream = await self._sandbox.files.read_bytes_stream(tmp_archive, chunk_size=65536)
            async with aclosing(stream):
                with dest.open("wb") as out:
                    async for chunk in stream:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > self._max_workspace_bytes:
                            raise ValueError(f"工作区快照超过大小上限（{self._max_workspace_bytes} B）")
                        await asyncio.to_thread(out.write, chunk)
            return total
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"导出工作区快照失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        def _file_size_or_zero(path: Path) -> int:
            try:
                if not path.is_file():
                    return 0
                return int(path.stat().st_size)
            except OSError:
                return 0

        if await asyncio.to_thread(_file_size_or_zero, src) <= 0:
            return
        tmp_archive = f"/tmp/.yp-ws-{uuid4().hex}.tar.gz"
        try:
            with src.open("rb") as stream:
                await self._sandbox.files.write_file(tmp_archive, stream, mode=600)
            await self._run_fs_helper(
                "import_tar",
                tmp_archive,
                str(self._max_workspace_files),
                str(self._max_workspace_bytes),
                action_label="恢复工作区快照",
            )
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"恢复工作区快照失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])

    async def export_snapshot_tar(self) -> bytes:
        tmp_archive = f"/tmp/.yp-ws-{uuid4().hex}.tar.gz"
        try:
            await self._run_fs_helper(
                "export_tar",
                tmp_archive,
                str(self._max_workspace_files),
                str(self._max_workspace_bytes),
                action_label="导出工作区快照",
            )
            return await self._sandbox.files.read_bytes(tmp_archive)
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"导出工作区快照失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])

    async def import_snapshot_tar(self, archive: bytes) -> None:
        if not archive:
            return
        tmp_archive = f"/tmp/.yp-ws-{uuid4().hex}.tar.gz"
        try:
            await self._sandbox.files.write_file(tmp_archive, archive, mode=600)
            await self._run_fs_helper(
                "import_tar",
                tmp_archive,
                str(self._max_workspace_files),
                str(self._max_workspace_bytes),
                action_label="恢复工作区快照",
            )
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"恢复工作区快照失败：{exc}") from None
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])


class OpenSandboxBackend:
    backend_name = "opensandbox"
    supports_background_commands = True

    def __init__(
        self,
        settings: CodeSandboxSettings,
        *,
        redis_enabled: bool = False,
        supports_network_deny: bool = True,
        deployment_id: str | None = None,
    ) -> None:
        self._settings = settings
        self._redis_enabled = redis_enabled
        self._supports_network_deny = bool(supports_network_deny)
        self._deployment_id = (deployment_id or "").strip() or current_deployment_id(settings)
        protocol, domain = _parse_service_url(settings.service_url)
        self._connection_config = ConnectionConfig(
            domain=domain,
            api_key=settings.service_api_key or None,
            protocol=protocol,
            request_timeout=timedelta(seconds=60),
        )
        # 仅对主代码沙箱镜像启用常驻预热池
        self._primary_pool_image = settings.image.strip()
        self._pools: dict[tuple[str, str, str], SandboxPoolAsync] = {}
        self._pool_is_in_memory: dict[tuple[str, str, str], bool] = {}
        self._pool_init_lock = asyncio.Lock()
        max_concurrent_creates = max(1, int(settings.max_concurrent_creates))
        self._cold_start_sem = asyncio.Semaphore(max_concurrent_creates)

    @property
    def deployment_id(self) -> str:
        return self._deployment_id

    def _network_policy(self, *, network_deny: bool | None = None) -> NetworkPolicy | None:
        deny = self._settings.enable_network_deny_policy if network_deny is None else bool(network_deny)
        if not deny:
            return None
        return NetworkPolicy(default_action="deny", egress=[])

    def _creation_spec(
        self,
        *,
        image: str,
        cpus: float,
        memory_mib: int,
        metadata: dict[str, str] | None = None,
        network_deny: bool | None = None,
    ) -> PoolCreationSpec:
        return PoolCreationSpec(
            image=image,
            entrypoint=SANDBOX_KEEPALIVE_ENTRYPOINT,
            resource={
                "cpu": str(cpus),
                "memory": f"{memory_mib}Mi",
            },
            env={
                "TMPDIR": "/tmp",
                "MPLCONFIGDIR": "/tmp/matplotlib",
            },
            metadata=metadata,
            network_policy=self._network_policy(network_deny=network_deny),
        )

    async def _build_pool_state_store(self) -> tuple[Any, bool]:
        if self._redis_enabled:
            try:
                redis = await get_redis_pool()
                return AsyncRedisPoolStateStore(redis=redis, key_prefix="ypoint:opensandbox:pool"), False
            except Exception as exc:
                logger.warning("OpenSandbox Redis 预热池状态存储不可用，降级为进程内状态存储：{}", type(exc).__name__)
        return InMemoryAsyncPoolStateStore(), True

    async def _ensure_pool(self, *, image: str, cpus: float, memory_mib: int) -> SandboxPoolAsync | None:
        if self.supports_persistent_workspace_volumes:
            return None
        if self._settings.warm_pool_max_idle <= 0 or not self._primary_pool_image or image != self._primary_pool_image:
            return None
        key = (image, str(cpus), f"{memory_mib}Mi")
        pool = self._pools.get(key)
        if pool is not None:
            return pool
        async with self._pool_init_lock:
            pool = self._pools.get(key)
            if pool is not None:
                return pool
            state_store, is_in_memory = await self._build_pool_state_store()
            pool_slug = _pool_slug(
                image,
                cpus,
                memory_mib,
                network_deny=self._settings.enable_network_deny_policy,
                service_url=self._settings.service_url,
            )
            pool = SandboxPoolAsync(
                pool_name=pool_slug,
                max_idle=self._settings.warm_pool_max_idle,
                state_store=state_store,
                connection_config=self._connection_config,
                creation_spec=self._creation_spec(
                    image=image,
                    cpus=cpus,
                    memory_mib=memory_mib,
                    metadata={
                        "y_point_managed": "1",
                        "y_point_deployment": self._deployment_id,
                        "y_point_pool": pool_slug,
                    },
                ),
                idle_timeout=timedelta(seconds=max(300, self._settings.idle_ttl_seconds)),
            )
            await pool.start()
            self._pools[key] = pool
            self._pool_is_in_memory[key] = is_in_memory
            return pool

    @property
    def supports_native_skill_mounts(self) -> bool:
        return bool(self._settings.skill_cache_volume.strip())

    @property
    def supports_persistent_workspace_volumes(self) -> bool:
        return bool(self._settings.workspace_volume.strip() and self._settings.workspace_dir.strip())

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=self._supports_network_deny,
            supports_native_skill_mounts=self.supports_native_skill_mounts,
            supports_persistent_workspace_volumes=self.supports_persistent_workspace_volumes,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
            supports_mount_plan=True,
        )

    def resolve_workspace_host_dir(self, scope_key: str) -> Path | None:
        if not self.supports_persistent_workspace_volumes:
            return None
        return Path(self._settings.workspace_dir.strip()).expanduser() / scope_workspace_subpath(scope_key)

    def _prepare_workspace_host_dir(self, scope_key: str, *, read_only: bool = False) -> tuple[Path, str]:
        sub_path = scope_workspace_subpath(scope_key)
        root = Path(self._settings.workspace_dir.strip()).expanduser()
        root.mkdir(parents=True, exist_ok=True)
        ws_dir = root / sub_path
        ws_dir.mkdir(parents=True, exist_ok=True)
        if not read_only:
            with suppress(PermissionError):
                os.chmod(ws_dir, 0o777)
            output_dir = ws_dir / "output"
            output_dir.mkdir(parents=True, exist_ok=True)
            with suppress(PermissionError):
                os.chmod(output_dir, 0o777)
        return ws_dir, sub_path

    def _build_workspace_volume(self, sub_path: str, *, read_only: bool = False) -> Volume:
        claim_name = self._settings.workspace_volume.strip()
        return Volume(
            name="workspace",
            pvc=PVC(claim_name=claim_name, create_if_not_exists=False),
            sub_path=sub_path,
            mount_path="/workspace",
            read_only=read_only,
        )

    def _build_skill_volumes(self, skill_mounts: Sequence[SandboxSkillMount]) -> list[Volume]:
        claim_name = self._settings.skill_cache_volume.strip()
        if not claim_name or not skill_mounts:
            return []
        volumes: list[Volume] = []
        for idx, mount in enumerate(sorted(skill_mounts, key=lambda item: item.name)):
            clean_name = validate_skill_relpath(mount.name)
            if "/" in clean_name:
                raise ValueError(f"非法的 Skill 挂载目录名：{mount.name}")
            volumes.append(
                Volume(
                    name=f"skill-{idx}",
                    pvc=PVC(claim_name=claim_name, create_if_not_exists=False),
                    sub_path=mount.volume_sub_path,
                    mount_path=f"/skills/{clean_name}",
                    read_only=True,
                )
            )
        return volumes

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> OpenSandboxComputeInstance:
        validate_mount_plan_against_capabilities(mount_plan, self.capabilities)
        eff_readonly = mount_plan.workspace_mount.read_only
        eff_network_deny = mount_plan.network_deny
        eff_skill_mounts: Sequence[SandboxSkillMount] = mount_plan.skill_mounts
        eff_source_scope = mount_plan.workspace_source_scope_key or mount_plan.scope_key
        eff_spec = mount_plan.resource_spec
        eff_max_bytes = mount_plan.limits.max_workspace_bytes
        eff_max_files = mount_plan.limits.max_workspace_files

        timeout = timedelta(seconds=max(120, ttl_seconds))
        eff_cpus = eff_spec.cpus
        eff_memory_mib = eff_spec.memory_mib
        use_warm_pool = (
            eff_spec.profile == "standard"
            and eff_network_deny == self._settings.enable_network_deny_policy
        )
        volumes: list[Volume] = []
        ws_dir: Path | None = None
        if self.supports_persistent_workspace_volumes:
            ws_dir, ws_sub_path = await asyncio.to_thread(
                self._prepare_workspace_host_dir,
                eff_source_scope,
                read_only=eff_readonly,
            )
            volumes.append(self._build_workspace_volume(ws_sub_path, read_only=eff_readonly))
        volumes.extend(self._build_skill_volumes(eff_skill_mounts))
        pool = (
            await self._ensure_pool(
                image=self._settings.image,
                cpus=eff_cpus,
                memory_mib=eff_memory_mib,
            )
            if (not volumes and use_warm_pool)
            else None
        )
        sanitized_scope = _sanitize_metadata_label(mount_plan.scope_key)
        if identity is not None:
            remote_meta = identity.remote_metadata(sanitized_scope=sanitized_scope)
        else:
            remote_meta = {
                "y_point_managed": "1",
                "y_point_deployment": self._deployment_id,
                "y_point_scope": sanitized_scope,
                "y_point_lease_id": "",
            }
        sandbox: Sandbox | None = None
        try:
            if pool is not None:
                sandbox = await pool.acquire(
                    sandbox_timeout=timeout,
                    policy=AcquirePolicy.RETRY_NEXT_IDLE_THEN_CREATE,
                )
                patch_meta = getattr(sandbox, "patch_metadata", None)
                if not callable(patch_meta):
                    if identity is not None:
                        raise SandboxConfigurationError("预热池实例不支持 patch_metadata 归属绑定，拒绝领取")
                else:
                    await patch_meta({**remote_meta, "y_point_pool": ""})
            else:
                spec = self._creation_spec(
                    image=self._settings.image,
                    cpus=eff_cpus,
                    memory_mib=eff_memory_mib,
                    network_deny=eff_network_deny,
                )
                async with self._cold_start_sem:
                    sandbox = await Sandbox.create(
                        spec.image,
                        entrypoint=spec.entrypoint,
                        resource=spec.resource,
                        env=spec.env,
                        network_policy=spec.network_policy,
                        volumes=volumes or None,
                        timeout=timeout,
                        ready_timeout=timedelta(seconds=45),
                        metadata=remote_meta,
                        connection_config=self._connection_config,
                    )
            skip_dirs = bool(
                ws_dir is not None
                and self._primary_pool_image
                and self._settings.image.strip() == self._primary_pool_image
            )
            if not skip_dirs:
                dirs_to_create = [
                    WriteEntry(path="/input", mode=555),
                    WriteEntry(path="/skills", mode=555),
                ]
                if ws_dir is None:
                    dirs_to_create.insert(0, WriteEntry(path="/workspace", mode=755))
                await sandbox.files.create_directories(dirs_to_create)
            return OpenSandboxComputeInstance(
                sandbox,
                workspace_dir=ws_dir,
                max_workspace_bytes=eff_max_bytes,
                max_workspace_files=eff_max_files,
                workspace_readonly=eff_readonly,
                network_deny=eff_network_deny,
                mount_plan=mount_plan,
                provisioning_identity=identity,
            )
        except BaseException as exc:
            if sandbox is not None:
                with suppress(Exception):
                    await sandbox.kill()
                with suppress(Exception):
                    await sandbox.close()
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise SandboxConfigurationError(f"独立 OpenSandbox 会话沙箱创建失败：{exc}") from None

    async def connect(
        self,
        instance_id: str,
        *,
        provisioned_contract: ProvisionedSandboxContract | None = None,
        mount_plan: MountPlan | None = None,
    ) -> OpenSandboxComputeInstance | None:
        try:
            sandbox = await Sandbox.connect(
                instance_id,
                connection_config=self._connection_config,
                connect_timeout=timedelta(seconds=10),
            )
            eff_readonly = bool(provisioned_contract.workspace_readonly) if provisioned_contract is not None else False
            eff_network_deny = bool(provisioned_contract.network_deny) if provisioned_contract is not None else False
            eff_max_bytes = (
                mount_plan.limits.max_workspace_bytes if mount_plan is not None else self._settings.workspace_max_bytes
            )
            eff_max_files = (
                mount_plan.limits.max_workspace_files if mount_plan is not None else self._settings.workspace_max_files
            )
            ws_dir: Path | None = None
            if self.supports_persistent_workspace_volumes:
                ws_scope = (
                    (mount_plan.workspace_source_scope_key or mount_plan.scope_key)
                    if mount_plan is not None
                    else (provisioned_contract.scope_key if provisioned_contract is not None else None)
                )
                if ws_scope:
                    ws_dir = self.resolve_workspace_host_dir(ws_scope)
            return OpenSandboxComputeInstance(
                sandbox,
                workspace_dir=ws_dir,
                max_workspace_bytes=eff_max_bytes,
                max_workspace_files=eff_max_files,
                workspace_readonly=eff_readonly,
                network_deny=eff_network_deny,
                mount_plan=mount_plan if provisioned_contract is not None else None,
            )
        except Exception as exc:
            if _is_sandbox_missing_error(exc):
                return None
            raise SandboxExecutionError(RunCallFailure.CONNECTION_FAILED, f"连接会话沙箱失败：{exc}") from None

    def open_workspace_storage(
        self,
        instance: ComputeInstance,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> WorkspaceStorage:
        """为 OpenSandboxComputeInstance 返回后端私有存储适配器（不向 ComputeInstance 暴露文件方法）。"""
        del lock_registry
        if not isinstance(instance, OpenSandboxComputeInstance):
            raise TypeError(f"期望 OpenSandboxComputeInstance，收到 {type(instance).__name__}")
        ws_dir = instance._workspace_dir
        if ws_dir is None and scope_key and self.supports_persistent_workspace_volumes:
            ws_dir = self.resolve_workspace_host_dir(scope_key)
            instance._workspace_dir = ws_dir
        return _OpenSandboxRemoteWorkspaceStorage(
            instance._sandbox,
            workspace_dir=ws_dir,
            max_workspace_bytes=instance._max_workspace_bytes,
            max_workspace_files=instance._max_workspace_files,
            workspace_readonly=instance._workspace_readonly,
        )

    async def renew_instance(self, instance: ComputeInstance, ttl_seconds: int) -> None:
        if not isinstance(instance, OpenSandboxComputeInstance):
            raise TypeError(f"期望 OpenSandboxComputeInstance，收到 {type(instance).__name__}")
        await instance._sandbox.renew(timedelta(seconds=max(60, ttl_seconds)))

    async def release_instance_client(self, instance: ComputeInstance) -> None:
        """仅关闭本地 HTTP 客户端连接池，保留远端会话容器。"""
        if isinstance(instance, OpenSandboxComputeInstance):
            with suppress(Exception):
                await instance._sandbox.close()

    async def seal_readonly_workspace(self, instance: ComputeInstance) -> None:
        """在无共享卷的临时只读容器内强制将 /workspace 置为只读权限并记录不可变清单摘要；失败时 fail-closed 拒绝继续运行。"""
        if not isinstance(instance, OpenSandboxComputeInstance):
            raise TypeError(f"期望 OpenSandboxComputeInstance，收到 {type(instance).__name__}")
        try:
            execution = await _run_command_with_interrupt(
                instance._sandbox,
                "chmod -R a-w /workspace",
                opts=RunCommandOpts(
                    working_directory="/workspace",
                    timeout=timedelta(seconds=10),
                ),
                wait_timeout=12,
            )
            exit_code, stdout, stderr = _format_execution_streams(execution)
        except Exception as exc:
            raise SandboxConfigurationError(f"无法在远端沙箱施加只读 /workspace 隔离：{type(exc).__name__}") from None
        if exit_code != 0:
            raise SandboxConfigurationError(
                f"无法在远端沙箱施加只读 /workspace 隔离（exit={exit_code}）：{stderr.strip()}"
            )
        manifest: str | None = None
        if stdout.strip():
            with suppress(Exception):
                parsed = json.loads(stdout.strip().splitlines()[-1])
                if isinstance(parsed, dict) and parsed.get("manifest"):
                    manifest = str(parsed["manifest"]).strip()
        if not manifest:
            with suppress(Exception):
                manifest = await instance._compute_readonly_workspace_manifest()
        instance._sealed_workspace_manifest = manifest

    async def list_managed_sandboxes(self) -> list[dict[str, Any]]:
        """通过 SandboxManager.create(self._connection_config).list_sandbox_infos 拉取 y_point_managed='1' 的全部远端沙箱实例摘要。"""
        mgr = await SandboxManager.create(self._connection_config)
        results: list[dict[str, Any]] = []
        try:
            page = 1
            while page <= 50:
                paged = await mgr.list_sandbox_infos(
                    SandboxFilter(
                        metadata={"y_point_managed": "1"},
                        page=page,
                        page_size=100,
                    )
                )
                for info in paged.sandbox_infos:
                    status_state = str(info.status.state) if getattr(info, "status", None) is not None else ""
                    results.append(
                        {
                            "id": str(info.id),
                            "state": status_state,
                            "created_at": getattr(info, "created_at", None),
                            "metadata": dict(info.metadata or {}),
                        }
                    )
                pagination = getattr(paged, "pagination", None)
                if pagination is None or not getattr(pagination, "has_next_page", False):
                    break
                page += 1
        finally:
            with suppress(Exception):
                await mgr.close()
        return results

    async def kill_remote_sandbox(self, sandbox_id: str) -> None:
        """通过 SandboxManager.kill_sandbox 幂等终止指定远端孤儿沙箱（404 视为已清理）。"""
        mgr = await SandboxManager.create(self._connection_config)
        try:
            try:
                await mgr.kill_sandbox(sandbox_id)
            except Exception as exc:
                if _is_sandbox_missing_error(exc):
                    return
                raise
        finally:
            with suppress(Exception):
                await mgr.close()

    async def cleanup_provisioning_leak(
        self,
        *,
        identity: ProvisioningIdentity | None = None,
        active_sandbox_id: str | None = None,
    ) -> dict[str, int]:
        """仅精确查杀可证明由本次失败创建尝试创建、且未合法激活的远端容器；归属不明/代次不符/池实例一律保留并报告。"""
        report = {
            "killed": 0,
            "skipped_pool": 0,
            "skipped_active": 0,
            "skipped_unproven": 0,
            "skipped_generation_mismatch": 0,
        }
        if identity is None:
            return report
        try:
            managed = await self.list_managed_sandboxes()
        except Exception as exc:
            logger.warning(
                "预创建失败后拉取远端托管沙箱列表失败 scope={} lease_id={} gen={} err={}",
                identity.scope_key,
                identity.lease_id,
                identity.generation,
                type(exc).__name__,
            )
            return report

        target_lease = str(identity.lease_id)
        target_tenant = str(int(identity.tenant_id))
        target_gen = str(identity.generation)
        target_marker = identity.creation_marker
        target_deployment = identity.deployment_id
        for item in managed:
            state = str(item.get("state") or "").upper()
            if state in {"TERMINATED", "KILLED", "STOPPED"}:
                continue
            sid = str(item.get("id") or "").strip()
            if not sid:
                continue
            meta = item.get("metadata") or {}
            if not isinstance(meta, dict):
                report["skipped_unproven"] += 1
                continue
            pool_tag = str(meta.get("y_point_pool") or "").strip()
            if pool_tag:
                report["skipped_pool"] += 1
                continue
            if active_sandbox_id and sid == active_sandbox_id:
                report["skipped_active"] += 1
                continue
            dep_tag = str(meta.get("y_point_deployment") or "").strip()
            tenant_tag = str(meta.get("y_point_tenant") or "").strip()
            lease_tag = str(meta.get("y_point_lease_id") or "").strip()
            gen_tag = str(meta.get("y_point_generation") or "").strip()
            marker_tag = str(meta.get("y_point_marker") or "").strip()
            if not dep_tag or not gen_tag or not marker_tag:
                if lease_tag == target_lease:
                    report["skipped_unproven"] += 1
                    logger.warning(
                        "失败清理跳过缺少完整代次/归属标记的远端沙箱 sid={} lease_id={} dep={} gen={} marker={}",
                        sid,
                        target_lease,
                        dep_tag,
                        gen_tag,
                        bool(marker_tag),
                    )
                continue
            if dep_tag != target_deployment:
                if lease_tag == target_lease:
                    report["skipped_unproven"] += 1
                continue
            if lease_tag != target_lease:
                continue
            if tenant_tag and tenant_tag != target_tenant:
                report["skipped_unproven"] += 1
                logger.warning(
                    "失败清理跳过租户归属失配的远端沙箱 sid={} lease_id={} expected_tenant={} actual_tenant={}",
                    sid,
                    target_lease,
                    target_tenant,
                    tenant_tag,
                )
                continue
            if gen_tag != target_gen or marker_tag != target_marker:
                report["skipped_generation_mismatch"] += 1
                logger.info(
                    "失败清理保留不同代次远端沙箱 sid={} lease_id={} expected_gen={} actual_gen={}",
                    sid,
                    target_lease,
                    target_gen,
                    gen_tag,
                )
                continue
            try:
                await self.kill_remote_sandbox(sid)
                report["killed"] += 1
            except Exception as exc:
                logger.warning("查杀预创建泄漏沙箱失败 sid={} gen={} err={}", sid, target_gen, type(exc).__name__)
        return report

    async def aclose(self) -> None:
        async with self._pool_init_lock:
            entries = [(key, pool, self._pool_is_in_memory.get(key, False)) for key, pool in self._pools.items()]
            self._pools.clear()
            self._pool_is_in_memory.clear()
        for _, pool, is_in_memory in entries:
            if is_in_memory:
                with suppress(Exception):
                    await pool.release_all_idle_parallel()
            with suppress(Exception):
                await pool.shutdown(graceful=False)


__all__ = [
    "OpenSandboxBackend",
    "OpenSandboxComputeInstance",
    "SANDBOX_FS_HELPER",
    "SANDBOX_KEEPALIVE_ENTRYPOINT",
]
