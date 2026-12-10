import asyncio
import json
import secrets
import shlex
import time
from typing import Any
from code_interpreter import CodeInterpreter, SupportedLanguage
from code_interpreter.models.code import CodeContext
from contextlib import suppress
from datetime import timedelta
from loguru import logger
from opensandbox import Sandbox
from opensandbox._async_pool_store import InMemoryAsyncPoolStateStore
from opensandbox.async_redis_pool_store import AsyncRedisPoolStateStore
from opensandbox.config import ConnectionConfig
from opensandbox.exceptions import SandboxApiException, SandboxException
from opensandbox.models.execd import Execution, RunCommandOpts
from opensandbox.models.filesystem import DirectoryListEntry, SearchEntry, WriteEntry
from opensandbox.models.sandboxes import NetworkPolicy, NetworkRule
from opensandbox.pool_async import SandboxPoolAsync
from opensandbox.pool_types import AcquirePolicy, PoolCreationSpec
from pathlib import Path
from urllib.parse import urlsplit

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings
from app.db.redis_client import get_redis_pool
from app.services.sandbox.contract import (
    MAX_CODE_BYTES,
    MAX_COMMAND_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    SandboxExecResult,
    SandboxFileEntry,
    truncate_text,
    validate_input_filename,
    validate_sandbox_relpath,
    validate_skill_relpath,
)
from app.services.sandbox.grep_kernel import GREP_KERNEL_SOURCE, WorkspaceGrepQuery
from app.services.sandbox.resources import SandboxConfigurationError, SandboxExecutionError


CODE_INTERPRETER_ENTRYPOINT = ["/opt/code-interpreter/code-interpreter.sh"]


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


def _format_execution_streams(execution: Execution) -> tuple[int, str, str]:
    stdout_parts = [item.text for item in execution.logs.stdout if item.text is not None]
    for res in execution.result:
        if getattr(res, "text", None):
            stdout_parts.append(str(res.text))
    stderr_parts = [item.text for item in execution.logs.stderr if item.text is not None]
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


class OpenSandboxInstance:
    def __init__(self, sandbox: Sandbox, interpreter: CodeInterpreter, context: CodeContext) -> None:
        self._sandbox = sandbox
        self._interpreter = interpreter
        self._context = context
        self.sandbox_id = sandbox.id
        self.context_id = context.id

    async def _run_helper_cmd(
        self,
        script: str,
        *,
        timeout_seconds: int = 30,
        envs: dict[str, str] | None = None,
    ) -> Execution:
        return await self._sandbox.commands.run(
            script,
            opts=RunCommandOpts(
                working_directory="/workspace",
                timeout=timedelta(seconds=timeout_seconds),
                envs=envs or None,
            ),
        )

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
        if not isinstance(code, str) or not code.strip():
            raise ValueError("待执行的 Python 代码不能为空")
        if len(code.encode("utf-8")) > MAX_CODE_BYTES:
            raise ValueError("Python 代码不能超过 64 KiB")
        if timeout_seconds <= 0:
            raise ValueError("代码执行超时配置无效")
        started = time.perf_counter()
        try:
            execution = await asyncio.wait_for(
                self._interpreter.codes.run(code, context=self._context),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            raise
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱代码执行失败：{exc}") from None
        duration_ms = max(1, int((time.perf_counter() - started) * 1000))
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
        safe_cwd = "/workspace"
        if cwd and cwd.strip() != "/workspace":
            cleaned_cwd = cwd.strip()
            if cleaned_cwd.startswith("/workspace/"):
                rel = validate_sandbox_relpath(cleaned_cwd.removeprefix("/workspace/"))
                safe_cwd = f"/workspace/{rel}"
            else:
                rel = validate_sandbox_relpath(cleaned_cwd)
                safe_cwd = f"/workspace/{rel}"
        started = time.perf_counter()
        try:
            execution = await asyncio.wait_for(
                self._sandbox.commands.run(
                    command,
                    opts=RunCommandOpts(
                        working_directory=safe_cwd,
                        timeout=timedelta(seconds=timeout_seconds),
                        envs=env or None,
                    ),
                ),
                timeout=timeout_seconds + 2,
            )
        except TimeoutError:
            raise
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"沙箱命令执行失败：{exc}") from None
        duration_ms = max(1, int((time.perf_counter() - started) * 1000))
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

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        clean = validate_sandbox_relpath(rel_path)
        full_path = f"/workspace/{clean}"
        parent = str(Path(full_path).parent)
        if parent != "/workspace":
            await self._sandbox.files.create_directories([WriteEntry(path=parent, mode=755)])
        if append:
            existing = b""
            with suppress(Exception):
                existing = await self._sandbox.files.read_bytes(full_path)
            payload = existing + data
        else:
            payload = data
        if len(payload) > MAX_WORKSPACE_BYTES:
            raise ValueError(f"工作区文件超过 {MAX_WORKSPACE_BYTES} 字节限制")
        await self._sandbox.files.write_file(full_path, payload, mode=644)
        return len(payload)

    async def read_file(self, rel_path: str) -> bytes:
        clean = validate_sandbox_relpath(rel_path)
        try:
            return await self._sandbox.files.read_bytes(f"/workspace/{clean}")
        except Exception as exc:
            raise FileNotFoundError(f"工作区文件不存在：{clean}") from exc

    async def _run_json_helper(
        self,
        py_src: str,
        *,
        envs: dict[str, str],
        action_label: str,
        timeout_seconds: int = 30,
    ) -> dict[str, Any]:
        try:
            execution = await self._run_helper_cmd(
                f"python -c {shlex.quote(py_src)}",
                timeout_seconds=timeout_seconds,
                envs=envs,
            )
        except SandboxException as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}失败：{exc}") from None
        exit_code, raw_out, raw_err = _format_execution_streams(execution)
        if exit_code != 0 or not raw_out.strip():
            raise SandboxExecutionError(
                RunCallFailure.REMOTE_ERROR,
                f"{action_label}失败：{raw_err.strip() or '空返回'}",
            )
        try:
            payload = json.loads(raw_out)
        except json.JSONDecodeError as exc:
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, f"{action_label}输出无法解析：{exc}") from None
        if not payload.get("ok"):
            message = str(payload.get("message") or f"{action_label}失败")
            if payload.get("error_type") == "FileNotFoundError":
                raise FileNotFoundError(message)
            raise ValueError(message)
        return payload

    async def delete_file(self, rel_path: str) -> None:
        clean = validate_sandbox_relpath(rel_path)
        py_src = (
            "import json, os, stat, sys\n"
            "base = '/workspace'\n"
            "rel = os.environ['YP_REL_PATH']\n"
            "cur = base\n"
            "for part in rel.split('/'):\n"
            "  cur = os.path.join(cur, part)\n"
            "  if os.path.islink(cur):\n"
            "    sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': '不允许删除符号链接路径'}, ensure_ascii=False))\n"
            "    raise SystemExit(0)\n"
            "if os.path.isdir(cur):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'不允许删除目录：{rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if not os.path.exists(cur):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'FileNotFoundError', 'message': f'工作区文件不存在：{rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "st = os.lstat(cur)\n"
            "if not stat.S_ISREG(st.st_mode):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'目标不是常规文件：{rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "os.unlink(cur)\n"
            "sys.stdout.write(json.dumps({'ok': True}, ensure_ascii=False))\n"
        )
        await self._run_json_helper(py_src, envs={"YP_REL_PATH": clean}, action_label="沙箱删除文件")

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int:
        src_clean = validate_sandbox_relpath(src_rel_path)
        dst_clean = validate_sandbox_relpath(dst_rel_path)
        if src_clean == dst_clean:
            raise ValueError("源路径与目标路径不能相同")
        py_src = (
            "import json, os, stat, sys\n"
            "base = '/workspace'\n"
            "src_rel = os.environ['YP_SRC_PATH']\n"
            "dst_rel = os.environ['YP_DST_PATH']\n"
            "overwrite = os.environ.get('YP_OVERWRITE') == '1'\n"
            "def safe_join(rel):\n"
            "  cur = base\n"
            "  for part in rel.split('/'):\n"
            "    cur = os.path.join(cur, part)\n"
            "    if os.path.islink(cur):\n"
            "      return None\n"
            "  return cur\n"
            "src = safe_join(src_rel)\n"
            "dst = safe_join(dst_rel)\n"
            "if src is None or dst is None:\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': '不允许操作符号链接路径'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if os.path.isdir(src):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'不允许移动目录：{src_rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if not os.path.exists(src):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'FileNotFoundError', "
            "'message': f'工作区源文件不存在：{src_rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if not stat.S_ISREG(os.lstat(src).st_mode):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'源路径不是常规文件：{src_rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if os.path.isdir(dst):\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'目标路径已存在同名目录：{dst_rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "if os.path.exists(dst) and not overwrite:\n"
            "  sys.stdout.write(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': f'目标文件已存在：{dst_rel}'}, ensure_ascii=False))\n"
            "  raise SystemExit(0)\n"
            "os.makedirs(os.path.dirname(dst), exist_ok=True)\n"
            "os.replace(src, dst)\n"
            "os.chmod(dst, 0o644)\n"
            "size = int(os.lstat(dst).st_size)\n"
            "sys.stdout.write(json.dumps({'ok': True, 'byte_size': size}, ensure_ascii=False))\n"
        )
        payload = await self._run_json_helper(
            py_src,
            envs={
                "YP_SRC_PATH": src_clean,
                "YP_DST_PATH": dst_clean,
                "YP_OVERWRITE": "1" if overwrite else "0",
            },
            action_label="沙箱移动文件",
        )
        return int(payload["byte_size"])

    async def list_files(self) -> list[SandboxFileEntry]:
        try:
            entries = await self._sandbox.files.search(SearchEntry(path="/workspace", pattern="*"))
        except SandboxException as exc:
            if _is_sandbox_missing_error(exc):
                return []
            raise
        items: list[SandboxFileEntry] = []
        prefix = "/workspace/"
        for entry in entries:
            if entry.entry_type != "file":
                continue
            if not entry.path.startswith(prefix):
                continue
            rel = entry.path[len(prefix) :]
            parts = rel.split("/")
            if not rel or any(part.startswith(".yp-") for part in parts):
                continue
            items.append(SandboxFileEntry(path=rel, byte_size=int(entry.size), mtime_ns=_entry_mtime_ns(entry)))
        items.sort(key=lambda item: item.path)
        return items

    async def grep_files(self, query: WorkspaceGrepQuery) -> dict[str, Any]:
        if query.root not in {"workspace", "input", "skills"}:
            raise ValueError("root 必须为 workspace、input 或 skills")
        grep_root = "/input" if query.root == "input" else "/skills" if query.root == "skills" else "/workspace"
        payload = await self._run_json_helper(
            GREP_KERNEL_SOURCE,
            envs={
                "YP_GREP_QUERY": json.dumps(query.to_dict(), ensure_ascii=False),
                "YP_GREP_ROOT": grep_root,
            },
            action_label="沙箱内容检索",
        )
        return payload["data"]

    async def write_input_file(self, filename: str, data: bytes) -> int:
        clean = validate_input_filename(filename)
        full_path = f"/input/{clean}"
        with suppress(Exception):
            await self._sandbox.files.delete_files([full_path])
        await self._sandbox.files.write_file(full_path, data, mode=444)
        return len(data)

    async def read_input_file(self, filename: str) -> bytes:
        clean = validate_input_filename(filename)
        try:
            return await self._sandbox.files.read_bytes(f"/input/{clean}")
        except Exception as exc:
            raise FileNotFoundError(f"输入文件不存在：{clean}") from exc

    async def delete_input_file(self, filename: str) -> None:
        clean = validate_input_filename(filename)
        with suppress(Exception):
            await self._sandbox.files.delete_files([f"/input/{clean}"])

    async def list_input_files(self) -> list[SandboxFileEntry]:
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

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        clean = validate_skill_relpath(rel_path)
        full_path = f"/skills/{clean}"
        parent = str(Path(full_path).parent)
        if parent != "/skills":
            await self._sandbox.files.create_directories([WriteEntry(path=parent, mode=755)])
        with suppress(Exception):
            await self._sandbox.files.delete_files([full_path])
        await self._sandbox.files.write_file(full_path, data, mode=444)
        return len(data)

    async def read_skill_file(self, rel_path: str) -> bytes:
        clean = validate_skill_relpath(rel_path)
        try:
            return await self._sandbox.files.read_bytes(f"/skills/{clean}")
        except Exception as exc:
            raise FileNotFoundError(f"技能文件不存在：{clean}") from exc

    async def delete_skill_file(self, rel_path: str) -> None:
        clean = validate_skill_relpath(rel_path)
        with suppress(Exception):
            await self._sandbox.files.delete_files([f"/skills/{clean}"])

    async def list_skill_files(self) -> list[SandboxFileEntry]:
        try:
            entries = await self._sandbox.files.search(SearchEntry(path="/skills", pattern="*"))
        except SandboxException as exc:
            if _is_sandbox_missing_error(exc):
                return []
            raise
        items: list[SandboxFileEntry] = []
        prefix = "/skills/"
        for entry in entries:
            if entry.entry_type != "file" or not entry.path.startswith(prefix):
                continue
            rel = entry.path[len(prefix) :]
            parts = rel.split("/")
            if not rel or any(part.startswith(".") for part in parts):
                continue
            items.append(SandboxFileEntry(path=rel, byte_size=int(entry.size), mtime_ns=_entry_mtime_ns(entry)))
        items.sort(key=lambda item: item.path)
        return items

    async def export_workspace_tar(self) -> bytes:
        tmp_archive = "/tmp/.yp-ws-export.tar.gz"
        py_src = (
            "import os, stat, tarfile\n"
            "base = '/workspace'\n"
            "count = 0\n"
            "total = 0\n"
            f"tf = tarfile.open('{tmp_archive}', 'w:gz')\n"
            "for d, dirs, files in os.walk(base, followlinks=False):\n"
            "  dirs[:] = [x for x in sorted(dirs) if not x.startswith('.yp-')]\n"
            "  for f in sorted(files):\n"
            "    if f.startswith('.yp-'):\n"
            "      continue\n"
            "    p = os.path.join(d, f)\n"
            "    if os.path.islink(p):\n"
            "      continue\n"
            "    st = os.lstat(p)\n"
            "    if not stat.S_ISREG(st.st_mode):\n"
            "      continue\n"
            "    count += 1\n"
            "    total += st.st_size\n"
            f"    if count > {MAX_WORKSPACE_FILES} or total > {MAX_WORKSPACE_BYTES}:\n"
            "      raise SystemExit(2)\n"
            "    tf.add(p, arcname=os.path.relpath(p, base).replace(os.sep, '/'))\n"
            "tf.close()\n"
        )
        res = await self._run_helper_cmd(f"python -c {shlex.quote(py_src)}", timeout_seconds=30)
        exit_code, _, _ = _format_execution_streams(res)
        if exit_code != 0:
            raise ValueError("导出工作区快照失败或超出容量上限")
        try:
            return await self._sandbox.files.read_bytes(tmp_archive)
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])

    async def import_workspace_tar(self, archive: bytes) -> None:
        if not archive:
            return
        tmp_archive = "/tmp/.yp-ws-import.tar.gz"
        await self._sandbox.files.write_file(tmp_archive, archive, mode=600)
        try:
            py_src = (
                "import os, posixpath, tarfile\n"
                f"tf = tarfile.open('{tmp_archive}', 'r:gz')\n"
                "for m in tf.getmembers():\n"
                "  if m.isdir():\n"
                "    continue\n"
                "  if not m.isfile() or m.issym() or m.islnk():\n"
                "    raise SystemExit(2)\n"
                "  rel = posixpath.normpath(m.name.lstrip('./'))\n"
                "  head = rel.split('/')[0]\n"
                "  if rel.startswith('/') or rel.startswith('..') or not head or head.startswith('.yp-'):\n"
                "    raise SystemExit(2)\n"
                "  dst = os.path.join('/workspace', rel)\n"
                "  os.makedirs(os.path.dirname(dst), exist_ok=True)\n"
                "  with tf.extractfile(m) as src, open(dst, 'wb') as out:\n"
                "    out.write(src.read())\n"
                "tf.close()\n"
            )
            res = await self._run_helper_cmd(f"python -c {shlex.quote(py_src)}", timeout_seconds=30)
            exit_code, _, _ = _format_execution_streams(res)
            if exit_code != 0:
                raise ValueError("恢复工作区快照失败")
        finally:
            with suppress(Exception):
                await self._sandbox.files.delete_files([tmp_archive])

    async def renew(self, ttl_seconds: int) -> None:
        await self._sandbox.renew(timedelta(seconds=max(60, ttl_seconds)))

    async def destroy(self) -> None:
        with suppress(Exception):
            await self._interpreter.aclose()
        with suppress(Exception):
            await self._sandbox.kill()
        with suppress(Exception):
            await self._sandbox.close()


class OpenSandboxBackend:
    backend_name = "opensandbox"

    def __init__(self, settings: CodeSandboxSettings, *, redis_enabled: bool = False) -> None:
        self._settings = settings
        self._redis_enabled = redis_enabled
        protocol, domain = _parse_service_url(settings.service_url)
        self._connection_config = ConnectionConfig(
            domain=domain,
            api_key=settings.service_api_key or None,
            protocol=protocol,
            request_timeout=timedelta(seconds=60),
        )
        self._pool: SandboxPoolAsync | None = None
        self._pool_started = False

    def _network_policy(self, allowed_egress_hosts: tuple[str, ...] = ()) -> NetworkPolicy | None:
        if not self._settings.enable_network_deny_policy and not allowed_egress_hosts:
            return None
        rules = [NetworkRule(action="allow", target=host) for host in allowed_egress_hosts]
        return NetworkPolicy(default_action="deny", egress=rules)

    def _creation_spec(self) -> PoolCreationSpec:
        return PoolCreationSpec(
            image=self._settings.image,
            entrypoint=CODE_INTERPRETER_ENTRYPOINT,
            resource={
                "cpu": str(self._settings.cpus),
                "memory": f"{self._settings.memory_mib}Mi",
            },
            env={
                "JUPYTER_HOST": "http://127.0.0.1:44771",
                "JUPYTER_PORT": "44771",
                "JUPYTER_TOKEN": secrets.token_hex(16),
                "TMPDIR": "/tmp",
                "MPLCONFIGDIR": "/tmp/matplotlib",
            },
            network_policy=self._network_policy(),
        )

    async def _build_pool_state_store(self):
        if self._redis_enabled:
            try:
                redis = await get_redis_pool()
                return AsyncRedisPoolStateStore(redis=redis, key_prefix="ypoint:opensandbox:pool")
            except Exception as exc:
                logger.warning("OpenSandbox Redis 预热池状态存储不可用，降级为进程内状态存储：{}", type(exc).__name__)
        return InMemoryAsyncPoolStateStore()

    async def _ensure_pool(self) -> SandboxPoolAsync | None:
        if self._settings.warm_pool_max_idle <= 0:
            return None
        if self._pool is None:
            state_store = await self._build_pool_state_store()
            self._pool = SandboxPoolAsync(
                pool_name="y-point-code-sandbox",
                max_idle=self._settings.warm_pool_max_idle,
                state_store=state_store,
                connection_config=self._connection_config,
                creation_spec=self._creation_spec(),
                idle_timeout=timedelta(seconds=max(300, self._settings.idle_ttl_seconds)),
            )
        if not self._pool_started:
            await self._pool.start()
            self._pool_started = True
        return self._pool

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> OpenSandboxInstance:
        timeout = timedelta(seconds=max(120, ttl_seconds))
        pool = await self._ensure_pool()
        sandbox: Sandbox | None = None
        try:
            if pool is not None:
                sandbox = await pool.acquire(
                    sandbox_timeout=timeout,
                    policy=AcquirePolicy.RETRY_NEXT_IDLE_THEN_CREATE,
                )
            else:
                spec = self._creation_spec()
                sandbox = await Sandbox.create(
                    spec.image,
                    entrypoint=spec.entrypoint,
                    resource=spec.resource,
                    env=spec.env,
                    network_policy=spec.network_policy,
                    timeout=timeout,
                    ready_timeout=timedelta(seconds=45),
                    metadata={"y_point_scope": scope_key[:64]},
                    connection_config=self._connection_config,
                )
            interpreter = await CodeInterpreter.create(sandbox=sandbox, ready_timeout=timedelta(seconds=30))
            context = await interpreter.codes.create_context(SupportedLanguage.PYTHON)
            await sandbox.commands.run(
                "if [ -L /input ]; then rm -f /input; fi; rm -rf /workspace/inputs /output 2>/dev/null || true; mkdir -p /workspace /input",
                opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=10)),
            )
            await sandbox.files.create_directories(
                [
                    WriteEntry(path="/workspace", mode=755),
                    WriteEntry(path="/input", mode=755),
                ]
            )
            return OpenSandboxInstance(sandbox, interpreter, context)
        except Exception as exc:
            if sandbox is not None:
                with suppress(Exception):
                    await sandbox.kill()
                with suppress(Exception):
                    await sandbox.close()
            raise SandboxConfigurationError(f"独立 OpenSandbox 会话沙箱创建失败：{exc}") from None

    async def connect_session_sandbox(self, sandbox_id: str, *, context_id: str | None) -> OpenSandboxInstance | None:
        try:
            sandbox = await Sandbox.connect(
                sandbox_id,
                connection_config=self._connection_config,
                connect_timeout=timedelta(seconds=10),
            )
            interpreter = await CodeInterpreter.create(sandbox=sandbox, ready_timeout=timedelta(seconds=10))
            if context_id:
                context = CodeContext(id=context_id, language=SupportedLanguage.PYTHON)
            else:
                context = await interpreter.codes.create_context(SupportedLanguage.PYTHON)
            return OpenSandboxInstance(sandbox, interpreter, context)
        except Exception as exc:
            if _is_sandbox_missing_error(exc):
                return None
            raise SandboxExecutionError(RunCallFailure.CONNECTION_FAILED, f"连接会话沙箱失败：{exc}") from None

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
        sandbox = await Sandbox.create(
            image,
            entrypoint=["sh", "-c", "sleep 3600"],
            resource={
                "cpu": str(self._settings.cpus),
                "memory": f"{self._settings.memory_mib}Mi",
            },
            env=env or None,
            network_policy=self._network_policy(allowed_egress_hosts),
            timeout=timedelta(seconds=max(60, timeout_seconds + 30)),
            ready_timeout=timedelta(seconds=30),
            connection_config=self._connection_config,
        )
        try:
            work_dir = "/tmp/yp-app"
            unique_dirs: set[str] = {work_dir}
            write_entries: list[WriteEntry] = []
            for rel, raw in files.items():
                clean = rel.lstrip("/")
                if clean.startswith("app/"):
                    clean = clean.removeprefix("app/")
                target = f"{work_dir}/{clean}"
                unique_dirs.add(str(Path(target).parent))
                write_entries.append(WriteEntry(path=target, data=raw, mode=644))
            await sandbox.files.create_directories([WriteEntry(path=d, mode=755) for d in sorted(unique_dirs)])
            stdin_path = "/tmp/.yp-stdin"
            write_entries.append(WriteEntry(path=stdin_path, data=stdin_bytes, mode=600))
            await sandbox.files.write_files(write_entries)
            rewritten = [part.replace("/app/", f"{work_dir}/") for part in command]
            cmdline = " ".join(shlex.quote(part) for part in rewritten) + f" < {stdin_path}"
            execution = await asyncio.wait_for(
                sandbox.commands.run(cmdline, opts=RunCommandOpts(working_directory=work_dir, timeout=timedelta(seconds=timeout_seconds))),
                timeout=timeout_seconds + 2,
            )
            exit_code, stdout, stderr = _format_execution_streams(execution)
            return exit_code, stdout.encode("utf-8", errors="replace"), stderr.encode("utf-8", errors="replace")
        finally:
            with suppress(Exception):
                await sandbox.kill()
            with suppress(Exception):
                await sandbox.close()

    async def aclose(self) -> None:
        if self._pool is not None and self._pool_started:
            with suppress(Exception):
                await self._pool.shutdown(graceful=False)
            self._pool_started = False
