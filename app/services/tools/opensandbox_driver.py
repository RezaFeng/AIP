import asyncio
import json
import secrets
import shlex
import time
from contextlib import suppress
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit

from code_interpreter import CodeInterpreter, SupportedLanguage
from code_interpreter.models.code import CodeContext
from opensandbox import Sandbox
from opensandbox._async_pool_store import InMemoryAsyncPoolStateStore
from opensandbox.config import ConnectionConfig
from opensandbox.exceptions import SandboxException
from opensandbox.models.execd import Execution, RunCommandOpts
from opensandbox.models.sandboxes import NetworkPolicy, NetworkRule
from opensandbox.pool_async import SandboxPoolAsync
from opensandbox.pool_types import AcquirePolicy, PoolCreationSpec

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings
from app.services.tools.resources import SandboxConfigurationError, SandboxExecutionError
from app.services.tools.sandbox_provider import (
    MAX_CODE_BYTES,
    MAX_COMMAND_BYTES,
    MAX_OUTPUT_FILE_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    MAX_WORKSPACE_BYTES,
    MAX_WORKSPACE_FILES,
    SandboxExecResult,
    SandboxFileEntry,
    SandboxOutputFile,
    truncate_text,
    validate_output_filename,
    validate_sandbox_relpath,
)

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


class OpenSandboxInstance:
    def __init__(self, sandbox: Sandbox, interpreter: CodeInterpreter, context: CodeContext) -> None:
        self._sandbox = sandbox
        self._interpreter = interpreter
        self._context = context
        self.sandbox_id = sandbox.id
        self.context_id = context.id

    async def _run_helper_cmd(self, script: str, *, timeout_seconds: int = 30) -> Execution:
        return await self._sandbox.commands.run(
            script,
            opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=timeout_seconds)),
        )

    async def _snapshot_output_dir(self) -> dict[str, tuple[int, int, str]]:
        py_src = (
            "import hashlib, json, os, stat\n"
            "os.makedirs('/output', exist_ok=True)\n"
            "out = []\n"
            "for n in sorted(os.listdir('/output')):\n"
            "  if n.startswith('.'):\n"
            "    continue\n"
            "  p = os.path.join('/output', n)\n"
            "  st = os.lstat(p)\n"
            "  if stat.S_ISLNK(st.st_mode):\n"
            "    raise SystemExit(f'symlink:{n}')\n"
            "  if not stat.S_ISREG(st.st_mode):\n"
            "    continue\n"
            "  digest = ''\n"
            f"  if 0 < st.st_size <= {MAX_OUTPUT_FILE_BYTES}:\n"
            "    h = hashlib.sha256()\n"
            "    with open(p, 'rb') as fp:\n"
            "      while True:\n"
            "        chunk = fp.read(65536)\n"
            "        if not chunk:\n"
            "          break\n"
            "        h.update(chunk)\n"
            "    digest = h.hexdigest()\n"
            "  out.append([n, st.st_size, st.st_mtime_ns, digest])\n"
            "print(json.dumps(out))\n"
        )
        probe = await self._run_helper_cmd(f"python -c {shlex.quote(py_src)}", timeout_seconds=15)
        exit_code, stdout, stderr = _format_execution_streams(probe)
        if exit_code != 0:
            if "symlink:" in stderr:
                raise ValueError(f"禁止输出符号链接文件: {stderr.strip()}")
            return {}
        entries = json.loads(stdout.strip() or "[]")
        return {str(name): (int(size), int(mtime_ns), str(digest)) for name, size, mtime_ns, digest in entries}

    async def _collect_changed_output_files(
        self,
        before: dict[str, tuple[int, int, str]],
    ) -> list[SandboxOutputFile]:
        after = await self._snapshot_output_dir()
        collected: list[SandboxOutputFile] = []
        for name in sorted(after):
            meta = after[name]
            if before.get(name) == meta:
                continue
            size = meta[0]
            if size <= 0 or size > MAX_OUTPUT_FILE_BYTES:
                raise ValueError(f"输出文件为空或超过单文件 10 MiB 限制: {name}")
            raw = await self._sandbox.files.read_bytes(f"/output/{name}")
            collected.append(SandboxOutputFile(filename=name, content=raw))
        return collected

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult:
        if not isinstance(code, str) or not code.strip():
            raise ValueError("待执行的 Python 代码不能为空")
        if len(code.encode("utf-8")) > MAX_CODE_BYTES:
            raise ValueError("Python 代码不能超过 64 KiB")
        if timeout_seconds <= 0:
            raise ValueError("代码执行超时配置无效")
        before_outputs = await self._snapshot_output_dir()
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
        outputs = await self._collect_changed_output_files(before_outputs) if exit_code == 0 else []
        return SandboxExecResult(
            exit_code=exit_code,
            stdout=stdout,
            stderr=stderr,
            stdout_truncated=stdout_trunc,
            stderr_truncated=stderr_trunc,
            duration_ms=duration_ms,
            output_files=outputs,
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
                rel = validate_sandbox_relpath(cleaned_cwd.removeprefix("/workspace/"), allow_inputs=True)
                safe_cwd = f"/workspace/{rel}"
            else:
                rel = validate_sandbox_relpath(cleaned_cwd, allow_inputs=True)
                safe_cwd = f"/workspace/{rel}"
        before_outputs = await self._snapshot_output_dir()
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
        outputs = await self._collect_changed_output_files(before_outputs) if exit_code == 0 else []
        return SandboxExecResult(
            exit_code=exit_code,
            stdout=stdout,
            stderr=stderr,
            stdout_truncated=stdout_trunc,
            stderr_truncated=stderr_trunc,
            duration_ms=duration_ms,
            output_files=outputs,
        )

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        allow_inputs = rel_path.startswith("inputs/")
        clean = validate_sandbox_relpath(rel_path, allow_inputs=allow_inputs)
        full_path = f"/workspace/{clean}"
        parent = str(Path(full_path).parent)
        await self._run_helper_cmd(f"mkdir -p {shlex.quote(parent)}", timeout_seconds=10)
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
        clean = validate_sandbox_relpath(rel_path, allow_inputs=True)
        try:
            return await self._sandbox.files.read_bytes(f"/workspace/{clean}")
        except Exception as exc:
            raise FileNotFoundError(f"工作区文件不存在：{clean}") from exc

    async def read_output_file(self, filename: str) -> bytes:
        clean = validate_output_filename(filename)
        py_src = (
            "import os, stat\n"
            f"p = os.path.join('/output', {clean!r})\n"
            "if not os.path.lexists(p):\n"
            "  raise SystemExit(2)\n"
            "st = os.lstat(p)\n"
            "if stat.S_ISLNK(st.st_mode):\n"
            "  raise SystemExit(3)\n"
            "if not stat.S_ISREG(st.st_mode):\n"
            "  raise SystemExit(2)\n"
        )
        probe = await self._run_helper_cmd(f"python -c {shlex.quote(py_src)}", timeout_seconds=10)
        exit_code, _, _ = _format_execution_streams(probe)
        if exit_code == 3:
            raise ValueError(f"禁止输出符号链接文件: {clean}")
        if exit_code != 0:
            raise FileNotFoundError(f"输出目录文件不存在：/output/{clean}")
        try:
            return await self._sandbox.files.read_bytes(f"/output/{clean}")
        except Exception as exc:
            raise FileNotFoundError(f"输出目录文件不存在：/output/{clean}") from exc

    async def list_files(self, *, include_inputs: bool = True) -> list[SandboxFileEntry]:
        inc_flag = "True" if include_inputs else "False"
        py_src = (
            "import json, os, stat\n"
            f"inc = {inc_flag}\n"
            "base = '/workspace'\n"
            "out = []\n"
            "for d, dirs, files in os.walk(base, followlinks=False):\n"
            "  rel_d = os.path.relpath(d, base)\n"
            "  dirs[:] = [x for x in sorted(dirs) if not x.startswith('.yp-') and (inc or rel_d != '.' or x != 'inputs')]\n"
            "  for f in sorted(files):\n"
            "    if f.startswith('.yp-'):\n"
            "      continue\n"
            "    p = os.path.join(d, f)\n"
            "    if os.path.islink(p):\n"
            "      continue\n"
            "    st = os.lstat(p)\n"
            "    if stat.S_ISREG(st.st_mode):\n"
            "      out.append([os.path.relpath(p, base).replace(os.sep, '/'), st.st_size])\n"
            "print(json.dumps(out))\n"
        )
        probe = await self._run_helper_cmd(f"python -c {shlex.quote(py_src)}", timeout_seconds=15)
        exit_code, stdout, _ = _format_execution_streams(probe)
        if exit_code != 0:
            return []
        raw_items = json.loads(stdout.strip() or "[]")
        return [SandboxFileEntry(path=item[0], byte_size=int(item[1])) for item in raw_items]

    async def export_workspace_tar(self) -> bytes:
        tmp_archive = "/tmp/.yp-ws-export.tar.gz"
        py_src = (
            "import os, stat, tarfile\n"
            "base = '/workspace'\n"
            "count = 0\n"
            "total = 0\n"
            f"tf = tarfile.open('{tmp_archive}', 'w:gz')\n"
            "for d, dirs, files in os.walk(base, followlinks=False):\n"
            "  rel_d = os.path.relpath(d, base)\n"
            "  dirs[:] = [x for x in sorted(dirs) if not x.startswith('.yp-') and not (rel_d == '.' and x == 'inputs')]\n"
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
                "  if rel.startswith('/') or rel.startswith('..') or head in ('inputs', '') or head.startswith('.yp-'):\n"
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


class OpenSandboxProvider:
    provider_name = "opensandbox"

    def __init__(self, settings: CodeSandboxSettings) -> None:
        self._settings = settings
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

    async def _ensure_pool(self) -> SandboxPoolAsync | None:
        if self._settings.warm_pool_max_idle <= 0:
            return None
        if self._pool is None:
            self._pool = SandboxPoolAsync(
                pool_name="y-point-code-sandbox",
                max_idle=self._settings.warm_pool_max_idle,
                state_store=InMemoryAsyncPoolStateStore(),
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
                "mkdir -p /workspace/inputs /output && ln -sfn /workspace/inputs /input 2>/dev/null || true",
                opts=RunCommandOpts(working_directory="/workspace", timeout=timedelta(seconds=10)),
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
        except Exception:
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
            for rel, raw in files.items():
                target = rel if rel.startswith("/") else f"/app/{rel}"
                parent = str(Path(target).parent)
                await sandbox.commands.run(f"mkdir -p {shlex.quote(parent)}", opts=RunCommandOpts(timeout=timedelta(seconds=10)))
                await sandbox.files.write_file(target, raw, mode=644)
            stdin_path = "/tmp/.yp-stdin"
            await sandbox.files.write_file(stdin_path, stdin_bytes, mode=600)
            cmdline = " ".join(shlex.quote(part) for part in command) + f" < {stdin_path}"
            execution = await asyncio.wait_for(
                sandbox.commands.run(cmdline, opts=RunCommandOpts(working_directory="/app", timeout=timedelta(seconds=timeout_seconds))),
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
