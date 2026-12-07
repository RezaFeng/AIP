import asyncio
import json
import os
import shutil
import stat
import time
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable
from uuid import uuid4

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings, ScriptSandboxSettings, resolve_sandbox_root
from app.services.artifacts.store import MAX_FILES, MAX_GENERATED_FILE_BYTES
from app.services.tools.resources import (
    SandboxConfigurationError,
    SandboxExecutionError,
    async_managed_workspace,
    invalidate_verified_image,
    mark_resource_directory,
    read_bounded_stream,
    remove_container,
    remove_tree,
    resource_labels,
    was_oom_killed,
)

MAX_CODE_BYTES = 64 * 1024
MAX_STDOUT_BYTES = 16 * 1024
MAX_STDERR_BYTES = 8 * 1024
KERNEL_IDLE_TTL_SECONDS = 600

_KERNEL_SOURCE = """import json
import os
import sys
import traceback

proto_out = os.fdopen(os.dup(1), "w", encoding="utf-8", buffering=1)
proto_in = sys.stdin
namespace = {"__name__": "__main__"}

for raw_line in proto_in:
    raw_line = raw_line.strip()
    if not raw_line:
        continue
    req = json.loads(raw_line)
    seq = req["seq"]
    code_path = req["code_path"]
    out_file = open("/ctrl/stdout", "wb")
    err_file = open("/ctrl/stderr", "wb")
    os.dup2(out_file.fileno(), 1)
    os.dup2(err_file.fileno(), 2)
    sys.stdout = open(1, "w", encoding="utf-8", errors="replace", closefd=False)
    sys.stderr = open(2, "w", encoding="utf-8", errors="replace", closefd=False)
    exit_code = 0
    try:
        os.chdir("/workspace")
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
        except Exception:
            pass
        try:
            sys.stdout.close()
            sys.stderr.close()
        except Exception:
            pass
        out_file.close()
        err_file.close()
    proto_out.write(json.dumps({"seq": seq, "exit_code": exit_code}) + "\\n")
    proto_out.flush()
"""


def sandbox_user_spec() -> str:
    uid = os.getuid()
    gid = os.getgid()
    if uid == 0:
        return "65534:65534"
    return f"{uid}:{gid}"


@dataclass(frozen=True, slots=True)
class CodeInputFile:
    filename: str
    content: bytes


@dataclass(frozen=True, slots=True)
class CodeOutputFile:
    filename: str
    content: bytes


@dataclass(frozen=True, slots=True)
class CodeExecutionResult:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int
    output_files: list[CodeOutputFile]


class CodeSandboxBackend(Protocol):
    async def execute(
        self,
        code: str,
        *,
        input_files: Sequence[CodeInputFile],
        timeout_seconds: int,
    ) -> CodeExecutionResult: ...


@runtime_checkable
class StatefulWorkspaceSandbox(Protocol):
    async def execute_in_workspace(
        self,
        code: str,
        *,
        run_id: str,
        workspace_dir: Path,
        timeout_seconds: int,
    ) -> CodeExecutionResult: ...

    async def close_run(self, run_id: str) -> None: ...


@dataclass
class _RunKernelSession:
    run_id: str
    container_name: str
    ctrl_root: Path
    ctrl_dir: Path
    output_dir: Path
    workspace_dir: Path
    process: asyncio.subprocess.Process
    stderr_task: asyncio.Task[tuple[bytes, bool]]
    seq: int = 0


def _prepare_code_workspace(
    directory: str,
    code: str,
    input_files: Sequence[CodeInputFile],
) -> tuple[str, str, str]:
    root = Path(directory)
    os.chmod(root, 0o755)
    script_dir = root / "script"
    input_dir = root / "input"
    output_dir = root / "output"
    output_mode = 0o777 if os.getuid() == 0 else 0o755
    script_dir.mkdir(mode=0o755)
    input_dir.mkdir(mode=0o755)
    output_dir.mkdir(mode=output_mode)
    os.chmod(output_dir, output_mode)

    script_file = script_dir / "main.py"
    script_file.write_text(code, encoding="utf-8")
    os.chmod(script_file, 0o644)

    for item in input_files:
        safe_name = Path(item.filename).name
        if not safe_name or safe_name in {".", ".."}:
            raise ValueError("输入文件名无效")
        target = input_dir / safe_name
        target.write_bytes(item.content)
        os.chmod(target, 0o644)

    return (
        f"type=bind,src={script_file},dst=/app/main.py,readonly",
        f"type=bind,src={input_dir},dst=/input,readonly",
        f"type=bind,src={output_dir},dst=/output",
    )


def _prepare_kernel_root(sandbox_root: Path, run_id: str, resource_settings: ScriptSandboxSettings) -> tuple[Path, Path, Path]:
    sandbox_root.mkdir(mode=0o755, parents=True, exist_ok=True)
    ctrl_root = sandbox_root / f"code-run-{uuid4().hex}"
    ctrl_root.mkdir(mode=0o755, parents=True, exist_ok=False)
    os.chmod(ctrl_root, 0o755)
    mark_resource_directory(ctrl_root, KERNEL_IDLE_TTL_SECONDS, mcp_run_id=run_id, settings=resource_settings)
    dir_mode = 0o777 if os.getuid() == 0 else 0o755
    ctrl_dir = ctrl_root / "ctrl"
    output_dir = ctrl_root / "output"
    ctrl_dir.mkdir(mode=dir_mode)
    output_dir.mkdir(mode=dir_mode)
    os.chmod(ctrl_dir, dir_mode)
    os.chmod(output_dir, dir_mode)
    kernel_file = ctrl_dir / "kernel.py"
    kernel_file.write_text(_KERNEL_SOURCE, encoding="utf-8")
    os.chmod(kernel_file, 0o644)
    return ctrl_root, ctrl_dir, output_dir


def _clear_directory(directory: Path) -> None:
    if not directory.is_dir():
        return
    for entry in directory.iterdir():
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry, ignore_errors=True)
        else:
            entry.unlink(missing_ok=True)


def _read_bounded_file(path: Path, max_bytes: int) -> tuple[str, bool]:
    if not path.is_file() or path.is_symlink():
        return "", False
    with path.open("rb") as stream:
        data = stream.read(max_bytes + 1)
    truncated = len(data) > max_bytes
    return data[:max_bytes].decode("utf-8", errors="replace"), truncated


def _collect_output_files(output_dir: Path) -> list[CodeOutputFile]:
    collected: list[CodeOutputFile] = []
    if not output_dir.is_dir() or output_dir.is_symlink():
        return collected
    for entry in sorted(output_dir.iterdir(), key=lambda p: p.name):
        if entry.name.startswith("."):
            continue
        if entry.is_symlink():
            raise ValueError(f"禁止输出符号链接文件: {entry.name}")
        st = entry.lstat()
        if not stat.S_ISREG(st.st_mode):
            continue
        if st.st_size == 0 or st.st_size > MAX_GENERATED_FILE_BYTES:
            raise ValueError(f"输出文件为空或超过单文件 10 MiB 限制: {entry.name}")
        collected.append(CodeOutputFile(filename=entry.name, content=entry.read_bytes()))
        if len(collected) > MAX_FILES:
            raise ValueError(f"单次最多生成 {MAX_FILES} 个文件")
    return collected


def _validate_code_and_timeout(code: str, timeout_seconds: int) -> None:
    if not isinstance(code, str) or not code.strip():
        raise ValueError("待执行的 Python 代码不能为空")
    if len(code.encode("utf-8")) > MAX_CODE_BYTES:
        raise ValueError("Python 代码不能超过 64 KiB")
    if timeout_seconds <= 0:
        raise ValueError("代码执行超时配置无效")


class DockerCodeSandbox:
    def __init__(self, settings: CodeSandboxSettings | None = None) -> None:
        self._settings = settings if settings is not None else CodeSandboxSettings()
        self._run_sessions: dict[str, _RunKernelSession] = {}

    def _resource_settings(self) -> ScriptSandboxSettings:
        return ScriptSandboxSettings(
            storage_dir=self._settings.storage_dir,
            dependency_storage_dir=self._settings.dependency_storage_dir,
        )

    async def execute(
        self,
        code: str,
        *,
        input_files: Sequence[CodeInputFile],
        timeout_seconds: int,
    ) -> CodeExecutionResult:
        _validate_code_and_timeout(code, timeout_seconds)
        settings = self._settings
        image = settings.image
        resource_settings = self._resource_settings()
        sandbox_root = resolve_sandbox_root(settings.storage_dir)
        async with async_managed_workspace(sandbox_root, "code-", timeout_seconds, settings=resource_settings) as directory:
            script_mount, input_mount, output_mount = await asyncio.to_thread(
                _prepare_code_workspace,
                directory,
                code,
                input_files,
            )
            container_name = f"yp-code-{uuid4().hex}"
            command = ["timeout", "-s", "KILL", str(timeout_seconds + 2), "python", "-B", "/app/main.py"]
            started = time.perf_counter()
            process = await asyncio.create_subprocess_exec(
                "docker",
                "run",
                "--pull=never",
                "--log-driver=none",
                "--name",
                container_name,
                *resource_labels(timeout_seconds, settings=resource_settings),
                "--label",
                "y-point.operation=code_execution",
                "--network=none",
                "--read-only",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                f"--pids-limit={settings.pids_limit}",
                f"--memory={settings.memory_mib}m",
                f"--memory-swap={settings.memory_mib}m",
                f"--cpus={settings.cpus}",
                f"--user={sandbox_user_spec()}",
                f"--tmpfs=/tmp:rw,nosuid,nodev,size={settings.tmpfs_mib}m",
                f"--tmpfs=/work:rw,nosuid,nodev,size={settings.tmpfs_mib}m",
                "--ulimit",
                f"nofile={settings.nofile_limit}:{settings.nofile_limit}",
                "--mount",
                script_mount,
                "--mount",
                input_mount,
                "--mount",
                output_mount,
                "-e",
                "TMPDIR=/work",
                "-e",
                "MPLCONFIGDIR=/work/mpl",
                "--workdir=/output",
                image,
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            readers: list[asyncio.Task] = []
            try:
                assert process.stdout is not None and process.stderr is not None
                readers = [
                    asyncio.create_task(read_bounded_stream(process.stdout, max_bytes=MAX_STDOUT_BYTES, truncate=True)),
                    asyncio.create_task(read_bounded_stream(process.stderr, max_bytes=MAX_STDERR_BYTES, truncate=True)),
                    asyncio.create_task(process.wait()),
                ]
                (raw_stdout, stdout_truncated), (raw_stderr, stderr_truncated), _ = await asyncio.wait_for(
                    asyncio.gather(*readers),
                    timeout=timeout_seconds,
                )
                duration_ms = max(1, int((time.perf_counter() - started) * 1000))
                returncode = process.returncode if process.returncode is not None else 1
                if returncode == 137 and await was_oom_killed(container_name):
                    raise SandboxExecutionError(
                        RunCallFailure.MEMORY_LIMIT,
                        "代码执行失败：超过沙箱内存上限，请减少数据规模或分批处理",
                    )
                if b"No such image" in raw_stderr or b"pull access denied" in raw_stderr:
                    invalidate_verified_image(image)
                    raise SandboxConfigurationError("代码沙箱镜像不可用，请联系管理员构建或导入镜像")
                if returncode in (125, 126, 127):
                    raise SandboxConfigurationError("代码沙箱容器启动失败，请联系管理员检查 Docker 与挂载配置")
                outputs: list[CodeOutputFile] = []
                if returncode == 0:
                    outputs = await asyncio.to_thread(_collect_output_files, Path(directory) / "output")
                return CodeExecutionResult(
                    exit_code=returncode,
                    stdout=raw_stdout.decode("utf-8", errors="replace"),
                    stderr=raw_stderr.decode("utf-8", errors="replace"),
                    stdout_truncated=stdout_truncated,
                    stderr_truncated=stderr_truncated,
                    duration_ms=duration_ms,
                    output_files=outputs,
                )
            finally:
                await remove_container(container_name)
                if process.returncode is None:
                    process.kill()
                    await process.wait()
                for reader in readers:
                    if not reader.done():
                        reader.cancel()

    async def _ensure_kernel_session(self, run_id: str, workspace_dir: Path, timeout_seconds: int) -> _RunKernelSession:
        existing = self._run_sessions.get(run_id)
        if existing is not None and existing.process.returncode is None and existing.workspace_dir == workspace_dir:
            return existing
        if existing is not None:
            await self.close_run(run_id)
        settings = self._settings
        resource_settings = self._resource_settings()
        sandbox_root = resolve_sandbox_root(settings.storage_dir)
        ctrl_root, ctrl_dir, output_dir = await asyncio.to_thread(
            _prepare_kernel_root,
            sandbox_root,
            run_id,
            resource_settings,
        )
        inputs_dir = workspace_dir / "inputs"
        inputs_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        container_name = f"yp-code-{uuid4().hex}"
        ttl = max(timeout_seconds, KERNEL_IDLE_TTL_SECONDS)
        process = await asyncio.create_subprocess_exec(
            "docker",
            "run",
            "-i",
            "--pull=never",
            "--log-driver=none",
            "--name",
            container_name,
            *resource_labels(ttl, mcp_run_id=run_id, settings=resource_settings),
            "--label",
            "y-point.operation=code_execution",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            f"--pids-limit={settings.pids_limit}",
            f"--memory={settings.memory_mib}m",
            f"--memory-swap={settings.memory_mib}m",
            f"--cpus={settings.cpus}",
            f"--user={sandbox_user_spec()}",
            f"--tmpfs=/tmp:rw,nosuid,nodev,size={settings.tmpfs_mib}m",
            f"--tmpfs=/work:rw,nosuid,nodev,size={settings.tmpfs_mib}m",
            "--ulimit",
            f"nofile={settings.nofile_limit}:{settings.nofile_limit}",
            "--mount",
            f"type=bind,src={ctrl_dir},dst=/ctrl",
            "--mount",
            f"type=bind,src={workspace_dir},dst=/workspace",
            "--mount",
            f"type=bind,src={inputs_dir},dst=/input,readonly",
            "--mount",
            f"type=bind,src={output_dir},dst=/output",
            "-e",
            "TMPDIR=/work",
            "-e",
            "MPLCONFIGDIR=/work/mpl",
            "--workdir=/workspace",
            settings.image,
            "python",
            "-B",
            "-u",
            "/ctrl/kernel.py",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert process.stderr is not None
        stderr_task = asyncio.create_task(read_bounded_stream(process.stderr, max_bytes=MAX_STDERR_BYTES, truncate=True))
        session = _RunKernelSession(
            run_id=run_id,
            container_name=container_name,
            ctrl_root=ctrl_root,
            ctrl_dir=ctrl_dir,
            output_dir=output_dir,
            workspace_dir=workspace_dir,
            process=process,
            stderr_task=stderr_task,
        )
        self._run_sessions[run_id] = session
        return session

    async def execute_in_workspace(
        self,
        code: str,
        *,
        run_id: str,
        workspace_dir: Path,
        timeout_seconds: int,
    ) -> CodeExecutionResult:
        _validate_code_and_timeout(code, timeout_seconds)
        resource_settings = self._resource_settings()
        started = time.perf_counter()
        session = await self._ensure_kernel_session(run_id, workspace_dir, timeout_seconds)
        session.seq += 1
        seq = session.seq
        cell_file = session.ctrl_dir / "cell.py"

        def _prep_cell() -> None:
            mark_resource_directory(
                session.ctrl_root,
                max(timeout_seconds, KERNEL_IDLE_TTL_SECONDS),
                mcp_run_id=run_id,
                settings=resource_settings,
            )
            _clear_directory(session.output_dir)
            cell_file.write_text(code, encoding="utf-8")
            os.chmod(cell_file, 0o644)
            (session.ctrl_dir / "stdout").unlink(missing_ok=True)
            (session.ctrl_dir / "stderr").unlink(missing_ok=True)

        await asyncio.to_thread(_prep_cell)
        assert session.process.stdin is not None and session.process.stdout is not None
        request_line = (json.dumps({"seq": seq, "code_path": "/ctrl/cell.py"}) + "\n").encode("utf-8")
        try:
            session.process.stdin.write(request_line)
            await session.process.stdin.drain()
            raw_reply = await asyncio.wait_for(session.process.stdout.readline(), timeout=timeout_seconds)
        except TimeoutError:
            await self.close_run(run_id)
            raise
        except (BrokenPipeError, ConnectionResetError, OSError):
            raw_reply = b""

        if not raw_reply:
            returncode = await session.process.wait()
            raw_docker_stderr = b""
            with suppress(Exception):
                raw_docker_stderr, _ = await asyncio.wait_for(session.stderr_task, timeout=2)
            container_name = session.container_name
            oom = returncode == 137 and await was_oom_killed(container_name)
            await self.close_run(run_id)
            if oom:
                raise SandboxExecutionError(
                    RunCallFailure.MEMORY_LIMIT,
                    "代码执行失败：超过沙箱内存上限，请减少数据规模或分批处理",
                )
            if b"No such image" in raw_docker_stderr or b"pull access denied" in raw_docker_stderr:
                invalidate_verified_image(self._settings.image)
                raise SandboxConfigurationError("代码沙箱镜像不可用，请联系管理员构建或导入镜像")
            if returncode in (125, 126, 127):
                raise SandboxConfigurationError("代码沙箱容器启动失败，请联系管理员检查 Docker 与挂载配置")
            raise SandboxExecutionError(
                RunCallFailure.REMOTE_ERROR,
                "代码沙箱内核异常退出，已重置会话，请重试当前步骤",
            )

        reply = json.loads(raw_reply.decode("utf-8"))
        exit_code = int(reply.get("exit_code", 1))
        duration_ms = max(1, int((time.perf_counter() - started) * 1000))

        def _collect_cell() -> tuple[str, bool, str, bool, list[CodeOutputFile]]:
            stdout_text, stdout_trunc = _read_bounded_file(session.ctrl_dir / "stdout", MAX_STDOUT_BYTES)
            stderr_text, stderr_trunc = _read_bounded_file(session.ctrl_dir / "stderr", MAX_STDERR_BYTES)
            outputs = _collect_output_files(session.output_dir) if exit_code == 0 else []
            _clear_directory(session.output_dir)
            return stdout_text, stdout_trunc, stderr_text, stderr_trunc, outputs

        stdout_text, stdout_trunc, stderr_text, stderr_trunc, outputs = await asyncio.to_thread(_collect_cell)
        return CodeExecutionResult(
            exit_code=exit_code,
            stdout=stdout_text,
            stderr=stderr_text,
            stdout_truncated=stdout_trunc,
            stderr_truncated=stderr_trunc,
            duration_ms=duration_ms,
            output_files=outputs,
        )

    async def close_run(self, run_id: str) -> None:
        session = self._run_sessions.pop(run_id, None)
        if session is None:
            return
        if session.process.stdin is not None and not session.process.stdin.is_closing():
            with suppress(Exception):
                session.process.stdin.close()
        await remove_container(session.container_name)
        if session.process.returncode is None:
            with suppress(ProcessLookupError):
                session.process.kill()
            with suppress(Exception):
                await asyncio.wait_for(session.process.wait(), timeout=3)
        if not session.stderr_task.done():
            session.stderr_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await session.stderr_task
        if session.ctrl_root.exists():
            with suppress(OSError):
                await asyncio.to_thread(remove_tree, session.ctrl_root)
