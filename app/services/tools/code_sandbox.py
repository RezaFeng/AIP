# -*- coding: utf-8 -*-
"""受限无网络 Python 代码执行沙箱契约及 Docker 实现。"""

import asyncio
import os
import stat
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from uuid import uuid4

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings, ScriptSandboxSettings, resolve_sandbox_root
from app.services.artifacts.store import MAX_FILES, MAX_GENERATED_FILE_BYTES
from app.services.tools.resources import (
    SandboxConfigurationError,
    SandboxExecutionError,
    async_managed_workspace,
    invalidate_verified_image,
    read_bounded_stream,
    remove_container,
    resource_labels,
    was_oom_killed,
)

MAX_CODE_BYTES = 64 * 1024
MAX_STDOUT_BYTES = 16 * 1024
MAX_STDERR_BYTES = 8 * 1024


@dataclass(frozen=True, slots=True)
class CodeInputFile:
    """挂载到沙箱 /input 只读目录的文件。"""

    filename: str
    content: bytes


@dataclass(frozen=True, slots=True)
class CodeOutputFile:
    """从沙箱 /output 目录采集到的产物文件。"""

    filename: str
    content: bytes


@dataclass(frozen=True, slots=True)
class CodeExecutionResult:
    """结构化沙箱执行返回结果，用于模型自纠错与产物暂存。"""

    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int
    output_files: list[CodeOutputFile]


class CodeSandboxBackend(Protocol):
    """通用代码执行沙箱后端契约。"""

    async def execute(
        self,
        code: str,
        *,
        input_files: Sequence[CodeInputFile],
        timeout_seconds: int,
    ) -> CodeExecutionResult: ...


def _prepare_code_workspace(
    directory: str,
    code: str,
    input_files: Sequence[CodeInputFile],
) -> tuple[str, str, str]:
    """在隔离临时目录内构造 script、input、output 子目录并写入代码与只读输入文件。"""
    root = Path(directory)
    os.chmod(root, 0o755)
    script_dir = root / "script"
    input_dir = root / "input"
    output_dir = root / "output"
    script_dir.mkdir(mode=0o755)
    input_dir.mkdir(mode=0o755)
    output_dir.mkdir(mode=0o777)
    os.chmod(output_dir, 0o777)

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


def _collect_output_files(output_dir: Path) -> list[CodeOutputFile]:
    """仅采集 /output 顶层非隐藏常规文件并强制执行数量和单文件字节上限。"""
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


class DockerCodeSandbox:
    """基于无网络只读 Docker 容器的无状态 Python 沙箱实现。"""

    def __init__(self, settings: CodeSandboxSettings | None = None) -> None:
        """固定单次代码沙箱镜像与容器资源配额。"""
        self._settings = settings if settings is not None else CodeSandboxSettings()

    async def execute(
        self,
        code: str,
        *,
        input_files: Sequence[CodeInputFile],
        timeout_seconds: int,
    ) -> CodeExecutionResult:
        """在无网络受限容器中执行 Python 代码并返回标准输出/错误及新生成文件。"""
        if not isinstance(code, str) or not code.strip():
            raise ValueError("待执行的 Python 代码不能为空")
        code_bytes = code.encode("utf-8")
        if len(code_bytes) > MAX_CODE_BYTES:
            raise ValueError("Python 代码不能超过 64 KiB")
        if timeout_seconds <= 0:
            raise ValueError("代码执行超时配置无效")

        settings = self._settings
        image = settings.image
        resource_settings = ScriptSandboxSettings(
            storage_dir=settings.storage_dir,
            dependency_storage_dir=settings.dependency_storage_dir,
        )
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
                "--user=65534:65534",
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
                await asyncio.gather(*readers, return_exceptions=True)
