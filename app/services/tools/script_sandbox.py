# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 14:52:58
# @Author  : yangyuexiong
# @File    : script_sandbox.py

"""通过 Docker 运行仅接收 JSON 输入的用户脚本。"""

import asyncio
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from uuid import uuid4

from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ScriptLanguage
from app.core.settings import ScriptSandboxSettings, resolve_sandbox_root
from app.services.tools.resources import (
    SandboxConfigurationError,
    SandboxExecutionError,
    async_managed_workspace,
    invalidate_verified_image,
    read_bounded_output,
    remove_container,
    resource_labels,
    was_oom_killed,
)
from app.services.tools.sandbox_provider import SandboxProvider


@dataclass(frozen=True)
class ScriptEnvironment:
    """指定已校验的固定镜像和只读依赖目录。"""

    image: str
    site: Path | None = None


class ScriptInputRejected(ValueError):
    """脚本以空标准输出、单行短提示及退出码 1 主动拒绝本次输入。"""


def _safe_package_entry(path: str | None) -> str:
    """校验并返回无隐藏项与路径穿越的纯 POSIX 相对路径。"""
    value = (path or "").strip()
    parts = value.split("/")
    if (
        not value
        or len(value) > 255
        or PurePosixPath(value).as_posix() != value
        or "\\" in value
        or any(not part or part.startswith(".") or ":" in part or len(part) > 128 for part in parts)
        or value.startswith("/")
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
    return value


def _prepare_script_workspace(
    directory: str,
    language: str,
    source: str,
    package_files: dict[str, bytes] | None,
    entrypoint: str | None,
    *,
    max_package_files: int = 128,
    max_package_bytes: int = 10 * 1024 * 1024,
) -> tuple[str, str]:
    """在工作线程中准备脚本工作区文件与挂载参数。"""
    filename = "main.py" if language == ScriptLanguage.PYTHON else "main.sh"
    if package_files is not None:
        filename = _safe_package_entry(entrypoint)
        if not filename.startswith("scripts/") or package_files.get(filename) != source.encode("utf-8"):
            raise ValueError("包内脚本入口与固定版本不一致")
        if len(package_files) > max_package_files or sum(map(len, package_files.values())) > max_package_bytes:
            raise ValueError("脚本资源包超过限制")
        os.chmod(directory, 0o755)
        for path, raw in package_files.items():
            target = Path(directory) / _safe_package_entry(path)
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
            target.write_bytes(raw)
            os.chmod(target, 0o644)
        return filename, f"type=bind,src={directory},dst=/app,readonly"
    script = Path(directory) / filename
    script.write_text(source, encoding="utf-8")
    os.chmod(script, 0o644)
    return filename, f"type=bind,src={Path(directory) / filename},dst=/app/{filename},readonly"


def _verify_package_dir_entrypoint(package_dir: Path, entrypoint: str | None, source: str) -> str:
    """在工作线程中核对只读包缓存目录及脚本入口一致。"""
    filename = _safe_package_entry(entrypoint)
    if not filename.startswith("scripts/") or package_dir.is_symlink() or not package_dir.is_dir():
        raise ValueError("包内脚本入口与固定版本不一致")
    target = package_dir / filename
    if target.is_symlink() or not target.is_file() or target.read_bytes() != source.encode("utf-8"):
        raise ValueError("包内脚本入口与固定版本不一致")
    return filename


async def _execute_container_script(
    language: str,
    filename: str,
    mount: str,
    input_bytes: bytes,
    timeout_seconds: int,
    environment: ScriptEnvironment | None,
    *,
    args: list[str] | None = None,
    allow_plain_output: bool = False,
    settings: ScriptSandboxSettings | None = None,
) -> str:
    """拉起无网络、只读、非特权容器执行脚本并解析有界 JSON 结果。"""
    active = settings if settings is not None else ScriptSandboxSettings()
    container_name = f"yp-tool-{uuid4().hex}"
    image = environment.image if environment is not None else active.image
    cli_args = list(args or ())
    interpreter = (
        [ScriptLanguage.PYTHON, "-B", f"/app/{filename}", *cli_args]
        if language == ScriptLanguage.PYTHON
        else [ScriptLanguage.BASH, f"/app/{filename}", *cli_args]
    )
    dependency_mounts = []
    if environment is not None and environment.site is not None:
        if language != ScriptLanguage.PYTHON:
            raise ValueError("依赖环境仅支持 Python 脚本")
        dependency_mounts = [
            "--mount",
            f"type=bind,src={environment.site},dst=/opt/tool-deps,readonly",
            "--env",
            "PYTHONPATH=/opt/tool-deps",
        ]
        interpreter = [
            "python",
            "-B",
            "-c",
            "import site, runpy, sys; site.addsitedir('/opt/tool-deps'); "
            f"sys.path.insert(0, {str(Path('/app') / filename).rsplit('/', 1)[0]!r}); "
            "sys.argv = [sys.argv[0], *sys.argv[1:]]; "
            f"runpy.run_path({str(Path('/app') / filename)!r}, run_name='__main__')",
            *cli_args,
        ]
    command = ["timeout", "-s", "KILL", str(timeout_seconds + 2), *interpreter]
    process = await asyncio.create_subprocess_exec(
        "docker",
        "run",
        "--pull=never",
        "--log-driver=none",
        "--name",
        container_name,
        *resource_labels(timeout_seconds, settings=active),
        "--label",
        "y-point.operation=script",
        "--interactive",
        "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        f"--pids-limit={active.pids_limit}",
        f"--memory={active.memory_mib}m",
        f"--memory-swap={active.memory_mib}m",
        f"--cpus={active.cpus}",
        "--user=65534:65534",
        f"--tmpfs=/tmp:rw,nosuid,nodev,size={active.tmpfs_mib}m",
        "--ulimit",
        f"nofile={active.nofile_limit}:{active.nofile_limit}",
        "--mount",
        mount,
        "--workdir=/app",
        *dependency_mounts,
        image,
        *command,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    readers = []
    try:
        assert process.stdin is not None and process.stdout is not None and process.stderr is not None
        process.stdin.write(input_bytes)
        await asyncio.wait_for(process.stdin.drain(), timeout=timeout_seconds)
        process.stdin.close()
        readers = [
            asyncio.create_task(read_bounded_output(process.stdout)),
            asyncio.create_task(read_bounded_output(process.stderr)),
            asyncio.create_task(process.wait()),
        ]
        output, errors, _ = await asyncio.wait_for(asyncio.gather(*readers), timeout=timeout_seconds)
        if process.returncode != 0:
            if process.returncode == 137 and await was_oom_killed(container_name):
                raise SandboxExecutionError(RunCallFailure.MEMORY_LIMIT, "脚本执行失败：超过沙箱内存上限，请减少数据量或联系管理员调整额度")
            missing = re.search(rb"ModuleNotFoundError: No module named '([a-zA-Z0-9_.]+)'", errors)
            if missing:
                module = missing.group(1).decode("ascii")
                raise SandboxConfigurationError(f"沙箱镜像缺少依赖 {module}，请在 Tool 中声明对应安装包并保存、准备环境后重新试运行")
            if b"No such image" in errors or b"pull access denied" in errors:
                invalidate_verified_image(image)
                raise SandboxConfigurationError("沙箱镜像不可用，请先构建镜像或在离线环境导入镜像")
            if process.returncode in (125, 126, 127):
                raise SandboxConfigurationError("沙箱启动失败，请联系管理员检查 Docker、镜像及挂载配置")
            if process.returncode == 1 and not output:
                try:
                    feedback = errors.decode("utf-8").removesuffix("\n")
                except UnicodeDecodeError:
                    feedback = ""
                if feedback and len(feedback) <= 512 and feedback.isprintable():
                    raise ScriptInputRejected(feedback)
            raise SandboxExecutionError(RunCallFailure.SCRIPT_FAILED, "脚本执行失败")
        try:
            result = json.loads(output)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            if allow_plain_output:
                return json.dumps({"stdout": output.decode("utf-8", errors="replace")}, ensure_ascii=False)
            raise SandboxExecutionError(RunCallFailure.INVALID_OUTPUT, "脚本必须输出一个 JSON 值") from exc
        return json.dumps(result, ensure_ascii=False)
    finally:
        await remove_container(container_name)
        if process.returncode is None:
            process.kill()
            await process.wait()
        for reader in readers:
            if not reader.done():
                reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)


def _collect_package_dir_files(package_dir: Path, max_files: int, max_bytes: int) -> dict[str, bytes]:
    collected: dict[str, bytes] = {}
    total = 0
    for dirpath, _dirnames, filenames in os.walk(package_dir, followlinks=False):
        for fname in sorted(filenames):
            full = Path(dirpath) / fname
            if full.is_symlink() or not full.is_file():
                continue
            rel = full.relative_to(package_dir).as_posix()
            safe_rel = _safe_package_entry(rel)
            raw = full.read_bytes()
            total += len(raw)
            if len(collected) + 1 > max_files or total > max_bytes:
                raise ValueError("脚本资源包超过限制")
            collected[safe_rel] = raw
    return collected


async def _execute_provider_script(
    provider: SandboxProvider,
    language: str,
    filename: str,
    files: dict[str, bytes],
    input_bytes: bytes,
    timeout_seconds: int,
    environment: ScriptEnvironment | None,
    *,
    args: list[str] | None = None,
    allow_plain_output: bool = False,
    settings: ScriptSandboxSettings,
) -> str:
    image = environment.image if environment is not None else settings.image
    cli_args = list(args or ())
    interpreter = (
        [ScriptLanguage.PYTHON, "-B", f"/app/{filename}", *cli_args]
        if language == ScriptLanguage.PYTHON
        else [ScriptLanguage.BASH, f"/app/{filename}", *cli_args]
    )
    returncode, output, errors = await provider.run_ephemeral_command(
        image=image,
        command=interpreter,
        files=files,
        stdin_bytes=input_bytes,
        timeout_seconds=timeout_seconds,
    )
    if returncode != 0:
        missing = re.search(rb"ModuleNotFoundError: No module named '([a-zA-Z0-9_.]+)'", errors)
        if missing:
            module = missing.group(1).decode("ascii")
            raise SandboxConfigurationError(f"沙箱镜像缺少依赖 {module}，请在 Tool 中声明对应安装包并保存、准备环境后重新试运行")
        if returncode == 1 and not output:
            try:
                feedback = errors.decode("utf-8").removesuffix("\n")
            except UnicodeDecodeError:
                feedback = ""
            if feedback and len(feedback) <= 512 and feedback.isprintable():
                raise ScriptInputRejected(feedback)
        raise SandboxExecutionError(RunCallFailure.SCRIPT_FAILED, "脚本执行失败")
    try:
        result = json.loads(output)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        if allow_plain_output:
            return json.dumps({"stdout": output.decode("utf-8", errors="replace")}, ensure_ascii=False)
        raise SandboxExecutionError(RunCallFailure.INVALID_OUTPUT, "脚本必须输出一个 JSON 值") from exc
    return json.dumps(result, ensure_ascii=False)


async def run_script(
    language: str,
    source: str,
    arguments: dict,
    timeout_seconds: int,
    *,
    environment: ScriptEnvironment | None = None,
    package_files: dict[str, bytes] | None = None,
    package_dir: Path | None = None,
    entrypoint: str | None = None,
    args: list[str] | None = None,
    allow_plain_output: bool = False,
    max_package_files: int = 128,
    max_package_bytes: int = 10 * 1024 * 1024,
    settings: ScriptSandboxSettings | None = None,
    sandbox_provider: SandboxProvider | None = None,
) -> str:
    active = settings if settings is not None else ScriptSandboxSettings()
    if language not in ScriptLanguage or timeout_seconds <= 0:
        raise ValueError("脚本运行配置无效")
    if args is not None:
        if (
            not isinstance(args, list)
            or len(args) > 32
            or any(not isinstance(item, str) or "\x00" in item or len(item.encode("utf-8")) > 4096 for item in args)
        ):
            raise ValueError("脚本命令行参数无效")
    input_bytes = json.dumps(arguments, ensure_ascii=False).encode()
    if len(input_bytes) > 64 * 1024:
        raise ValueError("脚本输入超过 64 KiB")
    if sandbox_provider is not None and (environment is None or environment.site is None):
        if package_dir is not None:
            filename = await asyncio.to_thread(_verify_package_dir_entrypoint, package_dir, entrypoint, source)
            files = await asyncio.to_thread(_collect_package_dir_files, package_dir, max_package_files, max_package_bytes)
        elif package_files is not None:
            filename = _safe_package_entry(entrypoint)
            if not filename.startswith("scripts/") or package_files.get(filename) != source.encode("utf-8"):
                raise ValueError("包内脚本入口与固定版本不一致")
            if len(package_files) > max_package_files or sum(map(len, package_files.values())) > max_package_bytes:
                raise ValueError("脚本资源包超过限制")
            files = {_safe_package_entry(k): v for k, v in package_files.items()}
        else:
            filename = "main.py" if language == ScriptLanguage.PYTHON else "main.sh"
            files = {filename: source.encode("utf-8")}
        return await _execute_provider_script(
            sandbox_provider,
            language,
            filename,
            files,
            input_bytes,
            timeout_seconds,
            environment,
            args=args,
            allow_plain_output=allow_plain_output,
            settings=active,
        )
    if package_dir is not None:
        filename = await asyncio.to_thread(_verify_package_dir_entrypoint, package_dir, entrypoint, source)
        mount = f"type=bind,src={package_dir},dst=/app,readonly"
        return await _execute_container_script(
            language,
            filename,
            mount,
            input_bytes,
            timeout_seconds,
            environment,
            args=args,
            allow_plain_output=allow_plain_output,
            settings=active,
        )
    sandbox_root = resolve_sandbox_root(active.storage_dir)
    async with async_managed_workspace(sandbox_root, "run-", timeout_seconds, settings=active) as directory:
        filename, mount = await asyncio.to_thread(
            _prepare_script_workspace,
            directory,
            language,
            source,
            package_files,
            entrypoint,
            max_package_files=max_package_files,
            max_package_bytes=max_package_bytes,
        )
        return await _execute_container_script(
            language,
            filename,
            mount,
            input_bytes,
            timeout_seconds,
            environment,
            args=args,
            allow_plain_output=allow_plain_output,
            settings=active,
        )
