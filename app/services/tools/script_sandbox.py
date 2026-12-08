import asyncio
import json
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ScriptLanguage
from app.core.settings import CodeSandboxSettings, ScriptSandboxSettings
from app.services.tools.bwrap_driver import LocalBwrapProvider
from app.services.tools.resources import MAX_OUTPUT_BYTES, SandboxConfigurationError, SandboxExecutionError
from app.services.tools.sandbox_provider import SandboxProvider


@dataclass(frozen=True)
class ScriptEnvironment:
    image: str
    site: Path | None = None


class ScriptInputRejected(ValueError):
    pass


def _safe_package_entry(path: str | None) -> str:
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


def _verify_package_dir_entrypoint(package_dir: Path, entrypoint: str | None, source: str) -> str:
    filename = _safe_package_entry(entrypoint)
    if not filename.startswith("scripts/") or package_dir.is_symlink() or not package_dir.is_dir():
        raise ValueError("包内脚本入口与固定版本不一致")
    target = package_dir / filename
    if target.is_symlink() or not target.is_file() or target.read_bytes() != source.encode("utf-8"):
        raise ValueError("包内脚本入口与固定版本不一致")
    return filename


def _collect_package_dir_files(package_dir: Path, max_package_files: int, max_package_bytes: int) -> dict[str, bytes]:
    collected: dict[str, bytes] = {}
    total = 0
    for item in sorted(package_dir.rglob("*")):
        if item.is_symlink() or not item.is_file():
            continue
        rel = _safe_package_entry(item.relative_to(package_dir).as_posix())
        raw = item.read_bytes()
        total += len(raw)
        if len(collected) + 1 > max_package_files or total > max_package_bytes:
            raise ValueError("脚本资源包超过限制")
        collected[rel] = raw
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
    if len(output) > MAX_OUTPUT_BYTES:
        raise SandboxExecutionError(RunCallFailure.RESPONSE_LIMIT, "脚本输出超过 64 KiB")
    if returncode != 0:
        missing = re.search(rb"ModuleNotFoundError: No module named '([a-zA-Z0-9_.]+)'", errors)
        if missing:
            module = missing.group(1).decode("ascii")
            raise SandboxConfigurationError(f"沙箱镜像缺少依赖 {module}，请联系维护者将其预装至沙箱镜像后重试")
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
    owns_provider = sandbox_provider is None
    provider = sandbox_provider if sandbox_provider is not None else LocalBwrapProvider(CodeSandboxSettings(backend="bwrap", storage_dir=active.storage_dir))
    try:
        return await _execute_provider_script(
            provider,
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
    finally:
        if owns_provider:
            await provider.aclose()
