# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 22:33:20
# @Author  : yangyuexiong
# @File    : tool_environments.py

"""为用户声明的 Python 依赖准备可复用、只读且固定版本的运行环境。"""

import asyncio
from collections import OrderedDict
import hashlib
import json
import os
import re
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from uuid import uuid4
from urllib.parse import urlsplit

from loguru import logger
from packaging.utils import parse_wheel_filename
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.tool import ToolEnvironmentFailure, ToolEnvironmentState, ToolLeaseKind
from app.core.settings import BASE_DIR, RunRuntimeSettings, ScriptSandboxSettings
from app.models.base import shanghai_now
from app.models.tool import UserTool, UserToolVersion
from app.models.tool_execution import ToolExecutionLease
from app.services.script_sandbox import ScriptEnvironment
from app.services.tool_definitions import normalize_requirements
from app.services.tool_resources import (
    BUILD_RESERVATION_BYTES,
    SandboxConfigurationError,
    ToolStorageCapacityError,
    async_managed_workspace,
    cache_verified_image,
    clear_verified_image_cache,
    invalidate_verified_image,
    is_verified_image_cached,
    mark_resource_directory,
    read_bounded_output,
    remove_container,
    resource_labels,
)
from app.services.tool_execution import ToolCapacityError, acquire_tool_slot, preparation_owner_has_capacity, release_tool_slot

MAX_ENVIRONMENT_BYTES = 512 * 1024 * 1024
MAX_ENVIRONMENT_FILES = 20000
_MAX_ENV_CACHE_ENTRIES = 256
_VERIFIED_ENV_CACHE: OrderedDict[str, tuple[tuple[int, int, int], str]] = OrderedDict()
ENVIRONMENT_FIELDS = (
    "environment_state",
    "environment_spec_hash",
    "environment_key",
    "environment_image",
    "environment_lock",
    "environment_manifest",
    "environment_error_code",
    "environment_error_detail",
)
FAILURE_MESSAGES = {
    ToolEnvironmentFailure.IMAGE_UNAVAILABLE: "基础镜像不可用，请联系维护者准备沙箱镜像后重试",
    ToolEnvironmentFailure.DEPENDENCIES_UNAVAILABLE: "依赖获取失败：请检查包名、版本约束、包源及兼容 wheel；离线部署请补充安装包后重试",
    ToolEnvironmentFailure.DEPENDENCY_NETWORK_ERROR: "依赖下载网络连接失败：请稍后重试；持续失败时请联系维护者检查包源、下载代理、DNS 和 TLS 证书配置",
    ToolEnvironmentFailure.INSTALL_FAILED: "依赖安装失败，请检查依赖版本兼容性及镜像中的系统库",
    ToolEnvironmentFailure.BUILD_TIMEOUT: "依赖环境准备超时，可稍后重试或缩小依赖范围",
    ToolEnvironmentFailure.SIZE_LIMIT: "依赖环境超过文件数量或容量限制",
    ToolEnvironmentFailure.INVALID_ARTIFACT: "依赖环境文件缺失或校验失败，请重新准备环境",
    ToolEnvironmentFailure.WORKER_INTERRUPTED: "环境准备任务被中断，请重试",
    ToolEnvironmentFailure.CONFIGURATION_ERROR: "依赖包源或离线安装目录配置不可用，请联系维护者",
}


class EnvironmentBuildError(ValueError):
    """携带可持久化的脱敏失败类别，不公开 pip 输出和仓库凭据。"""

    def __init__(self, code: ToolEnvironmentFailure, detail: str | None = None) -> None:
        """保存受控错误类别及经过校验的依赖名称。"""
        super().__init__(FAILURE_MESSAGES[code])
        self.code = code
        self.detail = detail


def initial_environment_fields(requirements: list[str], previous: UserToolVersion | None = None) -> dict:
    """依赖不变时复用已完成的环境，其余版本进入持久化准备队列。"""
    fields = {key: None for key in ENVIRONMENT_FIELDS}
    fields["environment_state"] = ToolEnvironmentState.PENDING if requirements else ToolEnvironmentState.NOT_REQUIRED
    if (
        previous is not None
        and previous.requirements == requirements
        and previous.environment_state in (ToolEnvironmentState.READY, ToolEnvironmentState.NOT_REQUIRED)
        and previous.environment_image is not None
    ):
        fields.update({key: getattr(previous, key) for key in ENVIRONMENT_FIELDS})
    return fields


def environment_output(version: UserToolVersion) -> dict:
    """只向 Tool 所有者返回准备状态、依赖锁及脱敏失败说明。"""
    message = FAILURE_MESSAGES.get(version.environment_error_code)
    if version.script_language is not None and not version.requirements and version.environment_image is None:
        message = (
            "历史版本未固定镜像，请创建并试运行新版本；不会补写旧版历史环境"
            if version.verified
            else "尚未固定运行镜像；首次显式试运行将固定当前版本的镜像，正式调用不会自动绑定"
        )
    if message and version.environment_error_detail:
        message += f"（{version.environment_error_detail}）"
    return {
        "state": version.environment_state,
        "image": version.environment_image,
        "failure_code": version.environment_error_code,
        "message": message,
        "locked_requirements": version.environment_lock or [],
    }


def environment_root(settings: ScriptSandboxSettings | None = None) -> Path:
    """解析仅由服务端配置的环境存储目录。"""
    active = settings or ScriptSandboxSettings()
    root = Path(active.dependency_storage_dir).expanduser()
    root = root if root.is_absolute() else BASE_DIR / root
    if root.is_symlink():
        raise EnvironmentBuildError(ToolEnvironmentFailure.CONFIGURATION_ERROR)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root.resolve()


def _file_manifest(root: Path) -> list[dict]:
    """计算安装文件摘要，同时拒绝软链接及超限环境。"""
    manifest = []
    total = 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
        if not path.is_file():
            continue
        size = path.stat().st_size
        total += size
        if total > MAX_ENVIRONMENT_BYTES or len(manifest) >= MAX_ENVIRONMENT_FILES:
            raise EnvironmentBuildError(ToolEnvironmentFailure.SIZE_LIMIT)
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        manifest.append(
            {
                "path": path.relative_to(root).as_posix(),
                "bytes": size,
                "sha256": digest,
            },
        )
    return manifest


def clear_environment_verify_cache() -> None:
    """清空进程内环境校验和固定镜像检查缓存。"""
    _VERIFIED_ENV_CACHE.clear()
    clear_verified_image_cache()


def _environment_signature(root: Path) -> tuple[int, int, int, int]:
    """仅统计目录树元信息，不读取文件内容以快速感知任意增删改。"""
    stat_root = root.stat()
    count = 0
    total_bytes = 0
    max_mtime_ns = stat_root.st_mtime_ns
    max_ctime_ns = stat_root.st_ctime_ns
    for current, dirs, files in os.walk(root, followlinks=False):
        current_path = Path(current)
        for name in dirs:
            entry = current_path / name
            if entry.is_symlink():
                raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
            info = entry.lstat()
            if info.st_mtime_ns > max_mtime_ns:
                max_mtime_ns = info.st_mtime_ns
            if info.st_ctime_ns > max_ctime_ns:
                max_ctime_ns = info.st_ctime_ns
        for name in files:
            entry = current_path / name
            if entry.is_symlink():
                raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
            info = entry.lstat()
            count += 1
            total_bytes += info.st_size
            if info.st_mtime_ns > max_mtime_ns:
                max_mtime_ns = info.st_mtime_ns
            if info.st_ctime_ns > max_ctime_ns:
                max_ctime_ns = info.st_ctime_ns
    return count, total_bytes, max_mtime_ns, max_ctime_ns


def _verify_environment(key: str, manifest: list[dict], *, settings: ScriptSandboxSettings | None = None) -> Path:
    """确认缓存目录完整且未被替换后返回可只读挂载的目录。"""
    if re.fullmatch(r"[a-f0-9]{64}", key or "") is None or not isinstance(manifest, list):
        raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
    path = environment_root(settings) / key
    if path.is_symlink() or not path.is_dir():
        _VERIFIED_ENV_CACHE.pop(key, None)
        raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
    signature = _environment_signature(path)
    manifest_digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    cached = _VERIFIED_ENV_CACHE.get(key)
    if cached == (signature, manifest_digest):
        _VERIFIED_ENV_CACHE.move_to_end(key)
        return path
    if _file_manifest(path) != manifest:
        _VERIFIED_ENV_CACHE.pop(key, None)
        raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
    _VERIFIED_ENV_CACHE[key] = (signature, manifest_digest)
    _VERIFIED_ENV_CACHE.move_to_end(key)
    while len(_VERIFIED_ENV_CACHE) > _MAX_ENV_CACHE_ENTRIES:
        _VERIFIED_ENV_CACHE.popitem(last=False)
    return path


async def pin_script_image(db: AsyncSession, version: UserToolVersion, *, settings: ScriptSandboxSettings | None = None) -> None:
    """在所有者显式试运行前原子固定无额外依赖版本的镜像，已有绑定永不覆盖。"""
    if version.requirements or version.environment_image is not None:
        return
    if version.verified:
        raise SandboxConfigurationError("历史已验证版本未固定镜像，请先创建新版本再试运行；Tool 可重新准备环境，Skill 请更新草稿并发布新版")
    active = settings or ScriptSandboxSettings()
    try:
        metadata = json.loads(await docker_output("image", "inspect", active.image))
        image = metadata[0]["Id"]
        if re.fullmatch(r"sha256:[a-f0-9]{64}", image) is None:
            raise ValueError("沙箱镜像 ID 无效")
        await docker_output("image", "tag", image, f"y-point-script-sandbox-pinned:{image.removeprefix('sha256:')}")
    except (EnvironmentBuildError, OSError, ValueError, KeyError, IndexError, TypeError, TimeoutError) as exc:
        raise SandboxConfigurationError("沙箱镜像不可用，请先构建或导入镜像后重新试运行") from exc
    await db.execute(
        update(UserToolVersion).where(UserToolVersion.id == version.id, UserToolVersion.environment_image.is_(None)).values(environment_image=image),
        execution_options={
            "synchronize_session": False,
        },
    )
    # 固定结果先提交；失败试运行也不能在下次调用时悄悄切换运行环境。
    await db.commit()
    await db.refresh(version)


async def require_script_environment(version: UserToolVersion, *, settings: ScriptSandboxSettings | None = None) -> ScriptEnvironment:
    """执行前验证该 Tool 版本的依赖状态、固定镜像及文件摘要。"""
    if not version.requirements:
        if re.fullmatch(r"sha256:[a-f0-9]{64}", version.environment_image or "") is None:
            raise SandboxConfigurationError("当前脚本版本尚未固定沙箱镜像，请由所有者重新试运行；历史版本请发布并绑定已验证的新版本")
        site = None
    elif version.environment_state != ToolEnvironmentState.READY:
        raise SandboxConfigurationError("依赖环境尚未准备成功，请在 Tool 页面查看进度或重试")
    try:
        if re.fullmatch(r"sha256:[a-f0-9]{64}", version.environment_image or "") is None:
            raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
        if version.requirements:
            site = await asyncio.to_thread(_verify_environment, version.environment_key, version.environment_manifest, settings=settings)
    except (EnvironmentBuildError, OSError) as exc:
        raise SandboxConfigurationError("依赖环境缺失或校验失败，请重新准备环境") from exc
    if is_verified_image_cached(version.environment_image):
        return ScriptEnvironment(version.environment_image, site)
    try:
        await docker_output("image", "inspect", version.environment_image)
    except (EnvironmentBuildError, OSError, TimeoutError) as exc:
        invalidate_verified_image(version.environment_image)
        raise SandboxConfigurationError("当前 Tool 版本固定的沙箱镜像不可用，请恢复原镜像，或重新准备环境、试运行并绑定新版本") from exc
    cache_verified_image(version.environment_image)
    return ScriptEnvironment(version.environment_image, site)


async def docker_output(*arguments: str) -> bytes:
    """读取 Docker 元数据，限制输出和执行时限。"""
    try:
        process = await asyncio.create_subprocess_exec("docker", *arguments, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    except OSError as exc:
        raise EnvironmentBuildError(ToolEnvironmentFailure.IMAGE_UNAVAILABLE) from exc
    try:
        output, _ = await asyncio.wait_for(asyncio.gather(read_bounded_output(process.stdout), process.wait()), timeout=10)
        if process.returncode:
            raise EnvironmentBuildError(ToolEnvironmentFailure.IMAGE_UNAVAILABLE)
        return output
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


def _check_build_size(root: Path) -> None:
    """准备期间限制挂载目录容量，避免下载填满宿主存储。"""
    total = 0
    count = 0
    for path in root.rglob("*"):
        if path.is_symlink():
            raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
        if path.is_file():
            count += 1
            total += path.stat().st_size
        if total > MAX_ENVIRONMENT_BYTES or count > MAX_ENVIRONMENT_FILES:
            raise EnvironmentBuildError(ToolEnvironmentFailure.SIZE_LIMIT)


def _missing_dependency(errors: bytes) -> str | None:
    """仅从 pip 输出提取标准依赖声明，避免泄漏仓库地址和凭据。"""
    match = re.search(rb"No matching distribution found for ([^\r\n]+)", errors)
    if match:
        try:
            values = normalize_requirements([match.group(1).decode("utf-8")])
            return values[0]
        except (ValueError, UnicodeDecodeError):
            pass
    return None


def _preparation_error(command: list[str], errors: bytes) -> EnvironmentBuildError:
    """优先识别下载网络错误，仅持久化固定类别及经校验的包声明。"""
    if "download" not in command:
        return EnvironmentBuildError(ToolEnvironmentFailure.INSTALL_FAILED)
    network_markers = (
        b"ProxyError",
        b"SSLError",
        b"NewConnectionError",
        b"ReadTimeoutError",
        b"ConnectTimeoutError",
        b"ConnectionError",
        b"RemoteDisconnected",
        b"ConnectionResetError",
        b"Failed to establish a new connection",
        b"Temporary failure in name resolution",
        b"Name or service not known",
        b"Network is unreachable",
        b"Read timed out",
        b"Connection broken:",
        b"too many 502 error responses",
        b"too many 503 error responses",
        b"too many 504 error responses",
    )
    if any(marker in errors for marker in network_markers):
        return EnvironmentBuildError(ToolEnvironmentFailure.DEPENDENCY_NETWORK_ERROR)
    return EnvironmentBuildError(ToolEnvironmentFailure.DEPENDENCIES_UNAVAILABLE, _missing_dependency(errors))


@asynccontextmanager
async def _package_network(image: str, *, settings: ScriptSandboxSettings | None = None):
    """通过隔离网络和域名白名单代理获取 wheel，退出时回收临时网络。"""
    active = settings or ScriptSandboxSettings()
    host = urlsplit(active.dependency_index_url).hostname
    allowed = sorted({item.lower().rstrip(".") for item in [*active.dependency_allowed_hosts, host]})
    if any(not isinstance(item, str) or re.fullmatch(r"[A-Za-z0-9.-]+", item) is None for item in allowed):
        raise EnvironmentBuildError(ToolEnvironmentFailure.CONFIGURATION_ERROR)
    network = f"yp-deps-net-{uuid4().hex}"
    proxy = f"yp-deps-proxy-{uuid4().hex}"
    script = Path(active.package_proxy_file).expanduser()
    if not script.is_absolute():
        script = BASE_DIR / script
    try:
        await docker_output(
            "network",
            "create",
            *resource_labels(active.dependency_build_timeout_seconds, settings=active),
            "--internal",
            network,
        )
        await docker_output(
            "run",
            "--detach",
            "--pull=never",
            "--rm",
            "--log-driver=none",
            "--name",
            proxy,
            *resource_labels(active.dependency_build_timeout_seconds, settings=active),
            "--network=bridge",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user=65534:65534",
            "--memory=128m",
            "--cpus=0.5",
            "--pids-limit=64",
            "--env",
            f"PACKAGE_ALLOWED_HOSTS={json.dumps(allowed)}",
            "--mount",
            f"type=bind,src={script},dst=/proxy.py,readonly",
            image,
            "timeout",
            "-s",
            "KILL",
            str(max(10, min(active.dependency_build_timeout_seconds, 1800)) + 15),
            "python",
            "-B",
            "/proxy.py",
        )
        await docker_output("network", "connect", "--alias", "package-proxy", network, proxy)
        # 有界重试等待代理监听，避免慢速宿主机上准备容器首次连接发生竞争。
        await docker_output(
            "exec",
            proxy,
            "python",
            "-c",
            "import socket,time\n"
            "for attempt in range(30):\n"
            " try:\n"
            "  socket.create_connection(('127.0.0.1',8765),timeout=0.1).close(); break\n"
            " except OSError:\n"
            "  if attempt == 29: raise\n"
            "  time.sleep(0.1)\n",
        )
        yield network
    finally:
        await remove_container(proxy)
        try:
            await docker_output("network", "rm", network)
        except (EnvironmentBuildError, OSError, TimeoutError):
            pass


async def _run_preparer(
    image: str,
    stage: Path,
    mounts: list[str],
    command: list[str],
    network: str | None,
    name: str,
    *,
    settings: ScriptSandboxSettings | None = None,
) -> None:
    """在有界容器内下载或离线安装 wheel，退出与取消时清理容器。"""
    active = settings or ScriptSandboxSettings()
    process = await asyncio.create_subprocess_exec(
        "docker",
        "run",
        "--pull=never",
        "--rm",
        "--log-driver=none",
        "--name",
        name,
        *resource_labels(active.dependency_build_timeout_seconds, settings=active),
        f"--network={network}" if network else "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user=65534:65534",
        "--memory=512m",
        "--cpus=1",
        "--pids-limit=64",
        "--tmpfs=/tmp:rw,nosuid,nodev,size=64m",
        "--ulimit",
        f"fsize={MAX_ENVIRONMENT_BYTES}:{MAX_ENVIRONMENT_BYTES}",
        *mounts,
        image,
        "timeout",
        "-s",
        "KILL",
        str(max(10, min(active.dependency_build_timeout_seconds, 1800)) + 5),
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    readers = asyncio.gather(read_bounded_output(process.stdout), read_bounded_output(process.stderr), process.wait())
    try:
        while not readers.done():
            await asyncio.wait({readers}, timeout=0.5)
            await asyncio.to_thread(_check_build_size, stage)
        _, errors, _ = await readers
        if process.returncode:
            raise _preparation_error(command, errors)
    finally:
        if process.returncode is None:
            await remove_container(name)
            if process.returncode is None:
                process.kill()
            await process.wait()
        if not readers.done():
            readers.cancel()
        await asyncio.gather(readers, return_exceptions=True)


async def _build_environment(
    requirements: list[str],
    image: str,
    spec_hash: str,
    *,
    settings: ScriptSandboxSettings | None = None,
) -> tuple[str, list[dict], list[dict]]:
    """先获取 wheel，再在禁网容器中按完整哈希锁安装并保存只读缓存。"""
    active = settings or ScriptSandboxSettings()
    root = environment_root(active)
    async with async_managed_workspace(
        root,
        "build-",
        active.dependency_build_timeout_seconds,
        reserve_bytes=BUILD_RESERVATION_BYTES,
        settings=active,
    ) as directory:
        stage = Path(directory)
        wheels, site = stage / "wheels", stage / "site"
        wheels.mkdir(mode=0o777)
        site.mkdir(mode=0o777)
        os.chmod(wheels, 0o777)
        os.chmod(site, 0o777)
        request = stage / "requirements.txt"
        request.write_text("\n".join(requirements) + "\n", encoding="utf-8")
        request.chmod(0o644)
        mounts = ["--mount", f"type=bind,src={request},dst=/requirements.txt,readonly", "--mount", f"type=bind,src={wheels},dst=/wheels"]
        command = [
            "python",
            "-m",
            "pip",
            "--isolated",
            "download",
            "--quiet",
            "--disable-pip-version-check",
            "--no-cache-dir",
            "--only-binary=:all:",
            "--retries=2",
            "--timeout=15",
            "--dest=/wheels",
            "-r",
            "/requirements.txt",
        ]
        if active.dependency_allow_network:
            index = urlsplit(active.dependency_index_url)
            if index.scheme != "https" or not index.hostname or index.port not in (None, 443) or index.username or index.password or index.fragment:
                raise EnvironmentBuildError(ToolEnvironmentFailure.CONFIGURATION_ERROR)
            command.extend(["--index-url", active.dependency_index_url])
        else:
            command.append("--no-index")
        if active.dependency_wheelhouse:
            offline = Path(active.dependency_wheelhouse).expanduser()
            offline = (offline if offline.is_absolute() else BASE_DIR / offline).resolve()
            if not offline.is_dir():
                raise EnvironmentBuildError(ToolEnvironmentFailure.CONFIGURATION_ERROR)
            mounts.extend(["--mount", f"type=bind,src={offline},dst=/offline,readonly"])
            command.append("--find-links=/offline")
        if active.dependency_allow_network:
            command.extend(["--proxy", "http://package-proxy:8765"])
            async with _package_network(image, settings=active) as network:
                await _run_preparer(image, stage, mounts, command, network, f"yp-deps-{uuid4().hex}", settings=active)
        else:
            await _run_preparer(image, stage, mounts, command, None, f"yp-deps-{uuid4().hex}", settings=active)
        lock = []
        for wheel in sorted(wheels.iterdir()):
            if wheel.suffix != ".whl" or wheel.is_symlink():
                raise EnvironmentBuildError(ToolEnvironmentFailure.INVALID_ARTIFACT)
            name, version, _, _ = parse_wheel_filename(wheel.name)
            with wheel.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            lock.append(
                {
                    "name": str(name),
                    "version": str(version),
                    "sha256": digest,
                },
            )
        locked_request = stage / "locked.txt"
        locked_request.write_text("\n".join(f"{item['name']}=={item['version']} --hash=sha256:{item['sha256']}" for item in lock) + "\n", encoding="utf-8")
        locked_request.chmod(0o644)
        mounts[1] = f"type=bind,src={locked_request},dst=/requirements.txt,readonly"
        mounts.extend(["--mount", f"type=bind,src={site},dst=/site"])
        command = [
            "python",
            "-m",
            "pip",
            "--isolated",
            "install",
            "--quiet",
            "--disable-pip-version-check",
            "--no-cache-dir",
            "--no-index",
            "--find-links=/wheels",
            "--only-binary=:all:",
            "--no-deps",
            "--ignore-installed",
            "--require-hashes",
            "--no-compile",
            "--target=/site",
            "-r",
            "/requirements.txt",
        ]
        await _run_preparer(image, stage, mounts, command, None, f"yp-deps-{uuid4().hex}", settings=active)
        mark_resource_directory(site, active.dependency_build_timeout_seconds, settings=active)
        manifest = await asyncio.to_thread(_file_manifest, site)
        key = hashlib.sha256(f"{spec_hash}:{uuid4().hex}".encode()).hexdigest()
        destination = root / key
        # 各构建只发布完整独立目录，已发布版本的运行环境不会被覆盖。
        site.rename(destination)
        return key, lock, manifest


async def prepare_next_tool_environment(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: ScriptSandboxSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> bool:
    """用数据库租约领取一个当前版本任务，支持崩溃恢复、缓存复用和取消清理。"""
    active = settings or ScriptSandboxSettings()
    active_run = run_settings or RunRuntimeSettings()
    timeout = max(10, min(active.dependency_build_timeout_seconds, 1800))
    now = shanghai_now(naive=True)
    async with sessions.begin() as db:
        await db.execute(
            update(UserToolVersion)
            .where(
                UserToolVersion.environment_state == ToolEnvironmentState.BUILDING,
                UserToolVersion.environment_lease_expires_at <= now,
            )
            .values(
                environment_state=ToolEnvironmentState.FAILED,
                environment_error_code=ToolEnvironmentFailure.WORKER_INTERRUPTED,
                environment_lease_token=None,
                environment_lease_expires_at=None,
            ),
        )
        version = await db.scalar(
            select(UserToolVersion)
            .join(UserTool, UserTool.id == UserToolVersion.tool_id)
            .where(
                UserTool.is_deleted == 0,
                UserTool.current_version == UserToolVersion.version,
                UserToolVersion.environment_state == ToolEnvironmentState.PENDING,
                preparation_owner_has_capacity(UserTool.owner_id, now, settings=active_run),
            )
            .order_by(UserToolVersion.id)
            .limit(1),
        )
        if version is None:
            return False
        try:
            owner_id = await db.scalar(select(UserTool.owner_id).where(UserTool.id == version.tool_id))
            slot_token = await acquire_tool_slot(db, owner_id, None, ToolLeaseKind.PREPARATION, timeout, settings=active_run)
        except ToolCapacityError:
            return False
        token = str(uuid4())
        claimed = await db.execute(
            update(UserToolVersion)
            .where(
                UserToolVersion.id == version.id,
                UserToolVersion.environment_state == ToolEnvironmentState.PENDING,
            )
            .values(
                environment_state=ToolEnvironmentState.BUILDING,
                environment_lease_token=token,
                environment_lease_expires_at=now + timedelta(seconds=timeout + 30),
                environment_attempts=UserToolVersion.environment_attempts + 1,
            ),
        )
        if claimed.rowcount != 1:
            await db.execute(delete(ToolExecutionLease).where(ToolExecutionLease.token == slot_token))
            return False
        version_id, requirements = version.id, list(version.requirements)
    result = {}
    try:
        async with asyncio.timeout(timeout):
            metadata = json.loads(await docker_output("image", "inspect", active.image))
            image = metadata[0]["Id"]
            if re.fullmatch(r"sha256:[a-f0-9]{64}", image) is None:
                raise EnvironmentBuildError(ToolEnvironmentFailure.IMAGE_UNAVAILABLE)
            await docker_output("image", "tag", image, f"y-point-script-sandbox-pinned:{image.removeprefix('sha256:')}")
            identity = {
                "requirements": requirements,
                "image": image,
                "architecture": metadata[0]["Architecture"],
                "os": metadata[0]["Os"],
            }
            spec_hash = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
            async with sessions() as db:
                cached = await db.scalar(
                    select(UserToolVersion)
                    .where(
                        UserToolVersion.environment_state == ToolEnvironmentState.READY,
                        UserToolVersion.environment_spec_hash == spec_hash,
                    )
                    .order_by(UserToolVersion.id.desc())
                    .limit(1),
                )
            if cached is not None:
                try:
                    await asyncio.to_thread(_verify_environment, cached.environment_key, cached.environment_manifest, settings=active)
                except (OSError, EnvironmentBuildError):
                    cached = None
            if cached is not None:
                key, lock, manifest = cached.environment_key, cached.environment_lock, cached.environment_manifest
            else:
                key, lock, manifest = await _build_environment(requirements, image, spec_hash, settings=active)
            result = {
                "environment_state": ToolEnvironmentState.READY,
                "environment_image": image,
                "environment_key": key,
                "environment_spec_hash": spec_hash,
                "environment_lock": lock,
                "environment_manifest": manifest,
                "environment_error_code": None,
                "environment_error_detail": None,
            }
    except asyncio.CancelledError:
        result = {
            "environment_state": ToolEnvironmentState.FAILED,
            "environment_error_code": ToolEnvironmentFailure.WORKER_INTERRUPTED,
        }
        raise
    except Exception as exc:
        code = (
            exc.code
            if isinstance(exc, EnvironmentBuildError)
            else (
                ToolEnvironmentFailure.SIZE_LIMIT
                if isinstance(exc, ToolStorageCapacityError)
                else ToolEnvironmentFailure.BUILD_TIMEOUT
                if isinstance(exc, TimeoutError)
                else ToolEnvironmentFailure.CONFIGURATION_ERROR
            )
        )
        logger.warning("Tool 依赖环境准备失败 version_id={} failure_code={}", version_id, code)
        result = {
            "environment_state": ToolEnvironmentState.FAILED,
            "environment_error_code": code,
            "environment_error_detail": exc.detail if isinstance(exc, EnvironmentBuildError) else None,
        }
    finally:
        async with sessions.begin() as db:
            await db.execute(
                update(UserToolVersion)
                .where(
                    UserToolVersion.id == version_id,
                    UserToolVersion.environment_lease_token == token,
                    UserToolVersion.environment_state == ToolEnvironmentState.BUILDING,
                )
                .values(**result, environment_lease_token=None, environment_lease_expires_at=None),
            )
        await release_tool_slot(sessions, slot_token)
    return True
