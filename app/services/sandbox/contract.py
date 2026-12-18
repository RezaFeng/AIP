from collections.abc import Sequence
from dataclasses import dataclass
import hashlib
import io
import os
from pathlib import Path
import shutil
import tarfile
from typing import Protocol, runtime_checkable

from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings

MAX_CODE_BYTES = 64 * 1024
MAX_COMMAND_BYTES = 16 * 1024
MAX_STDOUT_BYTES = 4 * 1024 * 1024
MAX_STDERR_BYTES = 512 * 1024
MAX_WORKSPACE_FILES = 5000
MAX_WORKSPACE_BYTES = 1024 * 1024 * 1024
MAX_WORKSPACE_TEXT_BYTES = 2 * 1024 * 1024
MAX_WORKSPACE_IMAGE_BYTES = 5 * 1024 * 1024


def scope_workspace_subpath(scope_key: str) -> str:
    """将任意会话 scope_key 映射为稳定、安全且无碰撞的持久化工作区子目录名。"""
    return f"ws-{hashlib.sha256(scope_key.encode('utf-8')).hexdigest()[:32]}"


def remove_tree(path: Path) -> None:
    def _make_writable(func, target_path, _exc) -> None:
        parent = Path(target_path).parent
        if parent.exists():
            os.chmod(parent, 0o700)
        if Path(target_path).exists():
            os.chmod(target_path, 0o700 if Path(target_path).is_dir() else 0o600)
        func(target_path)

    shutil.rmtree(path, onexc=_make_writable)


class SandboxExecutionError(ValueError):
    def __init__(self, failure_code: RunCallFailure, message: str) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class SandboxConfigurationError(ValueError):
    pass


class SandboxCommandTimeoutError(TimeoutError):
    """沙箱命令超时异常，携带已流式捕获的部分标准输出与错误输出。"""

    def __init__(self, message: str = "沙箱命令执行超时", *, stdout: str = "", stderr: str = "") -> None:
        super().__init__(message)
        self.stdout = stdout
        self.stderr = stderr


def normalize_workspace_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为相对路径字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/workspace", "/workspace/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向工作区根目录")
    if strip_prefix and normalized.startswith("/workspace/"):
        normalized = normalized[len("/workspace/") :]
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
        raise ValueError("path 必须是合法的 /workspace 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError("path 不允许包含 . 或 .. 路径段")
    if any(part.startswith(".yp-") for part in parts):
        raise ValueError("path 不允许访问系统内部元数据文件")
    return "/".join(parts)


def normalize_input_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/input", "/input/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /input 根目录")
    if strip_prefix and normalized.startswith("/input/"):
        normalized = normalized[len("/input/") :]
    if not normalized or "/" in normalized or "\\" in normalized or "\x00" in normalized or normalized in {".", ".."} or normalized.startswith("."):
        raise ValueError("path 必须是合法的 /input 单级文件名")
    return normalized


def normalize_skill_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/skills", "/skills/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /skills 根目录")
    if strip_prefix and normalized.startswith("/skills/"):
        normalized = normalized[len("/skills/") :]
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
        raise ValueError("path 必须是合法的 /skills 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("path 不允许包含 .、.. 或隐藏路径段")
    return "/".join(parts)


@dataclass(frozen=True, slots=True)
class SandboxFileEntry:
    path: str
    byte_size: int
    mtime_ns: int = 0


@dataclass(frozen=True, slots=True)
class SandboxExecResult:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int


def validate_sandbox_relpath(relative_path: str) -> str:
    return normalize_workspace_relpath(relative_path, allow_root=False, strip_prefix=False)


def validate_input_filename(raw_name: str) -> str:
    return normalize_input_relpath(raw_name, allow_root=False, strip_prefix=False)


def validate_skill_relpath(relative_path: str) -> str:
    return normalize_skill_relpath(relative_path, allow_root=False, strip_prefix=False)


def truncate_text(raw: str, max_bytes: int) -> tuple[str, bool]:
    encoded = raw.encode("utf-8", errors="replace")
    if len(encoded) <= max_bytes:
        return raw, False
    return encoded[:max_bytes].decode("utf-8", errors="replace"), True


def build_safe_tar_gz(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    total = 0
    count = 0
    with tarfile.open(fileobj=buf, mode="w:gz") as archive:
        for rel_path, content in sorted(files.items()):
            clean = validate_sandbox_relpath(rel_path)
            count += 1
            total += len(content)
            if count > MAX_WORKSPACE_FILES or total > MAX_WORKSPACE_BYTES:
                raise ValueError("工作区快照超过文件数量或容量上限")
            info = tarfile.TarInfo(name=clean)
            info.size = len(content)
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(content))
    return buf.getvalue()


def extract_safe_tar_gz(archive_bytes: bytes) -> dict[str, bytes]:
    extracted: dict[str, bytes] = {}
    if not archive_bytes:
        return extracted
    total = 0
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        for member in archive.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or member.issym() or member.islnk():
                raise ValueError(f"快照包含不允许的条目类型：{member.name}")
            raw_name = member.name
            while raw_name.startswith("./"):
                raw_name = raw_name[2:]
            if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
                raise ValueError(f"快照路径非法：{member.name}")
            clean = validate_sandbox_relpath(raw_name)
            if member.size < 0 or member.size > MAX_WORKSPACE_BYTES:
                raise ValueError(f"快照文件体积非法：{clean}")
            stream = archive.extractfile(member)
            if stream is None:
                continue
            data = stream.read(MAX_WORKSPACE_BYTES - total + 1)
            total += len(data)
            if len(extracted) + 1 > MAX_WORKSPACE_FILES or total > MAX_WORKSPACE_BYTES:
                raise ValueError("工作区快照超过安全恢复容量上限")
            extracted[clean] = data
    return extracted


@runtime_checkable
class SandboxInstance(Protocol):
    sandbox_id: str

    async def exec_python(self, code: str, *, timeout_seconds: int) -> SandboxExecResult: ...

    async def exec_bash(
        self,
        command: str,
        *,
        cwd: str = "/workspace",
        timeout_seconds: int,
        env: dict[str, str] | None = None,
    ) -> SandboxExecResult: ...

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int: ...

    async def read_file(self, rel_path: str) -> bytes: ...

    async def delete_file(self, rel_path: str) -> None: ...

    async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False) -> int: ...

    async def list_files(self) -> list[SandboxFileEntry]: ...

    async def write_input_file(self, filename: str, data: bytes) -> int: ...

    async def read_input_file(self, filename: str) -> bytes: ...

    async def delete_input_file(self, filename: str) -> None: ...

    async def list_input_files(self) -> list[SandboxFileEntry]: ...

    async def write_skill_file(self, rel_path: str, data: bytes) -> int: ...

    async def read_skill_file(self, rel_path: str) -> bytes: ...

    async def delete_skill_file(self, rel_path: str) -> None: ...

    async def list_skill_files(self) -> list[SandboxFileEntry]: ...

    async def export_workspace_tar(self) -> bytes: ...

    async def import_workspace_tar(self, archive: bytes) -> None: ...

    async def renew(self, ttl_seconds: int) -> None: ...

    async def destroy(self) -> None: ...


@dataclass(frozen=True, slots=True)
class SandboxSkillMount:
    """只读 Skill CAS 目录挂载描述符（用于 OpenSandbox 原生 Volume / Bwrap --ro-bind 零拷贝挂载）。"""

    name: str
    content_hash: str
    host_dir: Path
    volume_sub_path: str


@dataclass(frozen=True, slots=True)
class SandboxResourceSpec:
    """离散沙箱资源规格（standard 走预热池，heavy 按需创建）。"""

    profile: str
    cpus: float
    memory_mib: int


def resolve_sandbox_resource_spec(
    settings: CodeSandboxSettings,
    *,
    input_bytes: int = 0,
) -> SandboxResourceSpec:
    """按 /input 体量选择标准/高配沙箱资源规格。"""
    use_heavy = settings.heavy_input_threshold_bytes > 0 and input_bytes >= settings.heavy_input_threshold_bytes
    if use_heavy:
        return SandboxResourceSpec(
            profile="heavy",
            cpus=max(float(settings.cpus), float(settings.heavy_cpus)),
            memory_mib=max(int(settings.memory_mib), int(settings.heavy_memory_mib)),
        )
    return SandboxResourceSpec(
        profile="standard",
        cpus=float(settings.cpus),
        memory_mib=int(settings.memory_mib),
    )


@runtime_checkable
class SandboxBackend(Protocol):
    backend_name: str
    supports_background_commands: bool

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts: Sequence[SandboxSkillMount] = (),
        resource_spec: SandboxResourceSpec | None = None,
        lease_id: int | None = None,
        workspace_readonly: bool = False,
        workspace_source_scope_key: str | None = None,
    ) -> SandboxInstance: ...

    async def connect_session_sandbox(self, sandbox_id: str) -> SandboxInstance | None: ...

    async def aclose(self) -> None: ...
