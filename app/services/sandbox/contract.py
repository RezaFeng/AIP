import io
import posixpath
import tarfile
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from app.services.sandbox.grep_kernel import WorkspaceGrepQuery


MAX_CODE_BYTES = 64 * 1024
MAX_COMMAND_BYTES = 16 * 1024
MAX_STDOUT_BYTES = 16 * 1024
MAX_STDERR_BYTES = 8 * 1024
MAX_WORKSPACE_FILES = 128
MAX_WORKSPACE_BYTES = 100 * 1024 * 1024
MAX_WORKSPACE_TEXT_BYTES = 2 * 1024 * 1024
MAX_WORKSPACE_IMAGE_BYTES = 5 * 1024 * 1024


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
    if not isinstance(relative_path, str):
        raise ValueError("path 必须为相对路径字符串")
    normalized = relative_path.strip()
    if (
        not normalized
        or normalized.startswith("/")
        or normalized.startswith("\\")
        or "\\" in normalized
        or "\x00" in normalized
    ):
        raise ValueError("path 必须是合法的 /workspace 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError("path 不允许包含 . 或 .. 路径段")
    if parts[0].startswith(".yp-"):
        raise ValueError("path 不允许访问系统内部元数据文件")
    return "/".join(parts)


def validate_input_filename(raw_name: str) -> str:
    if not isinstance(raw_name, str):
        raise ValueError("输入文件名必须为字符串")
    cleaned = raw_name.strip()
    if not cleaned or "/" in cleaned or "\\" in cleaned or "\x00" in cleaned:
        raise ValueError("输入文件名不能包含路径分隔符或非法字符")
    if cleaned in {".", ".."} or cleaned.startswith("."):
        raise ValueError("输入文件名不合法")
    return cleaned


def validate_skill_relpath(relative_path: str) -> str:
    if not isinstance(relative_path, str):
        raise ValueError("技能文件路径必须为相对路径字符串")
    normalized = relative_path.strip()
    if (
        not normalized
        or normalized.startswith("/")
        or normalized.startswith("\\")
        or "\\" in normalized
        or "\x00" in normalized
    ):
        raise ValueError("path 必须是合法的 /skills 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("path 不允许包含 .、.. 或隐藏路径段")
    return "/".join(parts)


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
            clean_name = member.name.lstrip("./")
            clean = validate_sandbox_relpath(posixpath.normpath(clean_name))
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

    async def grep_files(self, query: WorkspaceGrepQuery) -> dict[str, Any]: ...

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


@runtime_checkable
class SandboxBackend(Protocol):
    backend_name: str

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> SandboxInstance: ...

    async def connect_session_sandbox(self, sandbox_id: str) -> SandboxInstance | None: ...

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
        memory_mib: int | None = None,
        cpus: float | None = None,
    ) -> tuple[int, bytes, bytes]: ...

    async def aclose(self) -> None: ...
