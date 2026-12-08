import io
import posixpath
import tarfile
from dataclasses import dataclass
from typing import Protocol, runtime_checkable


MAX_CODE_BYTES = 64 * 1024
MAX_COMMAND_BYTES = 16 * 1024
MAX_STDOUT_BYTES = 16 * 1024
MAX_STDERR_BYTES = 8 * 1024
MAX_WORKSPACE_FILES = 128
MAX_WORKSPACE_BYTES = 100 * 1024 * 1024
MAX_WORKSPACE_TEXT_BYTES = 2 * 1024 * 1024
MAX_OUTPUT_FILE_BYTES = 10 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class SandboxOutputFile:
    filename: str
    content: bytes


@dataclass(frozen=True, slots=True)
class SandboxFileEntry:
    path: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class SandboxExecResult:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int
    output_files: list[SandboxOutputFile]


def validate_sandbox_relpath(relative_path: str, *, allow_inputs: bool = False) -> str:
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
    if parts[0] == "inputs" and not allow_inputs:
        raise ValueError("inputs/ 为只读输入挂载目录，请写入其他工作区子路径")
    return "/".join(parts)


def validate_output_filename(raw_name: str) -> str:
    if not isinstance(raw_name, str):
        raise ValueError("输出文件名必须为字符串")
    cleaned = raw_name.strip()
    if not cleaned or "/" in cleaned or "\\" in cleaned or "\x00" in cleaned:
        raise ValueError("输出文件名不能包含路径分隔符或非法字符")
    if cleaned in {".", ".."} or cleaned.startswith("."):
        raise ValueError("输出文件名不合法")
    return cleaned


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
            clean = validate_sandbox_relpath(rel_path, allow_inputs=False)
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
            clean = validate_sandbox_relpath(posixpath.normpath(clean_name), allow_inputs=False)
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
    context_id: str | None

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

    async def read_output_file(self, filename: str) -> bytes: ...

    async def list_files(self, *, include_inputs: bool = True) -> list[SandboxFileEntry]: ...

    async def export_workspace_tar(self) -> bytes: ...

    async def import_workspace_tar(self, archive: bytes) -> None: ...

    async def renew(self, ttl_seconds: int) -> None: ...

    async def destroy(self) -> None: ...


@runtime_checkable
class SandboxProvider(Protocol):
    provider_name: str

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> SandboxInstance: ...

    async def connect_session_sandbox(self, sandbox_id: str, *, context_id: str | None) -> SandboxInstance | None: ...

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
    ) -> tuple[int, bytes, bytes]: ...

    async def aclose(self) -> None: ...
