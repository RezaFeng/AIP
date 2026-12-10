import hashlib
import asyncio
import os
import shutil
import stat
import time
import zipfile
import zlib
from PIL import Image, UnidentifiedImageError
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import UploadFile
from loguru import logger
from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.run import RunEventType, RunState
from app.core.enums.tool import ToolKind
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.settings import BASE_DIR, ArtifactStorageSettings
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.run import AgentRunEvent
from app.models.artifact import Artifact
from app.models.artifact import ArtifactSource
from app.models.base import shanghai_now
from app.models.run import RunArtifactRead
from app.models.tool import SandboxLease, UserTool
from app.schemas.artifact import ArtifactOut, ArtifactPreviewOut
from app.services.agents.access import can_access_run_agent
from app.services.artifacts.pptx_extract import PPTX_MEDIA_TYPE
from app.services.artifacts.preview import PREVIEW_MEDIA_TYPES, build_artifact_preview
from app.services.artifacts.private_blob_store import delete_blob, old_blob_batches, read_blob, store_blob, using_s3
from app.services.artifacts.sources import load_read_source_artifact_ids, load_run_context_artifact_ids
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.streaming.sse import can_read_run
from app.services.runs.lifecycle import allocate_event_sequences

MAX_FILES = 5


def upload_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return (settings if settings is not None else ArtifactStorageSettings()).upload_max_bytes


MAX_GENERATED_FILE_BYTES = 10 * 1024 * 1024
MAX_IMAGE_BYTES = 2 * 1024 * 1024
ORPHAN_GRACE_SECONDS = 3600
MEDIA_TYPES = {
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".pdf": "application/pdf",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": PPTX_MEDIA_TYPE,
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
}
GENERATED_TEXT_MEDIA_TYPES = {
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".html": "text/html",
    ".csv": "text/csv",
    ".tsv": "text/tab-separated-values",
    ".json": "application/json",
    ".xml": "application/xml",
    ".yaml": "application/yaml",
    ".yml": "application/yaml",
    ".svg": "image/svg+xml",
    ".sql": "application/sql",
    ".py": "text/x-python",
    ".js": "text/javascript",
    ".ts": "text/typescript",
}


class ArtifactValidationError(ValueError):
    pass


def artifact_root(settings: ArtifactStorageSettings | None = None) -> Path:
    configured = Path((settings if settings is not None else ArtifactStorageSettings()).storage_dir).expanduser()
    root = configured if configured.is_absolute() else BASE_DIR / configured
    if root.is_symlink() or root.parent.is_symlink():
        raise ArtifactValidationError("文件存储目录不能是符号链接")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or stat.S_IMODE(root.stat().st_mode) & 0o077:
        raise ArtifactValidationError("文件存储目录必须仅供服务进程访问")
    return root


def storage_path(root: Path, key: str) -> Path:
    if len(key) != 32 or any(char not in "0123456789abcdef" for char in key):
        raise ArtifactValidationError("无效的文件存储键")
    return root / key


def _validate_office(path: Path, suffix: str) -> None:
    try:
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            names = {info.filename for info in infos}
            required = "word/document.xml" if suffix == ".docx" else "ppt/presentation.xml" if suffix == ".pptx" else "xl/workbook.xml"
            if "[Content_Types].xml" not in names or required not in names or len(infos) > 1000 or len(names) != len(infos):
                raise ArtifactValidationError("Office 文件结构无效")
            if sum(info.file_size for info in infos) > 50 * 1024 * 1024:
                raise ArtifactValidationError("Office 文件解压后超过限制")
            expanded = 0
            for info in infos:
                parts = Path(info.filename).parts
                if (
                    info.filename.startswith("/")
                    or ".." in parts
                    or "\\" in info.filename
                    or stat.S_ISLNK(info.external_attr >> 16)
                    or "vbaproject.bin" in info.filename.lower()
                    or info.flag_bits & 1
                ):
                    raise ArtifactValidationError("Office 文件包含不允许的内容")
                with archive.open(info) as stream:
                    while chunk := stream.read(1024 * 1024):
                        expanded += len(chunk)
                        if expanded > 50 * 1024 * 1024:
                            raise ArtifactValidationError("Office 文件解压后超过限制")
    except (zipfile.BadZipFile, RuntimeError, OSError, EOFError, zlib.error, NotImplementedError) as exc:
        raise ArtifactValidationError("Office 文件损坏或不可读取") from exc


def validate_file(path: Path, filename: str, *, generated: bool = False, allow_csv: bool = False) -> str:
    if not filename or len(filename) > 255 or filename in {".", ".."}:
        raise ArtifactValidationError("文件名无效")
    if Path(filename).name != filename or any(ord(char) < 32 for char in filename) or "\\" in filename:
        raise ArtifactValidationError("文件名包含非法字符")
    suffix = Path(filename).suffix.lower()
    allowed_types = MEDIA_TYPES | GENERATED_TEXT_MEDIA_TYPES if generated else MEDIA_TYPES
    if allow_csv:
        allowed_types = allowed_types | {
            ".csv": "text/csv",
        }
    if suffix not in allowed_types:
        raise ArtifactValidationError("不支持的文件格式")
    if suffix in GENERATED_TEXT_MEDIA_TYPES or suffix == ".txt":
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeError as exc:
            raise ArtifactValidationError("文本文件必须使用 UTF-8 编码") from exc
        if "\x00" in content:
            raise ArtifactValidationError("文本文件包含二进制内容")
    elif suffix == ".pdf":
        with path.open("rb") as stream:
            if stream.read(5) != b"%PDF-":
                raise ArtifactValidationError("PDF 文件签名无效")
            stream.seek(max(0, path.stat().st_size - 1024))
            if b"%%EOF" not in stream.read():
                raise ArtifactValidationError("PDF 文件缺少结束标记")
    elif suffix in {".png", ".jpg", ".jpeg"}:
        if path.stat().st_size > MAX_IMAGE_BYTES:
            raise ArtifactValidationError("图片超过 2 MiB")
        try:
            if suffix == ".png":
                with path.open("rb") as stream:
                    stream.seek(-12, os.SEEK_END)
                    if stream.read() != b"\x00\x00\x00\x00IEND\xaeB`\x82":
                        raise ArtifactValidationError("PNG 文件缺少结束块")
            with Image.open(path) as image:
                if image.format != ("PNG" if suffix == ".png" else "JPEG") or getattr(image, "n_frames", 1) != 1:
                    raise ArtifactValidationError("图片格式与扩展名不一致")
                if not 1 <= image.width <= 2048 or not 1 <= image.height <= 2048:
                    raise ArtifactValidationError("图片尺寸超过限制")
                image.load()
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            raise ArtifactValidationError("图片损坏或不可读取") from exc
    else:
        _validate_office(path, suffix)
    return allowed_types[suffix]


async def scan_file(path: Path, *, settings: ArtifactStorageSettings | None = None) -> None:
    if not (settings if settings is not None else ArtifactStorageSettings()).require_malware_scan:
        return
    scanner = shutil.which("clamscan")
    if scanner is None:
        raise ArtifactValidationError("文件扫描器不可用")
    try:
        process = await asyncio.create_subprocess_exec(scanner, "--no-summary", str(path), stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    except OSError:
        raise ArtifactValidationError("文件扫描器不可用") from None
    try:
        code = await asyncio.wait_for(process.wait(), timeout=30)
    except TimeoutError:
        process.kill()
        await process.wait()
        raise ArtifactValidationError("文件扫描超时") from None
    if code != 0:
        raise ArtifactValidationError("文件未通过恶意内容扫描" if code == 1 else "文件扫描失败")


async def enforce_owner_quota(
    db: AsyncSession,
    owner_id: int,
    *,
    add_count: int,
    add_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if active.owner_max_files < 1 or active.owner_max_bytes < 1:
        raise ArtifactValidationError("文件配额配置无效")
    owner = await db.scalar(select(Admin.id).where(Admin.id == owner_id).with_for_update())
    if owner is None:
        raise ArtifactValidationError("文件所有者不存在")
    now = shanghai_now(naive=True)
    count, total = (
        await db.execute(
            select(func.count(Artifact.id), func.coalesce(func.sum(Artifact.byte_size), 0)).where(
                Artifact.owner_id == owner_id,
                Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            ),
        )
    ).one()
    if count + add_count > active.owner_max_files or total + add_bytes > active.owner_max_bytes:
        raise ArtifactValidationError("文件数量或存储容量超过用户配额")


async def _cleanup_uncommitted_blob(
    root: Path,
    key: str,
    *,
    remote_attempted: bool,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    for path in (root / f".{key}.tmp", storage_path(root, key)):
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("未提交文件的本地清理失败：{}", type(exc).__name__)
    if remote_attempted:
        try:
            await delete_blob(root, key, settings=settings)
        except Exception as exc:
            logger.warning("未提交文件的对象清理失败：{}", type(exc).__name__)


def artifact_read_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return max(upload_max_bytes(settings), MAX_GENERATED_FILE_BYTES)


async def save_upload(
    file: UploadFile,
    owner_id: int,
    root: Path,
    *,
    max_bytes: int | None = None,
    allow_csv: bool = False,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[Artifact, Path]:
    active = settings if settings is not None else ArtifactStorageSettings()
    max_bytes = upload_max_bytes(active) if max_bytes is None else max_bytes
    filename = file.filename or ""
    key = uuid4().hex
    temporary = root / f".{key}.tmp"
    final = storage_path(root, key)
    total = 0
    digest = hashlib.sha256()
    remote_attempted = False
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            while chunk := await file.read(1024 * 1024):
                total += len(chunk)
                if total > max_bytes:
                    raise ArtifactValidationError(f"单个文件超过 {max_bytes / (1024 * 1024):g} MiB")
                digest.update(chunk)
                stream.write(chunk)
        if total == 0:
            raise ArtifactValidationError("文件不能为空")
        media_type = validate_file(temporary, filename, allow_csv=allow_csv)
        await scan_file(temporary, settings=active)
        if using_s3(active):
            remote_attempted = True
            await store_blob(root, key, temporary, settings=active)
            temporary.unlink(missing_ok=True)
        else:
            os.replace(temporary, final)
        retention_days = active.retention_days
        if retention_days < 1:
            raise ArtifactValidationError("文件保留天数必须大于零")
        expires_at = shanghai_now(naive=True) + timedelta(days=retention_days)
        return Artifact(
            id=str(uuid4()),
            owner_id=owner_id,
            filename=filename,
            media_type=media_type,
            byte_size=total,
            sha256=digest.hexdigest(),
            storage_key=key,
            source=ArtifactOrigin.UPLOAD,
            state=ArtifactState.READY,
            is_deleted=0,
            status=1,
            expires_at=expires_at,
        ), final
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        raise
    finally:
        await file.close()


async def publish_generated_artifact(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    publication_key: str,
    filename: str,
    content: bytes,
    root: Path,
    *,
    source_artifact_id: str | None = None,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not publication_key or len(publication_key) > 128 or not content or len(content) > MAX_GENERATED_FILE_BYTES:
        raise ArtifactValidationError("产物发布参数无效或文件超过 10 MiB")
    digest = hashlib.sha256(content).hexdigest()
    async with sessions() as db:
        existing = await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key))
        if existing is not None:
            if (
                existing.filename != filename
                or existing.sha256 != digest
                or existing.state != ArtifactState.READY
                or existing.source_artifact_id != source_artifact_id
            ):
                raise ArtifactValidationError("产物发布幂等键与已有文件冲突")
            return existing

    key = uuid4().hex
    temporary = root / f".{key}.tmp"
    final = storage_path(root, key)
    remote_attempted = False
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
        media_type = validate_file(temporary, filename)
        await scan_file(temporary, settings=active)
        if using_s3(active):
            remote_attempted = True
            await store_blob(root, key, temporary, settings=active)
            temporary.unlink(missing_ok=True)
        else:
            os.replace(temporary, final)
        published_sequence = None
        async with sessions.begin() as db:
            run = await db.get(AgentRun, run_id)
            user = await db.get(Admin, run.owner_id) if run is not None else None
            if run is None or run.state != RunState.COMPLETED or user is None or user.status != 1 or user.is_deleted != 0:
                raise ArtifactValidationError("仅可为已完成且所有者有效的运行发布产物")
            if source_artifact_id is not None:
                source = await db.get(Artifact, source_artifact_id)
                if (
                    source is None
                    or source.owner_id != run.owner_id
                    or source.source != ArtifactOrigin.UPLOAD
                    or source.state != ArtifactState.READY
                    or source.is_deleted != 0
                    or source.expires_at is not None
                    and source.expires_at <= shanghai_now(naive=True)
                ):
                    raise ArtifactValidationError("来源文件不可用")
            retention_days = active.retention_days
            if retention_days < 1:
                raise ArtifactValidationError("文件保留天数必须大于零")
            expires_at = shanghai_now(naive=True) + timedelta(days=retention_days)
            await enforce_owner_quota(db, run.owner_id, add_count=1, add_bytes=len(content), settings=active)
            artifact = Artifact(
                id=str(uuid4()),
                owner_id=run.owner_id,
                run_id=run_id,
                publication_key=publication_key,
                source_artifact_id=source_artifact_id,
                filename=filename,
                media_type=media_type,
                byte_size=len(content),
                sha256=digest,
                storage_key=key,
                source=ArtifactOrigin.GENERATED,
                state=ArtifactState.READY,
                expires_at=expires_at,
                is_deleted=0,
                status=1,
            )
            db.add(artifact)
            await db.flush()
            result = await db.execute(
                update(AgentRun)
                .where(AgentRun.id == run_id, AgentRun.state == RunState.COMPLETED, AgentRun.version == run.version)
                .values(version=run.version + 1)
                .execution_options(synchronize_session=False),
            )
            if result.rowcount != 1:
                raise ArtifactValidationError("运行状态已变化")
            published_sequence = await allocate_event_sequences(db, run_id, 1)
            db.add(
                AgentRunEvent(
                    run_id=run_id,
                    sequence=published_sequence,
                    protocol_version=1,
                    event_type=RunEventType.ARTIFACT_PUBLISHED,
                    state=RunState.COMPLETED,
                    artifact_id=artifact.id,
                ),
            )
            await db.flush()
        if published_sequence is not None:
            await notify_run_event(run_id, published_sequence, redis_enabled=redis_enabled)
        return artifact
    except IntegrityError:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        async with sessions() as db:
            existing = await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key))
        if (
            existing is not None
            and existing.filename == filename
            and existing.sha256 == digest
            and existing.state == ArtifactState.READY
            and existing.source_artifact_id == source_artifact_id
        ):
            return existing
        raise ArtifactValidationError("产物发布幂等键与已有文件冲突") from None
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        raise


ResultSourceAuthorizer = Callable[[AsyncSession, int, Any], Awaitable[bool]]
_RESULT_SOURCE_AUTHORIZERS: dict[str, ResultSourceAuthorizer] = {}


def register_result_source_authorizer(source_key: str, authorizer: ResultSourceAuthorizer) -> None:
    _RESULT_SOURCE_AUTHORIZERS[source_key] = authorizer


async def can_access_result_source(db: AsyncSession, run_id: str | None, owner_id: int, source: dict) -> bool:
    if source.get("tool_kind") != ToolKind.SCRIPT:
        return True
    run = await db.get(AgentRun, run_id) if run_id is not None else None
    if run is None or run.owner_id != owner_id or not await can_access_run_agent(db, run.agent_id, owner_id):
        return False
    tool_id = source.get("tool_id")
    if type(tool_id) is int:
        script = await db.get(UserTool, tool_id, populate_existing=True)
        return script is not None and (
            script.owner_id == owner_id or (script.visibility == Visibility.PUBLIC and script.status == 1 and script.is_deleted == 0 and script.enabled)
        )
    for key, authorizer in tuple(_RESULT_SOURCE_AUTHORIZERS.items()):
        value = source.get(key)
        if value is not None:
            return await authorizer(db, owner_id, value)
    return False


async def stage_generated_artifact(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    lease_token: str,
    filename: str,
    data: bytes,
    root: Path,
    *,
    tool_result: dict | None = None,
    replace_pending: bool = False,
    settings: ArtifactStorageSettings | None = None,
    redis_enabled: bool = False,
) -> Artifact:
    active = settings if settings is not None else ArtifactStorageSettings()
    suffix = Path(filename).suffix.lower()
    if suffix not in MEDIA_TYPES | GENERATED_TEXT_MEDIA_TYPES or len(filename) > 120:
        raise ArtifactValidationError("生成文件格式不支持或文件名超过 120 字符")
    if not data or len(data) > MAX_GENERATED_FILE_BYTES:
        raise ArtifactValidationError("生成文件为空或超过 10 MiB")
    prefix = "model-txt-" if suffix == ".txt" else "model-file-"
    publication_key = prefix + hashlib.sha256(filename.encode("utf-8")).hexdigest()
    digest = hashlib.sha256(data).hexdigest()

    async def existing_artifact() -> Artifact | None:
        async with sessions() as db:
            item = await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key))
            if item is not None and tool_result is not None:
                if (
                    item.owner_id != owner_id
                    or item.status != 1
                    or item.is_deleted != 0
                    or item.expires_at is not None
                    and item.expires_at <= shanghai_now(naive=True)
                    or not await can_access_result_source(db, run_id, owner_id, tool_result)
                ):
                    raise ArtifactValidationError("结果引用已失效")
            return item

    target_state = ArtifactState.READY if tool_result is not None else ArtifactState.PENDING
    existing = await existing_artifact()
    if existing is not None:
        can_replace = (
            replace_pending
            and existing.state == ArtifactState.PENDING
            and target_state == ArtifactState.PENDING
            and existing.tool_result is None
            and tool_result is None
            and existing.filename == filename
        )
        if (
            existing.sha256 == digest
            and existing.filename == filename
            and existing.state == target_state
            and existing.tool_result == tool_result
        ):
            return existing
        if not can_replace:
            raise ArtifactValidationError("同名生成文件内容冲突")

    key = uuid4().hex
    temporary = root / f".{key}.tmp"
    remote_attempted = False
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
        media_type = validate_file(temporary, filename, generated=True)
        await scan_file(temporary, settings=active)
        if using_s3(active):
            remote_attempted = True
            await store_blob(root, key, temporary, settings=active)
            temporary.unlink(missing_ok=True)
        else:
            os.replace(temporary, storage_path(root, key))
        published_sequence = None
        replaced_storage_key = None
        async with sessions.begin() as db:
            run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id).with_for_update())
            now = shanghai_now(naive=True)
            if (
                run is None
                or run.owner_id != owner_id
                or run.state != RunState.RUNNING
                or run.lease_token != lease_token
                or run.lease_expires_at is None
                or run.lease_expires_at <= now
            ):
                raise ArtifactValidationError("运行授权已失效")
            reads = (
                await db.scalars(
                    select(RunArtifactRead.source_artifact_id)
                    .where(RunArtifactRead.run_id == run_id, RunArtifactRead.owner_id == owner_id)
                    .order_by(RunArtifactRead.id),
                )
            ).all()
            source_ids = list(dict.fromkeys(reads))
            current_existing = (
                await db.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.publication_key == publication_key).with_for_update())
                if replace_pending and tool_result is None
                else None
            )
            if current_existing is not None:
                if (
                    current_existing.owner_id != owner_id
                    or current_existing.state != ArtifactState.PENDING
                    or current_existing.tool_result is not None
                    or current_existing.filename != filename
                    or current_existing.is_deleted != 0
                    or current_existing.status != 1
                ):
                    raise ArtifactValidationError("同名生成文件内容冲突")
                delta_bytes = len(data) - current_existing.byte_size
                if delta_bytes > 0:
                    await enforce_owner_quota(db, owner_id, add_count=0, add_bytes=delta_bytes, settings=active)
                replaced_storage_key = current_existing.storage_key
                current_existing.media_type = media_type
                current_existing.byte_size = len(data)
                current_existing.sha256 = digest
                current_existing.storage_key = key
                current_existing.expires_at = now + timedelta(hours=1)
                await db.execute(delete(ArtifactSource).where(ArtifactSource.target_artifact_id == current_existing.id))
                artifact = current_existing
            else:
                if tool_result is not None:
                    if not await can_access_run_agent(db, run.agent_id, owner_id) or not await can_access_result_source(db, run_id, owner_id, tool_result):
                        raise ArtifactValidationError("结果来源授权已失效")
                    count = await db.scalar(select(func.count(Artifact.id)).where(Artifact.run_id == run_id, Artifact.tool_result.is_not(None)))
                    if count >= active.mcp_result_max_per_run or active.retention_days < 1:
                        raise ArtifactValidationError("本轮结果数量或保留期限配置不允许继续保存")
                await enforce_owner_quota(db, owner_id, add_count=1, add_bytes=len(data), settings=active)
                artifact = Artifact(
                    id=str(uuid4()),
                    owner_id=owner_id,
                    run_id=run_id,
                    publication_key=publication_key,
                    filename=filename,
                    media_type=media_type,
                    byte_size=len(data),
                    sha256=digest,
                    storage_key=key,
                    tool_result=tool_result,
                    source=ArtifactOrigin.GENERATED,
                    state=target_state,
                    expires_at=now + (timedelta(days=active.retention_days) if tool_result is not None else timedelta(hours=1)),
                    is_deleted=0,
                    status=1,
                )
                db.add(artifact)
                await db.flush()
            if tool_result is not None:
                updated = await db.execute(
                    update(AgentRun)
                    .where(
                        AgentRun.id == run_id,
                        AgentRun.state == RunState.RUNNING,
                        AgentRun.lease_token == lease_token,
                        AgentRun.version == run.version,
                        AgentRun.lease_expires_at > shanghai_now(naive=True),
                    )
                    .values(version=run.version + 1)
                    .execution_options(synchronize_session=False)
                )
                if updated.rowcount != 1:
                    raise ArtifactValidationError("运行或结果发布竞争，完整响应尚未发布")
                published_sequence = await allocate_event_sequences(db, run_id, 1)
                db.add(
                    AgentRunEvent(
                        run_id=run_id,
                        sequence=published_sequence,
                        protocol_version=1,
                        event_type=RunEventType.ARTIFACT_PUBLISHED,
                        state=RunState.RUNNING,
                        artifact_id=artifact.id,
                    )
                )
            db.add_all(
                [
                    ArtifactSource(target_artifact_id=artifact.id, source_artifact_id=source_id, run_id=run_id, owner_id=owner_id, position=position)
                    for position, source_id in enumerate(source_ids)
                ],
            )
        if replaced_storage_key is not None and replaced_storage_key != key:
            await _cleanup_uncommitted_blob(root, replaced_storage_key, remote_attempted=using_s3(active), settings=active)
        if published_sequence is not None:
            await notify_run_event(run_id, published_sequence, redis_enabled=redis_enabled)
        return artifact
    except IntegrityError:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        existing = await existing_artifact()
        if (
            existing is not None
            and existing.sha256 == digest
            and existing.filename == filename
            and existing.state == target_state
            and existing.tool_result == tool_result
        ):
            return existing
        raise ArtifactValidationError("同名生成文件内容冲突") from None
    except BaseException:
        await _cleanup_uncommitted_blob(root, key, remote_attempted=remote_attempted, settings=active)
        raise


async def _remove_unreferenced_local_files(sessions: async_sessionmaker[AsyncSession], paths: list[Path], *, limit: int) -> int:
    keys = [path.name for path in paths if not path.name.endswith(".tmp")]
    async with sessions() as db:
        referenced = (
            set((await db.scalars(select(Artifact.storage_key).where(Artifact.storage_key.in_(keys), Artifact.state == ArtifactState.READY))).all())
            if keys
            else set()
        )
        if keys:
            referenced.update(
                (
                    await db.scalars(
                        select(SandboxLease.snapshot_storage_key).where(SandboxLease.snapshot_storage_key.in_(keys))
                    )
                ).all()
            )
    removed = 0
    for path in paths:
        if path.name not in referenced:
            path.unlink(missing_ok=True)
            removed += 1
            if removed >= limit:
                break
    return removed


async def prune_artifacts(
    sessions: async_sessionmaker[AsyncSession],
    root: Path,
    *,
    limit: int = 1000,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[int, int]:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的文件清理批量")
    now = shanghai_now(naive=True)
    async with sessions.begin() as db:
        expired = list(
            (
                await db.scalars(
                    select(Artifact)
                    .where(
                        Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING)),
                        Artifact.expires_at.is_not(None),
                        Artifact.expires_at <= now,
                    )
                    .order_by(Artifact.expires_at, Artifact.id)
                    .limit(limit),
                )
            ).all(),
        )
        for item in expired:
            item.state = ArtifactState.DELETED
            item.is_deleted = 1
    for item in expired:
        await delete_blob(root, item.storage_key, settings=settings)

    cutoff = time.time() - ORPHAN_GRACE_SECONDS
    candidates = []
    orphaned = 0
    for path in root.iterdir():
        if path.is_symlink() or not path.is_file() or path.stat().st_mtime > cutoff:
            continue
        name = path.name
        is_key = len(name) == 32 and all(char in "0123456789abcdef" for char in name)
        is_temporary = len(name) == 37 and name.startswith(".") and name.endswith(".tmp") and all((char in "0123456789abcdef" for char in name[1:-4]))
        if not (is_key or is_temporary):
            continue
        candidates.append(path)
        if len(candidates) >= limit:
            orphaned += await _remove_unreferenced_local_files(sessions, candidates, limit=limit - orphaned)
            candidates.clear()
            if orphaned >= limit:
                return len(expired), orphaned
    if candidates:
        orphaned += await _remove_unreferenced_local_files(sessions, candidates, limit=limit - orphaned)
        if orphaned >= limit:
            return len(expired), orphaned
    if using_s3(settings):
        async for old_keys in old_blob_batches(before=shanghai_now() - timedelta(seconds=ORPHAN_GRACE_SECONDS), batch_size=limit, settings=settings):
            async with sessions() as db:
                referenced = (
                    set((await db.scalars(select(Artifact.storage_key).where(Artifact.storage_key.in_(old_keys), Artifact.state == ArtifactState.READY))).all())
                    if old_keys
                    else set()
                )
                if old_keys:
                    referenced.update(
                        (
                            await db.scalars(
                                select(SandboxLease.snapshot_storage_key).where(SandboxLease.snapshot_storage_key.in_(old_keys))
                            )
                        ).all()
                    )
            for key in old_keys:
                if key not in referenced:
                    await delete_blob(root, key, settings=settings)
                    orphaned += 1
                    if orphaned >= limit:
                        return len(expired), orphaned
    return len(expired), orphaned


async def get_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    check_result_source: bool = True,
) -> Artifact:
    """将不存在、过期和跨用户文件统一隐藏为 404。"""
    artifact = await db.get(Artifact, artifact_id)
    if (
        artifact is None
        or artifact.owner_id != owner_id
        or artifact.state != ArtifactState.READY
        or artifact.status != 1
        or artifact.is_deleted != 0
        or (artifact.expires_at is not None and artifact.expires_at <= shanghai_now(naive=True))
        or (
            check_result_source
            and artifact.tool_result is not None
            and not await can_access_result_source(db, artifact.run_id, owner_id, artifact.tool_result)
        )
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    if artifact.run_id is not None:
        run = await db.get(AgentRun, artifact.run_id)
        if run and not await can_read_run(db, run, owner_id):
            raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    return artifact


async def _cleanup_failed_uploads(
    saved: list[tuple[Artifact, Path]],
    root: Path,
    settings: ArtifactStorageSettings,
) -> None:
    for item, path in saved:
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("上传回滚后的本地清理失败：{}", type(exc).__name__)
        try:
            await delete_blob(root, item.storage_key, settings=settings)
        except Exception as exc:
            logger.warning("上传回滚后的对象清理失败：{}", type(exc).__name__)


async def upload_user_artifacts(
    db: AsyncSession,
    files: list[UploadFile],
    owner_id: int,
    *,
    content_length: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> list[dict[str, Any]]:
    active = settings if settings is not None else ArtifactStorageSettings()
    if content_length is not None and content_length.isdecimal() and int(content_length) > MAX_FILES * upload_max_bytes(active) + 1024 * 1024:
        raise CustomException(status_code=413, custom_code=10005, detail="上传请求超过大小限制")
    if not 1 <= len(files) <= MAX_FILES:
        raise CustomException(status_code=400, custom_code=10006, detail="每批只允许上传 1 到 5 个文件")
    root = artifact_root(active)
    saved: list[tuple[Artifact, Path]] = []
    try:
        for file in files:
            saved.append(await save_upload(file, owner_id, root, settings=active))
        await enforce_owner_quota(
            db,
            owner_id,
            add_count=len(saved),
            add_bytes=sum(item.byte_size for item, _ in saved),
            settings=active,
        )
        db.add_all([item for item, _ in saved])
        await db.commit()
    except ArtifactValidationError as exc:
        await db.rollback()
        await _cleanup_failed_uploads(saved, root, active)
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    except BaseException:
        await db.rollback()
        await _cleanup_failed_uploads(saved, root, active)
        raise
    return [ArtifactOut.model_validate(item).model_dump(mode="json") for item, _ in saved]


async def _serialize_artifacts_with_lineage(
    db: AsyncSession,
    owner_id: int,
    items: list[Artifact],
) -> list[dict[str, Any]]:
    generated_items = [item for item in items if item.source == ArtifactOrigin.GENERATED and item.run_id is not None]
    run_ids = list(dict.fromkeys(item.run_id for item in generated_items if item.run_id is not None))
    context_map = await load_run_context_artifact_ids(db, owner_id, run_ids) if run_ids else {}
    read_source_map = await load_read_source_artifact_ids(db, owner_id, [item.id for item in generated_items]) if generated_items else {}
    output: list[dict[str, Any]] = []
    for item in items:
        data = ArtifactOut.model_validate(item).model_dump(mode="json")
        if item.source == ArtifactOrigin.GENERATED and item.run_id is not None:
            data["context_artifact_ids"] = context_map.get(item.run_id, [])
            data["read_source_artifact_ids"] = read_source_map.get(item.id, [])
        output.append(data)
    return output


async def list_user_artifacts(
    db: AsyncSession,
    owner_id: int,
    *,
    source: ArtifactOrigin | None = None,
    run_id: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    now = shanghai_now(naive=True)
    conditions = [
        Artifact.owner_id == owner_id,
        Artifact.state == ArtifactState.READY,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.source != ArtifactOrigin.SKILL_RESOURCE,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if source is not None:
        conditions.append(Artifact.source == source)
    if run_id is not None:
        conditions.append(Artifact.run_id == run_id)
    total = int(await db.scalar(select(func.count(Artifact.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(*conditions)
                .order_by(Artifact.create_time.desc(), Artifact.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    visible = [item for item in rows if item.tool_result is None or await can_access_result_source(db, item.run_id, owner_id, item.tool_result)]
    return {
        "items": await _serialize_artifacts_with_lineage(db, owner_id, visible),
        "total": total,
        "page": page,
        "page_size": page_size,
    }


async def list_run_generated_artifacts(db: AsyncSession, run_id: str, owner_id: int) -> list[dict[str, Any]]:
    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != owner_id or not await can_read_run(db, run, owner_id):
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    now = shanghai_now(naive=True)
    rows = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id == run_id,
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
                .order_by(Artifact.create_time, Artifact.id)
            )
        ).all()
    )
    visible = [item for item in rows if item.tool_result is None or await can_access_result_source(db, item.run_id, owner_id, item.tool_result)]
    return await _serialize_artifacts_with_lineage(db, owner_id, visible)


async def read_artifact_detail(db: AsyncSession, artifact_id: str, owner_id: int) -> dict[str, Any]:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    serialized = await _serialize_artifacts_with_lineage(db, owner_id, [item])
    return serialized[0]


async def preview_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> ArtifactPreviewOut:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    if item.media_type not in PREVIEW_MEDIA_TYPES:
        raise CustomException(status_code=415, custom_code=10006, detail="暂不支持该类型的预览，请下载原件查看")
    active = settings if settings is not None else ArtifactStorageSettings()
    try:
        content = await read_blob(artifact_root(active), item.storage_key, max_bytes=artifact_read_max_bytes(active), settings=active)
    except (OSError, ValueError, BotoCoreError, ClientError):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在") from None
    try:
        return await asyncio.to_thread(build_artifact_preview, item.id, item.filename, item.media_type, content)
    except Exception as exc:
        logger.warning("文件预览解析失败：{}", type(exc).__name__)
        raise CustomException(status_code=422, custom_code=10006, detail="文件内容无法预览，请下载原件查看") from None


async def read_owned_artifact_content(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[Artifact, bytes | None, Path | None]:
    item = await get_owned_artifact(db, artifact_id, owner_id)
    active = settings if settings is not None else ArtifactStorageSettings()
    if using_s3(active):
        try:
            content = await read_blob(artifact_root(active), item.storage_key, max_bytes=artifact_read_max_bytes(active), settings=active)
        except (OSError, ValueError, BotoCoreError, ClientError):
            raise CustomException(status_code=404, custom_code=10002, detail="文件不存在") from None
        return item, content, None
    path = storage_path(artifact_root(active), item.storage_key)
    if not path.is_file() or path.is_symlink():
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在")
    return item, None, path


async def read_artifact_slice(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    offset: int = 0,
    limit: int = 16384,
    expected_sha256: str | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    """通用文本/JSON 文件分段切片读取，支持可选 SHA-256 一致性校验。"""
    item = await get_owned_artifact(db, artifact_id, owner_id)
    if expected_sha256 is not None and item.sha256 != expected_sha256:
        raise CustomException(status_code=409, custom_code=10003, detail="文件摘要不符，请刷新后重试")
    active = settings if settings is not None else ArtifactStorageSettings()
    try:
        raw = await read_blob(artifact_root(active), item.storage_key, max_bytes=artifact_read_max_bytes(active), settings=active)
    except (OSError, ValueError, BotoCoreError, ClientError):
        raise CustomException(status_code=404, custom_code=10002, detail="文件不存在") from None
    if hashlib.sha256(raw).hexdigest() != item.sha256:
        raise CustomException(status_code=409, custom_code=10003, detail="文件完整性校验失败")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise CustomException(status_code=415, custom_code=10006, detail="仅支持 UTF-8 文本或 JSON 文件分段读取") from None
    total_chars = len(text)
    if offset < 0 or offset > total_chars:
        raise CustomException(status_code=400, custom_code=10006, detail="切片起始偏移超出文件长度")
    safe_limit = max(1, min(limit, 65536))
    end_offset = min(offset + safe_limit, total_chars)
    fragment = text[offset:end_offset]
    complete = end_offset >= total_chars
    next_offset = None if complete else end_offset
    fragment_format = "json" if item.media_type == "application/json" else "text"
    return {
        "artifact_id": item.id,
        "sha256": item.sha256,
        "offset": offset,
        "end_offset": end_offset,
        "next_offset": next_offset,
        "total_characters": total_chars,
        "saved_bytes": len(raw),
        "text_fragment": fragment,
        "fragment_format": fragment_format,
        "complete": complete,
        "notice": "" if complete else "结果已分段展示，请按 next_offset 继续读取后续内容",
        "source": dict(item.tool_result) if isinstance(item.tool_result, dict) else None,
    }


async def delete_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    item = await get_owned_artifact(db, artifact_id, owner_id, check_result_source=False)
    if item.source == ArtifactOrigin.SKILL_RESOURCE:
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 包资源是不可变版本文件，不能单独删除")
    item.state = ArtifactState.DELETED
    item.is_deleted = 1
    await db.commit()
    active = settings if settings is not None else ArtifactStorageSettings()
    try:
        await delete_blob(artifact_root(active), item.storage_key, settings=active)
    except (OSError, BotoCoreError, ClientError) as exc:
        logger.warning("已撤销文件 {} 的访问，但文件清理失败：{}", artifact_id, type(exc).__name__)
