# -*- coding: utf-8 -*-
"""容器内统一运维入口（python -m app.ops <create-admin | sandbox-images | migrate-s3>）。"""

from __future__ import annotations

import argparse
import asyncio
from getpass import getpass
import hashlib
import json
from pathlib import Path

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.enums.tool import ToolEnvironmentState, ToolKind
from app.core.settings import ArtifactStorageSettings
from app.db.session import AsyncSessionLocal, close_db
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.tool import RunTool, ToolExecutionLease, UserTool, UserToolVersion
from app.services.artifacts.blob import (
    BlobIntegrityError,
    BlobNotFoundError,
    artifact_root,
    delete_blob,
    storage_path,
    store_blob,
    using_s3,
    verify_blob_integrity,
)
from app.services.artifacts.codecs import ArtifactValidationError, artifact_read_max_bytes
from app.services.artifacts.store import ActiveArtifactRecord, iter_active_artifact_records
from app.services.auth.identity import audit, ensure_unique_identity, set_user_password


# ── create-admin ──


async def create_first_admin(username: str, mail: str | None, password: str) -> None:
    """仅在没有有效管理员时创建首位管理员。"""
    async with AsyncSessionLocal() as db:
        if await db.scalar(
            select(func.count())
            .select_from(Admin)
            .where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0)
        ):
            raise SystemExit("已有有效管理员；请通过管理员 API 创建后续账户")
        await ensure_unique_identity(db, username=username, mail=mail)
        admin = Admin(username=username, mail=mail, role=UserRole.ADMIN, status=1, is_deleted=0)
        set_user_password(admin, password)
        db.add(admin)
        await db.flush()
        audit(db, "user.bootstrap_admin", actor_id=admin.id, target_id=admin.id)
        await db.commit()
        print(f"管理员已创建：{admin.id} ({admin.username})")


# ── sandbox-images ──


def _resolve_image_id(tag: str, overrides: dict[str, str]) -> str:
    identifier = overrides.get(tag, tag).strip()
    if not identifier:
        raise ValueError("配置沙箱镜像 ID 无效")
    return identifier


async def image_references(sessions: async_sessionmaker, *, image_ids: dict[str, str] | None = None) -> dict:
    """收集当前数据库与配置仍在引用的脚本沙箱镜像快照，防止误删。"""
    overrides = image_ids or {}
    current = _resolve_image_id(get_config().SCRIPT_SANDBOX_IMAGE, overrides)
    images = {
        current: ["deployment-config"],
    }
    unresolved = 0
    unresolved_details: list[str] = []
    unbound_details: list[str] = []
    async with sessions() as db:
        versions = (
            await db.scalars(
                select(UserToolVersion)
                .outerjoin(UserTool, UserTool.id == UserToolVersion.tool_id)
                .where(or_(UserTool.kind == ToolKind.SCRIPT, UserToolVersion.script_language.is_not(None)))
            )
        ).all()
        for version in versions:
            image = version.environment_image
            if image is None:
                if version.verified or version.environment_state == ToolEnvironmentState.READY:
                    unbound_details.append(f"tool:{version.tool_id}:v{version.version}")
                continue
            resolved = _resolve_image_id(image, overrides)
            images.setdefault(resolved, []).append(f"tool:{version.tool_id}:v{version.version}")
        missing = await db.scalar(
            select(RunTool.id)
            .outerjoin(UserToolVersion, (RunTool.tool_id == UserToolVersion.tool_id) & (RunTool.tool_version == UserToolVersion.version))
            .where(UserToolVersion.id.is_(None))
            .limit(1),
        )
        if missing is not None:
            unresolved += 1
            unresolved_details.append(f"run-tool:{missing}")
        busy_run = await db.scalar(
            select(AgentRun.id)
            .where(AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)))
            .limit(1),
        )
        busy_lease = await db.scalar(select(ToolExecutionLease.id).where(ToolExecutionLease.expires_at > shanghai_now(naive=True)).limit(1))
        building = await db.scalar(select(UserToolVersion.id).where(UserToolVersion.environment_state == ToolEnvironmentState.BUILDING).limit(1))
    return {
        "version": 2,
        "unbound_details": unbound_details,
        "images": images,
        "unresolved": unresolved,
        "unresolved_details": unresolved_details,
        "busy": busy_run is not None or busy_lease is not None or building is not None,
    }


# ── migrate-s3 ──


def _verify_local_file_sync(path: Path, expected_size: int, expected_sha256: str, max_bytes: int) -> None:
    if path.is_symlink() or not path.is_file():
        raise BlobNotFoundError("本地文件不存在")
    if path.stat().st_size > max_bytes or path.stat().st_size != expected_size:
        raise BlobIntegrityError("本地文件大小不一致")
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected_sha256:
            raise BlobIntegrityError("本地文件摘要不一致")


async def _migrate_one(
    record: ActiveArtifactRecord,
    root: Path,
    *,
    max_bytes: int,
    settings: ArtifactStorageSettings,
    semaphore: asyncio.Semaphore,
) -> str:
    async with semaphore:
        try:
            await verify_blob_integrity(
                root,
                record.storage_key,
                expected_sha256=record.sha256,
                expected_size=record.byte_size,
                max_bytes=max_bytes,
                settings=settings,
            )
            return "verified"
        except BlobIntegrityError:
            raise ArtifactValidationError(f"远端文件摘要不一致：{record.id}") from None
        except BlobNotFoundError:
            pass

        path = storage_path(root, record.storage_key)
        try:
            await asyncio.to_thread(_verify_local_file_sync, path, record.byte_size, record.sha256, max_bytes)
        except BlobNotFoundError:
            raise ArtifactValidationError(f"本地文件不存在：{record.id}") from None
        except BlobIntegrityError:
            raise ArtifactValidationError(f"本地文件摘要不一致：{record.id}") from None

        await store_blob(root, record.storage_key, path, settings=settings)
        try:
            await verify_blob_integrity(
                root,
                record.storage_key,
                expected_sha256=record.sha256,
                expected_size=record.byte_size,
                max_bytes=max_bytes,
                settings=settings,
            )
        except BaseException:
            await delete_blob(root, record.storage_key, settings=settings)
            raise ArtifactValidationError(f"远端上传校验失败：{record.id}") from None
        return "uploaded"


async def migrate_local_artifacts_to_s3(
    sessions: async_sessionmaker[AsyncSession],
    root: Path,
    *,
    batch_size: int = 100,
    concurrency: int = 8,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[int, int]:
    """保留本地正文，远端已存在时只验证；首次上传后通过完整性校验确认。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        raise ValueError("迁移前必须启用 S3 存储后端")
    if not 1 <= batch_size <= 1000:
        raise ValueError("无效的迁移批量")
    if not 1 <= concurrency <= 32:
        raise ValueError("无效的迁移并发度")
    max_bytes = artifact_read_max_bytes(active)
    semaphore = asyncio.Semaphore(concurrency)
    uploaded = verified = 0
    async for batch in iter_active_artifact_records(sessions, batch_size=batch_size):
        if concurrency == 1 or len(batch) == 1:
            for record in batch:
                outcome = await _migrate_one(record, root, max_bytes=max_bytes, settings=active, semaphore=semaphore)
                if outcome == "uploaded":
                    uploaded += 1
                else:
                    verified += 1
        else:
            outcomes = await asyncio.gather(
                *(_migrate_one(record, root, max_bytes=max_bytes, settings=active, semaphore=semaphore) for record in batch)
            )
            uploaded += sum(1 for item in outcomes if item == "uploaded")
            verified += sum(1 for item in outcomes if item == "verified")
    return uploaded, verified


# ── CLI Dispatcher ──


def _cmd_create_admin(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    username = args.username.strip().lower()
    mail = args.mail.strip().lower() if args.mail else None
    if (
        not 3 <= len(username) <= 64
        or not username[0].isascii()
        or not username[0].isalpha()
        or not all(char.isascii() and (char.isalnum() or char == "_") for char in username)
    ):
        parser.error("用户名需以字母开头，使用 3-64 位英文字母、数字或下划线")
    password = getpass("密码：")
    confirmation = getpass("确认密码：")
    if password != confirmation:
        parser.error("两次密码不一致")

    async def _run() -> None:
        try:
            await create_first_admin(username, mail, password)
        finally:
            await close_db()

    asyncio.run(_run())


def _cmd_sandbox_images(args: argparse.Namespace) -> None:
    overrides: dict[str, str] = {}
    for entry in args.image_id:
        if "=" in entry:
            tag, digest = entry.split("=", 1)
            overrides[tag] = digest

    async def _collect() -> dict:
        try:
            return await image_references(AsyncSessionLocal, image_ids=overrides)
        finally:
            await close_db()

    print(json.dumps(asyncio.run(_collect()), ensure_ascii=False))


def _cmd_migrate_s3(args: argparse.Namespace) -> None:
    async def _run() -> None:
        settings = get_config().to_artifact_settings()
        try:
            uploaded, verified = await migrate_local_artifacts_to_s3(
                AsyncSessionLocal,
                artifact_root(settings),
                batch_size=args.batch_size,
                concurrency=args.concurrency,
                settings=settings,
            )
            print(f"上传 {uploaded} 个文件；验证已有远端文件 {verified} 个。")
        finally:
            await close_db()

    asyncio.run(_run())


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m app.ops", description="Y-Point 容器内统一运维入口")
    subparsers = parser.add_subparsers(dest="command", required=True)

    admin_p = subparsers.add_parser("create-admin", help="初始化首位管理员")
    admin_p.add_argument("username")
    admin_p.add_argument("--mail")

    img_p = subparsers.add_parser("sandbox-images", help="输出当前数据库仍在引用的沙箱镜像快照")
    img_p.add_argument("--image-id", action="append", default=[])

    s3_p = subparsers.add_parser("migrate-s3", help="验证并并发复制当前业务库中有效的本地文件至 S3")
    s3_p.add_argument("--batch-size", type=int, default=100, help="每批读取的文件元数据数量，1 至 1000")
    s3_p.add_argument("--concurrency", type=int, default=8, help="并发上传协程数，1 至 32")

    args = parser.parse_args(argv)
    if args.command == "create-admin":
        _cmd_create_admin(args, parser)
    elif args.command == "sandbox-images":
        _cmd_sandbox_images(args)
    elif args.command == "migrate-s3":
        _cmd_migrate_s3(args)


if __name__ == "__main__":
    main()
