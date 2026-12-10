# -*- coding: utf-8 -*-
"""在切换文件后端前并发核对并复制仍有效的本地私有文件至 S3 兼容存储。"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.settings import ArtifactStorageSettings
from app.db.session import AsyncSessionLocal, close_db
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


async def _run(batch_size: int, concurrency: int) -> None:
    settings = get_config().to_artifact_settings()
    try:
        uploaded, verified = await migrate_local_artifacts_to_s3(
            AsyncSessionLocal,
            artifact_root(settings),
            batch_size=batch_size,
            concurrency=concurrency,
            settings=settings,
        )
        print(f"上传 {uploaded} 个文件；验证已有远端文件 {verified} 个。")
    finally:
        await close_db()


def main() -> None:
    parser = argparse.ArgumentParser(description="验证并并发复制当前业务库中有效的本地文件至 S3")
    parser.add_argument("--batch-size", type=int, default=100, help="每批读取的文件元数据数量，1 至 1000")
    parser.add_argument("--concurrency", type=int, default=8, help="并发上传协程数，1 至 32")
    args = parser.parse_args()
    asyncio.run(_run(args.batch_size, args.concurrency))


if __name__ == "__main__":
    main()
