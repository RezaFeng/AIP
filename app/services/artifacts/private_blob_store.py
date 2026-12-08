import asyncio
import os
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path

import boto3
from botocore.config import Config

from app.core.settings import ArtifactStorageSettings


def _check_key(key: str) -> None:
    if len(key) != 32 or any(char not in "0123456789abcdef" for char in key):
        raise ValueError("文件存储键无效")


def _object_key(key: str, settings: ArtifactStorageSettings | None = None) -> str:
    _check_key(key)
    prefix = (settings if settings is not None else ArtifactStorageSettings()).s3_prefix
    if not prefix or not prefix.endswith("/") or prefix.startswith("/") or ".." in prefix.split("/"):
        raise ValueError("对象存储前缀无效")
    return prefix + key


def using_s3(settings: ArtifactStorageSettings | None = None) -> bool:
    backend = (settings if settings is not None else ArtifactStorageSettings()).storage_backend
    if backend not in {"local", "s3"}:
        raise ValueError("文件存储后端无效")
    return backend == "s3"


def _client(settings: ArtifactStorageSettings | None = None):
    active = settings if settings is not None else ArtifactStorageSettings()
    if not active.s3_bucket:
        raise ValueError("未配置私有对象存储桶")
    if bool(active.s3_access_key_id) != bool(active.s3_secret_access_key):
        raise ValueError("对象存储访问密钥必须成对配置")
    options = {
        "endpoint_url": active.s3_endpoint_url or None,
        "region_name": active.s3_region or None,
        "config": Config(
            connect_timeout=5,
            read_timeout=30,
            retries={
                "max_attempts": 1,
            },
        ),
    }
    if active.s3_access_key_id:
        options["aws_access_key_id"] = active.s3_access_key_id
        options["aws_secret_access_key"] = active.s3_secret_access_key
    return boto3.client("s3", **options)


async def store_blob(root: Path, key: str, path: Path, *, settings: ArtifactStorageSettings | None = None) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        return
    await asyncio.to_thread(
        _client(active).upload_file,
        str(path),
        active.s3_bucket,
        _object_key(key, active),
        ExtraArgs={
            "ServerSideEncryption": "AES256",
        },
    )


async def write_bytes_blob(root: Path, key: str, data: bytes, *, settings: ArtifactStorageSettings | None = None) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    _check_key(key)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp_path = root / f".{key}.tmp"
    descriptor = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(data)
    if using_s3(active):
        try:
            await store_blob(root, key, tmp_path, settings=active)
        finally:
            tmp_path.unlink(missing_ok=True)
    else:
        os.replace(tmp_path, root / key)


async def read_blob(root: Path, key: str, *, max_bytes: int, settings: ArtifactStorageSettings | None = None) -> bytes:
    active = settings if settings is not None else ArtifactStorageSettings()
    _check_key(key)
    if not using_s3(active):
        path = root / key
        if path.is_symlink() or not path.is_file():
            raise FileNotFoundError("文件不存在")
        with path.open("rb") as stream:
            content = stream.read(max_bytes + 1)
    else:
        def fetch() -> bytes:
            response = _client(active).get_object(Bucket=active.s3_bucket, Key=_object_key(key, active))
            body = response["Body"]
            try:
                return body.read(max_bytes + 1)
            finally:
                body.close()

        content = await asyncio.to_thread(fetch)
    if len(content) > max_bytes:
        raise ValueError("文件超过读取限制")
    return content


async def delete_blob(root: Path, key: str, *, settings: ArtifactStorageSettings | None = None) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    _check_key(key)
    if not using_s3(active):
        (root / key).unlink(missing_ok=True)
        return
    await asyncio.to_thread(_client(active).delete_object, Bucket=active.s3_bucket, Key=_object_key(key, active))


async def old_blob_batches(
    *,
    before: datetime,
    batch_size: int,
    settings: ArtifactStorageSettings | None = None,
) -> AsyncIterator[list[str]]:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        return
    prefix = _object_key("0" * 32, active)[:-32]
    token = None
    while True:
        options = {
            "Bucket": active.s3_bucket,
            "Prefix": prefix,
            "MaxKeys": batch_size,
        }
        if token is not None:
            options["ContinuationToken"] = token
        response = await asyncio.to_thread(_client(active).list_objects_v2, **options)
        keys = []
        for item in response.get("Contents", []):
            if not item["Key"].startswith(prefix) or item["LastModified"].timestamp() >= before.timestamp():
                continue
            key = item["Key"][len(prefix) :]
            if len(key) == 32 and all(char in "0123456789abcdef" for char in key):
                keys.append(key)
        yield keys
        if not response.get("IsTruncated"):
            return
        token = response.get("NextContinuationToken")
        if not token:
            raise RuntimeError("对象存储分页缺少继续标记")
