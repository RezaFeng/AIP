# -*- coding: utf-8 -*-
"""纯零数据库私有对象存储引擎：本地非阻塞原子 I/O、进程级池化 S3、流式 Range 与命名空间隔离。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
import hashlib
import os
from pathlib import Path
import stat
import threading
import time
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger

from app.core.settings import ArtifactStorageSettings, BASE_DIR

DEFAULT_BLOB_NAMESPACE = "artifacts"
SANDBOX_BLOB_NAMESPACE = "sandbox_snapshots"
DERIVED_BLOB_NAMESPACE = "derived"
ALLOWED_BLOB_NAMESPACES = frozenset({DEFAULT_BLOB_NAMESPACE, SANDBOX_BLOB_NAMESPACE, DERIVED_BLOB_NAMESPACE})

_S3_CLIENT_LOCK = threading.Lock()
_S3_CLIENTS: dict[tuple[int, str, str, str, str, str], Any] = {}

_VERIFIED_ETAG_LOCK = threading.Lock()
_VERIFIED_S3_ETAGS: OrderedDict[tuple[int, str, str, str, int], str] = OrderedDict()
_VERIFIED_S3_ETAGS_MAX = 2048

BlobGcReferenceProvider = Callable[[Any, list[str]], Awaitable[set[str]]]
_BLOB_GC_PROVIDERS: dict[str, BlobGcReferenceProvider] = {}


class BlobError(RuntimeError):
    """底层对象存储读写或完整性错误基类。"""


class BlobNotFoundError(BlobError, FileNotFoundError):
    """目标私有存储对象不存在或已被移除。"""


class BlobTooLargeError(BlobError, ValueError):
    """对象字节数超过允许的读取或写入上限。"""


class BlobIntegrityError(BlobError, ValueError):
    """对象实际大小或 SHA-256 摘要与记录不符。"""


@dataclass(frozen=True, slots=True)
class StagedTempBlob:
    temp_path: Path
    byte_size: int
    sha256: str


@dataclass(slots=True)
class BlobStreamHandle:
    total_size: int
    range_start: int
    range_end: int
    is_partial: bool
    chunks: AsyncIterator[bytes]


def register_blob_gc_provider(namespace: str, provider: BlobGcReferenceProvider) -> None:
    if namespace not in ALLOWED_BLOB_NAMESPACES or namespace in {DEFAULT_BLOB_NAMESPACE, DERIVED_BLOB_NAMESPACE}:
        raise ValueError(f"不支持注册 GC 引用提供者的命名空间：{namespace}")
    _BLOB_GC_PROVIDERS[namespace] = provider


def unregister_blob_gc_provider(namespace: str) -> None:
    _BLOB_GC_PROVIDERS.pop(namespace, None)


def iter_blob_gc_providers() -> tuple[tuple[str, BlobGcReferenceProvider], ...]:
    return tuple(_BLOB_GC_PROVIDERS.items())


def clear_s3_client_cache() -> None:
    with _S3_CLIENT_LOCK:
        _S3_CLIENTS.clear()
    with _VERIFIED_ETAG_LOCK:
        _VERIFIED_S3_ETAGS.clear()


def check_storage_key(key: str) -> None:
    if len(key) != 32 or any(char not in "0123456789abcdef" for char in key):
        raise ValueError("无效的文件存储键")


def _check_namespace(namespace: str) -> str:
    if namespace not in ALLOWED_BLOB_NAMESPACES:
        raise ValueError(f"无效的存储命名空间：{namespace}")
    return namespace


def using_s3(settings: ArtifactStorageSettings | None = None) -> bool:
    backend = (settings if settings is not None else ArtifactStorageSettings()).storage_backend
    if backend not in {"local", "s3"}:
        raise ValueError("文件存储后端无效")
    return backend == "s3"


def artifact_root(settings: ArtifactStorageSettings | None = None) -> Path:
    configured = Path((settings if settings is not None else ArtifactStorageSettings()).storage_dir).expanduser()
    root = configured if configured.is_absolute() else BASE_DIR / configured
    if root.is_symlink() or root.parent.is_symlink():
        raise ValueError("文件存储目录不能是符号链接")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or stat.S_IMODE(root.stat().st_mode) & 0o077:
        raise ValueError("文件存储目录必须仅供服务进程访问")
    return root


def namespace_local_dir(root: Path, namespace: str = DEFAULT_BLOB_NAMESPACE) -> Path:
    ns = _check_namespace(namespace)
    if ns == DEFAULT_BLOB_NAMESPACE:
        return root
    sub = root / ns
    if sub.is_symlink():
        raise ValueError("文件存储子目录不能是符号链接")
    return sub


def storage_path(root: Path, key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE) -> Path:
    check_storage_key(key)
    return namespace_local_dir(root, namespace) / key


def _s3_base_prefix(settings: ArtifactStorageSettings | None = None) -> str:
    prefix = (settings if settings is not None else ArtifactStorageSettings()).s3_prefix
    if not prefix or not prefix.endswith("/") or prefix.startswith("/") or ".." in prefix.split("/"):
        raise ValueError("对象存储前缀无效")
    return prefix


def _namespace_s3_prefix(namespace: str, settings: ArtifactStorageSettings | None = None) -> str:
    ns = _check_namespace(namespace)
    base = _s3_base_prefix(settings)
    if ns == DEFAULT_BLOB_NAMESPACE:
        return base
    return f"{base}{ns}/"


def _object_key(key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: ArtifactStorageSettings | None = None) -> str:
    check_storage_key(key)
    return _namespace_s3_prefix(namespace, settings) + key


def _get_s3_client(settings: ArtifactStorageSettings | None = None):
    active = settings if settings is not None else ArtifactStorageSettings()
    if not active.s3_bucket:
        raise ValueError("未配置私有对象存储桶")
    if bool(active.s3_access_key_id) != bool(active.s3_secret_access_key):
        raise ValueError("对象存储访问密钥必须成对配置")
    cache_key = (
        id(boto3.client),
        active.s3_endpoint_url or "",
        active.s3_region or "",
        active.s3_bucket,
        active.s3_access_key_id or "",
        active.s3_secret_access_key or "",
    )
    with _S3_CLIENT_LOCK:
        cached = _S3_CLIENTS.get(cache_key)
        if cached is not None:
            return cached
        options: dict[str, Any] = {
            "endpoint_url": active.s3_endpoint_url or None,
            "region_name": active.s3_region or None,
            "config": Config(
                connect_timeout=5,
                read_timeout=30,
                max_pool_connections=32,
                retries={
                    "max_attempts": 3,
                    "mode": "adaptive",
                },
            ),
        }
        if active.s3_access_key_id:
            options["aws_access_key_id"] = active.s3_access_key_id
            options["aws_secret_access_key"] = active.s3_secret_access_key
        client = boto3.client("s3", **options)
        _S3_CLIENTS[cache_key] = client
        return client


def _open_local_readonly_fd(path: Path) -> int:
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        raise BlobNotFoundError("文件不存在") from None
    except OSError as exc:
        raise BlobNotFoundError("文件不可读取") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            os.close(fd)
            raise BlobNotFoundError("文件不存在")
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    return fd


def _create_temp_fd(path: Path) -> int:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)


async def stage_temp_stream(
    root: Path,
    chunks: AsyncIterator[bytes],
    *,
    max_bytes: int,
    temp_key: str | None = None,
) -> StagedTempBlob:
    key = temp_key or uuid4().hex
    check_storage_key(key)
    temp_path = root / f".{key}.tmp"
    total = 0
    digest = hashlib.sha256()
    fd = await asyncio.to_thread(_create_temp_fd, temp_path)
    stream = os.fdopen(fd, "wb")
    try:
        async for chunk in chunks:
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes:
                raise BlobTooLargeError(f"单个文件超过 {max_bytes / (1024 * 1024):g} MiB")
            digest.update(chunk)
            await asyncio.to_thread(stream.write, chunk)
        await asyncio.to_thread(stream.close)
        return StagedTempBlob(temp_path=temp_path, byte_size=total, sha256=digest.hexdigest())
    except BaseException:
        try:
            await asyncio.to_thread(stream.close)
        except OSError:
            pass
        await asyncio.to_thread(temp_path.unlink, True)
        raise


async def store_blob(
    root: Path,
    key: str,
    path: Path,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        return
    client = _get_s3_client(active)
    await asyncio.to_thread(
        client.upload_file,
        str(path),
        active.s3_bucket,
        _object_key(key, namespace=namespace, settings=active),
        ExtraArgs={
            "ServerSideEncryption": "AES256",
        },
    )


async def commit_temp_blob(
    root: Path,
    temp_path: Path,
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> Path:
    active = settings if settings is not None else ArtifactStorageSettings()
    final = storage_path(root, key, namespace=namespace)
    if using_s3(active):
        await store_blob(root, key, temp_path, namespace=namespace, settings=active)
        await asyncio.to_thread(temp_path.unlink, True)
        return final

    def _replace() -> None:
        final.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.replace(temp_path, final)

    await asyncio.to_thread(_replace)
    return final


async def write_bytes_blob(
    root: Path,
    key: str,
    data: bytes,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> Path:
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    target_dir = namespace_local_dir(root, namespace)
    tmp_path = target_dir / f".{key}.tmp"

    def _write_tmp() -> None:
        target_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)

    await asyncio.to_thread(_write_tmp)
    if using_s3(active):
        try:
            await store_blob(root, key, tmp_path, namespace=namespace, settings=active)
        finally:
            await asyncio.to_thread(tmp_path.unlink, True)
        return storage_path(root, key, namespace=namespace)
    final = storage_path(root, key, namespace=namespace)
    await asyncio.to_thread(os.replace, tmp_path, final)
    return final


def _read_local_sync(path: Path, max_bytes: int) -> bytes:
    fd = _open_local_readonly_fd(path)
    with os.fdopen(fd, "rb") as stream:
        content = stream.read(max_bytes + 1)
    if len(content) > max_bytes:
        raise BlobTooLargeError("文件超过读取限制")
    return content


def _record_verified_etag(cache_key: tuple[int, str, str, str, int], etag: str) -> None:
    if not etag:
        return
    with _VERIFIED_ETAG_LOCK:
        _VERIFIED_S3_ETAGS[cache_key] = etag
        _VERIFIED_S3_ETAGS.move_to_end(cache_key)
        while len(_VERIFIED_S3_ETAGS) > _VERIFIED_S3_ETAGS_MAX:
            _VERIFIED_S3_ETAGS.popitem(last=False)


async def read_blob(
    root: Path,
    key: str,
    *,
    max_bytes: int,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> bytes:
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    if not using_s3(active):
        content = await asyncio.to_thread(_read_local_sync, storage_path(root, key, namespace=namespace), max_bytes)
    else:
        obj_key = _object_key(key, namespace=namespace, settings=active)
        client = _get_s3_client(active)

        def _fetch() -> tuple[bytes, str]:
            try:
                response = client.get_object(Bucket=active.s3_bucket, Key=obj_key)
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code in {"NoSuchKey", "NotFound", "404"}:
                    raise BlobNotFoundError("文件不存在") from None
                raise
            etag = str(response.get("ETag") or "")
            body = response["Body"]
            try:
                return body.read(max_bytes + 1), etag
            finally:
                body.close()

        content, etag = await asyncio.to_thread(_fetch)
        if len(content) > max_bytes:
            raise BlobTooLargeError("文件超过读取限制")
        if expected_sha256 is not None and expected_size is not None and len(content) == expected_size:
            if hashlib.sha256(content).hexdigest() == expected_sha256:
                _record_verified_etag((id(boto3.client), active.s3_bucket, obj_key, expected_sha256, expected_size), etag)
                return content
            raise BlobIntegrityError("文件完整性校验失败")

    if expected_size is not None and len(content) != expected_size:
        raise BlobIntegrityError("文件完整性校验失败")
    if expected_sha256 is not None and hashlib.sha256(content).hexdigest() != expected_sha256:
        raise BlobIntegrityError("文件完整性校验失败")
    return content


def _verify_local_integrity_sync(path: Path, expected_sha256: str, expected_size: int) -> None:
    fd = _open_local_readonly_fd(path)
    with os.fdopen(fd, "rb") as stream:
        st = os.fstat(stream.fileno())
        if st.st_size != expected_size:
            raise BlobIntegrityError("文件完整性校验失败")
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != expected_sha256:
            raise BlobIntegrityError("文件完整性校验失败")


async def verify_blob_integrity(
    root: Path,
    key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    max_bytes: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    """零大内存堆分配校验文件大小与 SHA-256（本地使用 C 级 file_digest，S3 优先 ETag 缓存快路径）。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    if max_bytes is not None and expected_size > max_bytes:
        raise BlobTooLargeError("文件超过读取限制")
    if not using_s3(active):
        await asyncio.to_thread(_verify_local_integrity_sync, storage_path(root, key, namespace=namespace), expected_sha256, expected_size)
        return

    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    cache_key = (id(boto3.client), active.s3_bucket, obj_key, expected_sha256, expected_size)
    with _VERIFIED_ETAG_LOCK:
        cached_etag = _VERIFIED_S3_ETAGS.get(cache_key)
        if cached_etag is not None:
            _VERIFIED_S3_ETAGS.move_to_end(cache_key)

    def _verify_s3() -> None:
        if cached_etag and hasattr(client, "head_object"):
            try:
                head = client.head_object(Bucket=active.s3_bucket, Key=obj_key)
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code in {"NoSuchKey", "NotFound", "404"}:
                    raise BlobNotFoundError("文件不存在") from None
                raise
            if int(head.get("ContentLength", -1)) == expected_size and str(head.get("ETag") or "") == cached_etag:
                return
        try:
            response = client.get_object(Bucket=active.s3_bucket, Key=obj_key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in {"NoSuchKey", "NotFound", "404"}:
                raise BlobNotFoundError("文件不存在") from None
            raise
        etag = str(response.get("ETag") or "")
        body = response["Body"]
        digest = hashlib.sha256()
        total = 0
        limit = expected_size if max_bytes is None else min(expected_size, max_bytes)
        try:
            while chunk := body.read(256 * 1024):
                total += len(chunk)
                if total > limit:
                    raise BlobIntegrityError("文件完整性校验失败")
                digest.update(chunk)
        finally:
            body.close()
        if total != expected_size or digest.hexdigest() != expected_sha256:
            raise BlobIntegrityError("文件完整性校验失败")
        _record_verified_etag(cache_key, etag)

    await asyncio.to_thread(_verify_s3)


def _normalize_range(total_size: int, byte_range: tuple[int, int] | None) -> tuple[int, int, bool]:
    if byte_range is None:
        return 0, max(0, total_size - 1), False
    start, end = byte_range
    if total_size <= 0 or start < 0 or start >= total_size:
        raise ValueError("请求字节区间超出文件范围")
    clamped_end = min(end, total_size - 1)
    if clamped_end < start:
        raise ValueError("请求字节区间无效")
    return start, clamped_end, True


async def open_blob_stream(
    root: Path,
    key: str,
    *,
    byte_range: tuple[int, int] | None = None,
    chunk_size: int = 256 * 1024,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    max_bytes: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> BlobStreamHandle:
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    if expected_sha256 is not None and expected_size is not None:
        await verify_blob_integrity(
            root,
            key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_bytes=max_bytes,
            namespace=namespace,
            settings=active,
        )

    if not using_s3(active):
        path = storage_path(root, key, namespace=namespace)
        fd = await asyncio.to_thread(_open_local_readonly_fd, path)
        st = await asyncio.to_thread(os.fstat, fd)
        total_size = st.st_size
        if max_bytes is not None and total_size > max_bytes:
            await asyncio.to_thread(os.close, fd)
            raise BlobTooLargeError("文件超过读取限制")
        try:
            start, end, is_partial = _normalize_range(total_size, byte_range)
        except BaseException:
            await asyncio.to_thread(os.close, fd)
            raise
        remaining = (end - start + 1) if total_size > 0 else 0

        async def _local_chunks() -> AsyncIterator[bytes]:
            nonlocal remaining
            stream = os.fdopen(fd, "rb")
            try:
                if start > 0:
                    await asyncio.to_thread(stream.seek, start)
                while remaining > 0:
                    to_read = min(chunk_size, remaining)
                    data = await asyncio.to_thread(stream.read, to_read)
                    if not data:
                        break
                    remaining -= len(data)
                    yield data
            finally:
                await asyncio.to_thread(stream.close)

        return BlobStreamHandle(
            total_size=total_size,
            range_start=start,
            range_end=end,
            is_partial=is_partial,
            chunks=_local_chunks(),
        )

    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    total_size = expected_size if expected_size is not None else -1
    if total_size < 0 and hasattr(client, "head_object"):
        def _head_size() -> int:
            try:
                head = client.head_object(Bucket=active.s3_bucket, Key=obj_key)
                return int(head.get("ContentLength", -1))
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code in {"NoSuchKey", "NotFound", "404"}:
                    raise BlobNotFoundError("文件不存在") from None
                raise

        total_size = await asyncio.to_thread(_head_size)

    if total_size >= 0:
        if max_bytes is not None and total_size > max_bytes:
            raise BlobTooLargeError("文件超过读取限制")
        start, end, is_partial = _normalize_range(total_size, byte_range)
    else:
        start, end, is_partial = (0, 0, False) if byte_range is None else (byte_range[0], byte_range[1], True)

    def _open_s3_body():
        kwargs: dict[str, Any] = {"Bucket": active.s3_bucket, "Key": obj_key}
        if is_partial:
            kwargs["Range"] = f"bytes={start}-{end}"
        try:
            response = client.get_object(**kwargs)
        except TypeError:
            # 兼容不接受 Range 参数的简单测试桩
            response = client.get_object(Bucket=active.s3_bucket, Key=obj_key)
            body = response["Body"]
            raw = body.read()
            body.close()
            sliced = raw[start : end + 1] if is_partial else raw
            return None, sliced, len(raw)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in {"NoSuchKey", "NotFound", "404"}:
                raise BlobNotFoundError("文件不存在") from None
            raise
        body = response["Body"]
        content_length = int(response.get("ContentLength", total_size))
        return body, None, content_length

    body, fallback_bytes, reported_len = await asyncio.to_thread(_open_s3_body)
    if total_size < 0 and reported_len >= 0:
        total_size = reported_len
        if not is_partial:
            end = max(0, total_size - 1)

    async def _s3_chunks() -> AsyncIterator[bytes]:
        if fallback_bytes is not None:
            for offset in range(0, len(fallback_bytes), chunk_size):
                yield fallback_bytes[offset : offset + chunk_size]
            return
        assert body is not None
        try:
            while chunk := await asyncio.to_thread(body.read, chunk_size):
                yield chunk
        finally:
            await asyncio.to_thread(body.close)

    return BlobStreamHandle(
        total_size=total_size,
        range_start=start,
        range_end=end,
        is_partial=is_partial,
        chunks=_s3_chunks(),
    )


async def delete_blob(
    root: Path,
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    if not using_s3(active):
        path = storage_path(root, key, namespace=namespace)
        await asyncio.to_thread(path.unlink, True)
        return
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    await asyncio.to_thread(client.delete_object, Bucket=active.s3_bucket, Key=obj_key)
    with _VERIFIED_ETAG_LOCK:
        stale = [k for k in _VERIFIED_S3_ETAGS if k[1] == active.s3_bucket and k[2] == obj_key]
        for k in stale:
            _VERIFIED_S3_ETAGS.pop(k, None)


def _scan_old_local_sync(target_dir: Path, cutoff_ts: float) -> list[Path]:
    if not target_dir.is_dir():
        return []
    found: list[Path] = []
    with os.scandir(target_dir) as entries:
        for entry in entries:
            try:
                if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                    continue
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if st.st_mtime > cutoff_ts:
                continue
            name = entry.name
            is_key = len(name) == 32 and all(char in "0123456789abcdef" for char in name)
            is_tmp = len(name) == 37 and name.startswith(".") and name.endswith(".tmp") and all(char in "0123456789abcdef" for char in name[1:-4])
            if is_key or is_tmp:
                found.append(Path(entry.path))
    return found


async def list_old_local_blobs(
    root: Path,
    *,
    cutoff_ts: float,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
) -> list[Path]:
    target_dir = namespace_local_dir(root, namespace)
    return await asyncio.to_thread(_scan_old_local_sync, target_dir, cutoff_ts)


async def old_blob_batches(
    *,
    before: datetime,
    batch_size: int,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> AsyncIterator[list[str]]:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        return
    prefix = _namespace_s3_prefix(namespace, active)
    client = _get_s3_client(active)
    token = None
    while True:
        options: dict[str, Any] = {
            "Bucket": active.s3_bucket,
            "Prefix": prefix,
            "MaxKeys": batch_size,
        }
        if token is not None:
            options["ContinuationToken"] = token
        response = await asyncio.to_thread(client.list_objects_v2, **options)
        keys: list[str] = []
        for item in response.get("Contents", []):
            full_key = item["Key"]
            if not full_key.startswith(prefix) or item["LastModified"].timestamp() >= before.timestamp():
                continue
            key = full_key[len(prefix) :]
            if "/" not in key and len(key) == 32 and all(char in "0123456789abcdef" for char in key):
                keys.append(key)
        yield keys
        if not response.get("IsTruncated"):
            return
        token = response.get("NextContinuationToken")
        if not token:
            raise RuntimeError("对象存储分页缺少继续标记")


def _check_derived_parts(sha256_hex: str, suffix: str) -> tuple[str, str]:
    if len(sha256_hex) != 64 or any(c not in "0123456789abcdef" for c in sha256_hex):
        raise ValueError("无效的派生缓存摘要")
    if not suffix or "/" in suffix or "\\" in suffix or ".." in suffix or "\x00" in suffix:
        raise ValueError("无效的派生缓存后缀")
    return sha256_hex, suffix


def _derived_local_path(root: Path, sha256_hex: str, suffix: str) -> Path:
    sha, sfx = _check_derived_parts(sha256_hex, suffix)
    return namespace_local_dir(root, DERIVED_BLOB_NAMESPACE) / sha[:2] / sha[2:4] / f"{sha}.{sfx}"


def _derived_s3_key(sha256_hex: str, suffix: str, settings: ArtifactStorageSettings | None = None) -> str:
    sha, sfx = _check_derived_parts(sha256_hex, suffix)
    return f"{_namespace_s3_prefix(DERIVED_BLOB_NAMESPACE, settings)}{sha[:2]}/{sha[2:4]}/{sha}.{sfx}"


async def read_derived_bytes(
    root: Path,
    sha256_hex: str,
    suffix: str,
    *,
    max_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> bytes | None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        path = _derived_local_path(root, sha256_hex, suffix)
        try:
            return await asyncio.to_thread(_read_local_sync, path, max_bytes)
        except (BlobNotFoundError, BlobTooLargeError, OSError):
            return None
    obj_key = _derived_s3_key(sha256_hex, suffix, active)
    client = _get_s3_client(active)

    def _fetch() -> bytes | None:
        try:
            response = client.get_object(Bucket=active.s3_bucket, Key=obj_key)
        except (ClientError, BotoCoreError, AssertionError):
            return None
        body = response["Body"]
        try:
            data = body.read(max_bytes + 1)
            return None if len(data) > max_bytes else data
        finally:
            body.close()

    return await asyncio.to_thread(_fetch)


async def write_derived_bytes(
    root: Path,
    sha256_hex: str,
    suffix: str,
    data: bytes,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    if not using_s3(active):
        path = _derived_local_path(root, sha256_hex, suffix)
        tmp = path.parent / f".{uuid4().hex}.tmp"

        def _write() -> None:
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                os.replace(tmp, path)
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise

        try:
            await asyncio.to_thread(_write)
        except OSError as exc:
            logger.debug("写入本地派生缓存跳过：{}", type(exc).__name__)
        return

    obj_key = _derived_s3_key(sha256_hex, suffix, active)
    client = _get_s3_client(active)
    if not hasattr(client, "put_object"):
        return

    def _put() -> None:
        try:
            client.put_object(
                Bucket=active.s3_bucket,
                Key=obj_key,
                Body=data,
                ServerSideEncryption="AES256",
            )
        except (ClientError, BotoCoreError, AssertionError, TypeError) as exc:
            logger.debug("写入远端派生缓存跳过：{}", type(exc).__name__)

    await asyncio.to_thread(_put)


def _prune_derived_sync(derived_dir: Path, max_age_seconds: int, max_total_bytes: int) -> int:
    if not derived_dir.is_dir():
        return 0
    now = time.time()
    cutoff = now - max_age_seconds
    entries: list[tuple[float, int, Path]] = []
    removed = 0
    for dirpath, _dirnames, filenames in os.walk(derived_dir):
        for fname in filenames:
            path = Path(dirpath) / fname
            try:
                st = path.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            if st.st_mtime < cutoff:
                try:
                    path.unlink(missing_ok=True)
                    removed += 1
                except OSError:
                    pass
            else:
                entries.append((st.st_mtime, st.st_size, path))
    total_bytes = sum(size for _, size, _ in entries)
    if total_bytes > max_total_bytes:
        entries.sort(key=lambda item: item[0])
        for _mtime, size, path in entries:
            if total_bytes <= max_total_bytes:
                break
            try:
                path.unlink(missing_ok=True)
                total_bytes -= size
                removed += 1
            except OSError:
                pass
    return removed


async def prune_local_derived_cache(
    root: Path,
    *,
    max_age_seconds: int = 7 * 86400,
    max_total_bytes: int = 512 * 1024 * 1024,
) -> int:
    derived_dir = namespace_local_dir(root, DERIVED_BLOB_NAMESPACE)
    return await asyncio.to_thread(_prune_derived_sync, derived_dir, max_age_seconds, max_total_bytes)
