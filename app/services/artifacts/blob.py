# -*- coding: utf-8 -*-
"""纯零数据库 S3 私有对象存储引擎：进程级池化 boto3、临时 /tmp 上传暂存、流式 Range 与命名空间隔离。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
import hashlib
import io
from pathlib import Path
import tempfile
import threading
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger

from app.core.settings import ArtifactStorageSettings

DEFAULT_BLOB_NAMESPACE = "artifacts"
STAGING_BLOB_NAMESPACE = "staging"
SANDBOX_BLOB_NAMESPACE = "sandbox_snapshots"
DERIVED_BLOB_NAMESPACE = "derived"
ALLOWED_BLOB_NAMESPACES = frozenset(
    {DEFAULT_BLOB_NAMESPACE, STAGING_BLOB_NAMESPACE, SANDBOX_BLOB_NAMESPACE, DERIVED_BLOB_NAMESPACE}
)

_S3_CLIENT_LOCK = threading.Lock()
_S3_CLIENTS: dict[tuple[int, str, str, str, str, str], Any] = {}

_VERIFIED_ETAG_LOCK = threading.Lock()
_VERIFIED_S3_ETAGS: OrderedDict[tuple[int, str, str, str, int], str] = OrderedDict()
_VERIFIED_S3_ETAGS_MAX = 2048

BlobGcReferenceProvider = Callable[[Any, list[str]], Awaitable[set[str]]]
_BLOB_GC_PROVIDERS: dict[str, BlobGcReferenceProvider] = {}
_BLOB_GC_REGISTRY_FROZEN: bool = False


def freeze_blob_gc_registry() -> None:
    global _BLOB_GC_REGISTRY_FROZEN
    _BLOB_GC_REGISTRY_FROZEN = True


def unfreeze_blob_gc_registry() -> None:
    global _BLOB_GC_REGISTRY_FROZEN
    _BLOB_GC_REGISTRY_FROZEN = False


def is_blob_gc_registry_frozen() -> bool:
    return _BLOB_GC_REGISTRY_FROZEN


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
    if _BLOB_GC_REGISTRY_FROZEN:
        raise RuntimeError("blob gc registry is frozen")
    if namespace not in ALLOWED_BLOB_NAMESPACES or namespace in {
        DEFAULT_BLOB_NAMESPACE,
        STAGING_BLOB_NAMESPACE,
        DERIVED_BLOB_NAMESPACE,
    }:
        raise ValueError(f"不支持注册 GC 引用提供者的命名空间：{namespace}")
    _BLOB_GC_PROVIDERS[namespace] = provider


def unregister_blob_gc_provider(namespace: str) -> None:
    if _BLOB_GC_REGISTRY_FROZEN:
        raise RuntimeError("blob gc registry is frozen")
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


def _build_s3_client(active: ArtifactStorageSettings, *, endpoint_url: str) -> Any:
    if not active.s3_bucket:
        raise ValueError("未配置私有对象存储桶")
    if bool(active.s3_access_key_id) != bool(active.s3_secret_access_key):
        raise ValueError("对象存储访问密钥必须成对配置")
    normalized_endpoint = endpoint_url.strip()
    cache_key = (
        id(boto3.client),
        normalized_endpoint,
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
            "endpoint_url": normalized_endpoint or None,
            "region_name": active.s3_region or None,
            "config": Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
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


def _get_s3_client(settings: ArtifactStorageSettings | None = None):
    active = settings if settings is not None else ArtifactStorageSettings()
    return _build_s3_client(active, endpoint_url=active.s3_endpoint_url or "")


_DEFAULT_GET_S3_CLIENT = _get_s3_client


def _get_presign_s3_client(settings: ArtifactStorageSettings | None = None, *, public_endpoint_url: str):
    active = settings if settings is not None else ArtifactStorageSettings()
    if _get_s3_client is not _DEFAULT_GET_S3_CLIENT:
        return _get_s3_client(active)
    resolved_endpoint = (public_endpoint_url or "").strip() or (active.s3_endpoint_url or "")
    return _build_s3_client(active, endpoint_url=resolved_endpoint)


def ensure_s3_bucket_cors(
    settings: ArtifactStorageSettings | None = None,
    allowed_origins: Sequence[str] = ("*",),
) -> None:
    """幂等配置 S3 存储桶 CORS 规则以支持浏览器直传；外部 S3 无权限或不支持时仅记录告警不阻断启动。"""
    origins = [origin.strip() for origin in allowed_origins if isinstance(origin, str) and origin.strip()]
    if not origins:
        return
    active = settings if settings is not None else ArtifactStorageSettings()
    client = _get_s3_client(active)
    if not hasattr(client, "put_bucket_cors"):
        return
    cors_config = {
        "CORSRules": [
            {
                "AllowedOrigins": origins,
                "AllowedMethods": ["PUT", "GET", "HEAD"],
                "AllowedHeaders": ["*"],
                "ExposeHeaders": ["ETag"],
                "MaxAgeSeconds": 3600,
            }
        ]
    }
    try:
        client.put_bucket_cors(Bucket=active.s3_bucket, CORSConfiguration=cors_config)
    except (ClientError, BotoCoreError, NotImplementedError, AttributeError) as exc:
        logger.warning("配置对象存储桶 CORS 失败（忽略不阻断启动）：bucket={} err={}", active.s3_bucket, type(exc).__name__)


def ensure_s3_bucket(
    settings: ArtifactStorageSettings | None = None,
    *,
    cors_origins: Sequence[str] | None = None,
) -> None:
    """确保目标 S3 存储桶已就绪；若尚未创建则幂等自动创建（适配全新 RustFS 容器首次启动），并按需配置 CORS。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    client = _get_s3_client(active)
    bucket = active.s3_bucket
    bucket_exists = False
    try:
        client.head_bucket(Bucket=bucket)
        bucket_exists = True
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code") or "")
        status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
        if code not in {"404", "NoSuchBucket", "NotFound"} and status != 404:
            raise
    if not bucket_exists:
        create_kwargs: dict[str, Any] = {"Bucket": bucket}
        region = (active.s3_region or "").strip()
        if region and region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
        try:
            client.create_bucket(**create_kwargs)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code") or "")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
    if cors_origins:
        ensure_s3_bucket_cors(active, allowed_origins=cors_origins)


def presign_upload_put(
    key: str,
    *,
    content_type: str,
    expires_in: int,
    public_endpoint_url: str,
    namespace: str = STAGING_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[str, dict[str, str]]:
    """签发 S3 SigV4 put_object 预签名直传 URL 及客户端必传请求头。"""
    if expires_in <= 0:
        raise ValueError("预签名有效期必须大于零")
    active = settings if settings is not None else ArtifactStorageSettings()
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_presign_s3_client(active, public_endpoint_url=public_endpoint_url)
    url = client.generate_presigned_url(
        "put_object",
        Params={
            "Bucket": active.s3_bucket,
            "Key": obj_key,
            "ContentType": content_type,
        },
        ExpiresIn=expires_in,
        HttpMethod="PUT",
    )
    return str(url), {"Content-Type": content_type}


async def head_blob(
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> int:
    """查询对象存储中目标对象的字节大小，不存在时抛出 BlobNotFoundError。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)

    def _head() -> int:
        try:
            resp = client.head_object(Bucket=active.s3_bucket, Key=obj_key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code") or "")
            status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
            if code in {"NoSuchKey", "NotFound", "404"} or status == 404:
                raise BlobNotFoundError("文件不存在") from None
            raise
        return int(resp["ContentLength"])

    return await asyncio.to_thread(_head)


def _create_staging_temp_file(key: str) -> tuple[Path, Any]:
    stream = tempfile.NamedTemporaryFile(
        mode="wb",
        prefix=f"yp-blob-{key}-",
        suffix=".tmp",
        delete=False,
    )
    return Path(stream.name), stream


async def download_blob_to_temp_file(
    key: str,
    *,
    max_bytes: int,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> StagedTempBlob:
    """流式 64 KiB 分块读取 S3 对象至 /tmp 临时文件并同步计算 SHA-256，超限时立即删文件并抛 BlobTooLargeError。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)

    def _download() -> StagedTempBlob:
        try:
            response = client.get_object(Bucket=active.s3_bucket, Key=obj_key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code") or "")
            status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
            if code in {"NoSuchKey", "NotFound", "404"} or status == 404:
                raise BlobNotFoundError("文件不存在") from None
            raise

        body = response["Body"]
        temp_path, stream = _create_staging_temp_file(key)
        total = 0
        digest = hashlib.sha256()
        try:
            while chunk := body.read(64 * 1024):
                total += len(chunk)
                if total > max_bytes:
                    raise BlobTooLargeError(f"单个文件超过 {max_bytes / (1024 * 1024):g} MiB")
                digest.update(chunk)
                stream.write(chunk)
            stream.close()
            return StagedTempBlob(temp_path=temp_path, byte_size=total, sha256=digest.hexdigest())
        except BaseException:
            try:
                stream.close()
            except OSError:
                pass
            temp_path.unlink(missing_ok=True)
            raise
        finally:
            try:
                body.close()
            except Exception:
                pass

    return await asyncio.to_thread(_download)


async def store_blob(
    key: str,
    path: Path,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    client = _get_s3_client(active)
    await asyncio.to_thread(
        client.upload_file,
        str(path),
        active.s3_bucket,
        _object_key(key, namespace=namespace, settings=active),
    )


async def commit_temp_blob(
    temp_path: Path,
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    try:
        await store_blob(key, temp_path, namespace=namespace, settings=active)
    finally:
        await asyncio.to_thread(temp_path.unlink, True)


async def write_bytes_blob(
    key: str,
    data: bytes,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    await asyncio.to_thread(
        client.upload_fileobj,
        io.BytesIO(data),
        active.s3_bucket,
        obj_key,
    )


def _record_verified_etag(cache_key: tuple[int, str, str, str, int], etag: str) -> None:
    if not etag:
        return
    with _VERIFIED_ETAG_LOCK:
        _VERIFIED_S3_ETAGS[cache_key] = etag
        _VERIFIED_S3_ETAGS.move_to_end(cache_key)
        while len(_VERIFIED_S3_ETAGS) > _VERIFIED_S3_ETAGS_MAX:
            _VERIFIED_S3_ETAGS.popitem(last=False)


async def read_blob(
    key: str,
    *,
    max_bytes: int,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> bytes:
    active = settings if settings is not None else ArtifactStorageSettings()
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
    if expected_size is not None and len(content) != expected_size:
        raise BlobIntegrityError("文件完整性校验失败")
    if expected_sha256 is not None:
        if hashlib.sha256(content).hexdigest() != expected_sha256:
            raise BlobIntegrityError("文件完整性校验失败")
        if expected_size is not None:
            _record_verified_etag((id(client), active.s3_bucket, obj_key, expected_sha256, expected_size), etag)
    return content


async def verify_blob_integrity(
    key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    max_bytes: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> str:
    """零大内存堆分配校验 S3 对象大小与 SHA-256（优先 ETag 缓存快路径，未命中时流式分块摘要），返回已核验的远端 ETag。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    check_storage_key(key)
    if max_bytes is not None and expected_size > max_bytes:
        raise BlobTooLargeError("文件超过读取限制")

    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    cache_key = (id(client), active.s3_bucket, obj_key, expected_sha256, expected_size)
    with _VERIFIED_ETAG_LOCK:
        cached_etag = _VERIFIED_S3_ETAGS.get(cache_key)
        if cached_etag is not None:
            _VERIFIED_S3_ETAGS.move_to_end(cache_key)

    def _verify_s3() -> str:
        if cached_etag and hasattr(client, "head_object"):
            try:
                head = client.head_object(Bucket=active.s3_bucket, Key=obj_key)
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code in {"NoSuchKey", "NotFound", "404"}:
                    raise BlobNotFoundError("文件不存在") from None
                raise
            if int(head.get("ContentLength", -1)) == expected_size and str(head.get("ETag") or "") == cached_etag:
                return cached_etag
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
        return etag

    return await asyncio.to_thread(_verify_s3)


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
    verified_etag = ""
    if expected_sha256 is not None and expected_size is not None:
        verified_etag = await verify_blob_integrity(
            key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_bytes=max_bytes,
            namespace=namespace,
            settings=active,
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
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in {"NoSuchKey", "NotFound", "404"}:
                raise BlobNotFoundError("文件不存在") from None
            raise
        body = response["Body"]
        resp_etag = str(response.get("ETag") or "")
        if verified_etag and resp_etag and resp_etag != verified_etag:
            try:
                body.close()
            except Exception:
                pass
            raise BlobIntegrityError("正式对象在读取期间发生篡改")
        content_length = int(response.get("ContentLength", total_size))
        return body, content_length

    body, reported_len = await asyncio.to_thread(_open_s3_body)
    if total_size < 0 and reported_len >= 0:
        total_size = reported_len
        if not is_partial:
            end = max(0, total_size - 1)

    async def _s3_chunks() -> AsyncIterator[bytes]:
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
    key: str,
    *,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
    obj_key = _object_key(key, namespace=namespace, settings=active)
    client = _get_s3_client(active)
    await asyncio.to_thread(client.delete_object, Bucket=active.s3_bucket, Key=obj_key)
    with _VERIFIED_ETAG_LOCK:
        stale = [k for k in _VERIFIED_S3_ETAGS if k[1] == active.s3_bucket and k[2] == obj_key]
        for k in stale:
            _VERIFIED_S3_ETAGS.pop(k, None)


async def old_blob_batches(
    *,
    before: datetime,
    batch_size: int,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: ArtifactStorageSettings | None = None,
) -> AsyncIterator[list[str]]:
    active = settings if settings is not None else ArtifactStorageSettings()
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


def _derived_s3_key(sha256_hex: str, suffix: str, settings: ArtifactStorageSettings | None = None) -> str:
    sha, sfx = _check_derived_parts(sha256_hex, suffix)
    return f"{_namespace_s3_prefix(DERIVED_BLOB_NAMESPACE, settings)}{sha[:2]}/{sha[2:4]}/{sha}.{sfx}"


async def read_derived_bytes(
    sha256_hex: str,
    suffix: str,
    *,
    max_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> bytes | None:
    active = settings if settings is not None else ArtifactStorageSettings()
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
    sha256_hex: str,
    suffix: str,
    data: bytes,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> None:
    active = settings if settings is not None else ArtifactStorageSettings()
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
            )
        except (ClientError, BotoCoreError, AssertionError, TypeError) as exc:
            logger.debug("写入远端派生缓存跳过：{}", type(exc).__name__)

    await asyncio.to_thread(_put)
