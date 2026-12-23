# -*- coding: utf-8 -*-
"""纯零数据库 S3 私有对象存储引擎：池化 boto3、临时 /tmp 暂存、单次流式校验与命名空间隔离。"""

from __future__ import annotations
import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import suppress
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
from app.core.registry import PluginRegistry
from app.core.settings import ArtifactStorageSettings as _Cfg

DEFAULT_BLOB_NAMESPACE, STAGING_BLOB_NAMESPACE, SANDBOX_BLOB_NAMESPACE = "artifacts", "staging", "sandbox_snapshots"
ALLOWED_BLOB_NAMESPACES = frozenset({DEFAULT_BLOB_NAMESPACE, STAGING_BLOB_NAMESPACE, SANDBOX_BLOB_NAMESPACE})
_STREAM_CHUNK_BYTES, _VERIFIED_S3_ETAGS_MAX, _HEX_CHARS = 256 * 1024, 2048, frozenset("0123456789abcdef")
_S3_CLIENT_LOCK, _VERIFIED_ETAG_LOCK = threading.Lock(), threading.Lock()
_S3_CLIENTS: dict[tuple[int, str, str, str, str, str], Any] = {}
_VERIFIED_S3_ETAGS: OrderedDict[tuple[int, str, str, str, int], str] = OrderedDict()
BlobGcReferenceProvider = Callable[[Any, list[str]], Awaitable[set[str]]]
_BLOB_GC_PROVIDERS: PluginRegistry[str, BlobGcReferenceProvider] = PluginRegistry("artifacts.blob.gc_providers")


class BlobError(RuntimeError): ...


class BlobNotFoundError(BlobError, FileNotFoundError): ...


class BlobTooLargeError(BlobError, ValueError): ...


class BlobIntegrityError(BlobError, ValueError): ...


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


def _req(cond: bool, msg: str, err: type[Exception] = ValueError) -> None:
    if not cond:
        raise err(msg)


def register_blob_gc_provider(namespace: str, provider: BlobGcReferenceProvider) -> None:
    _req(namespace in ALLOWED_BLOB_NAMESPACES - {DEFAULT_BLOB_NAMESPACE, STAGING_BLOB_NAMESPACE}, f"不支持注册 GC 引用提供者的命名空间：{namespace}")
    _BLOB_GC_PROVIDERS.register(namespace, provider)


unregister_blob_gc_provider, iter_blob_gc_providers = _BLOB_GC_PROVIDERS.unregister, _BLOB_GC_PROVIDERS.items


def clear_s3_client_cache() -> None:
    with _S3_CLIENT_LOCK, _VERIFIED_ETAG_LOCK:
        _S3_CLIENTS.clear()
        _VERIFIED_S3_ETAGS.clear()


def _cfg(settings: _Cfg | None) -> _Cfg:
    return settings if settings is not None else _Cfg()


def _namespace_s3_prefix(namespace: str, settings: _Cfg | None = None) -> str:
    _req(namespace in ALLOWED_BLOB_NAMESPACES, f"无效的存储命名空间：{namespace}")
    _req(bool(p := _cfg(settings).s3_prefix) and p.endswith("/") and not p.startswith("/") and ".." not in p.split("/"), "对象存储前缀无效")
    return p if namespace == DEFAULT_BLOB_NAMESPACE else f"{p}{namespace}/"


def _resolve(key: str, namespace: str, settings: _Cfg | None) -> tuple[_Cfg, Any, str]:
    _req(len(key) == 32 and all(c in _HEX_CHARS for c in key), "无效的文件存储键")
    active = _cfg(settings)
    return active, _get_s3_client(active), _namespace_s3_prefix(namespace, active) + key


def _is_not_found(exc: ClientError, *, extra_codes: tuple[str, ...] = ()) -> bool:
    code = str(exc.response.get("Error", {}).get("Code") or "")
    return code in {"NoSuchKey", "NotFound", "404", *extra_codes} or int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0) == 404


def _build_s3_client(active: _Cfg, *, endpoint_url: str) -> Any:
    _req(bool(active.s3_bucket), "未配置私有对象存储桶")
    _req(bool(active.s3_access_key_id) == bool(active.s3_secret_access_key), "对象存储访问密钥必须成对配置")
    ep = endpoint_url.strip()
    ck = (id(boto3.client), ep, active.s3_region or "", active.s3_bucket, active.s3_access_key_id or "", active.s3_secret_access_key or "")
    with _S3_CLIENT_LOCK:
        if (cached := _S3_CLIENTS.get(ck)) is not None:
            return cached
        ckw = dict(signature_version="s3v4", s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=30, max_pool_connections=32)
        cfg = Config(**ckw, retries={"max_attempts": 3, "mode": "adaptive"})
        creds = {"aws_access_key_id": active.s3_access_key_id, "aws_secret_access_key": active.s3_secret_access_key} if active.s3_access_key_id else {}
        _S3_CLIENTS[ck] = client = boto3.client("s3", endpoint_url=ep or None, region_name=active.s3_region or None, config=cfg, **creds)
        return client


def _get_s3_client(settings: _Cfg | None = None) -> Any:
    return _build_s3_client(active := _cfg(settings), endpoint_url=active.s3_endpoint_url or "")


_DEFAULT_GET_S3_CLIENT = _get_s3_client


def _s3_call(fn: Callable[..., Any], **kwargs: Any) -> dict[str, Any]:
    try:
        return fn(**kwargs)
    except ClientError as exc:
        if _is_not_found(exc):
            raise BlobNotFoundError("文件不存在") from None
        raise


def _record_verified_etag(ck: tuple[int, str, str, str, int], etag: str) -> None:
    if etag:
        with _VERIFIED_ETAG_LOCK:
            _VERIFIED_S3_ETAGS[ck] = etag
            _VERIFIED_S3_ETAGS.move_to_end(ck)
            while len(_VERIFIED_S3_ETAGS) > _VERIFIED_S3_ETAGS_MAX:
                _VERIFIED_S3_ETAGS.popitem(last=False)


def _stream_verify_body(body: Any, *, max_bytes: int | None, expected_size: int | None, expected_sha256: str | None, collect: bool) -> bytes:
    digest, buf, total = hashlib.sha256() if expected_sha256 is not None else None, bytearray() if collect else None, 0
    try:
        while chunk := body.read(_STREAM_CHUNK_BYTES):
            total += len(chunk)
            _req(expected_size is None or total <= expected_size, "文件完整性校验失败", BlobIntegrityError)
            _req(max_bytes is None or total <= max_bytes, "文件超过读取限制", BlobTooLargeError)
            digest.update(chunk) if digest is not None else None
            buf.extend(chunk) if buf is not None else None
    finally:
        body.close()
    ok = (expected_size is None or total == expected_size) and (digest is None or digest.hexdigest() == expected_sha256)
    _req(ok, "文件完整性校验失败", BlobIntegrityError)
    return bytes(buf) if buf is not None else b""


def ensure_s3_bucket(settings: _Cfg | None = None, *, cors_origins: Sequence[str] | None = None) -> None:
    client, bucket = _get_s3_client(active := _cfg(settings)), active.s3_bucket
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if not _is_not_found(exc, extra_codes=("NoSuchBucket",)):
            raise
        region = (active.s3_region or "").strip()
        try:
            client.create_bucket(Bucket=bucket, **({"CreateBucketConfiguration": {"LocationConstraint": region}} if region and region != "us-east-1" else {}))
        except ClientError as ce:
            if str(ce.response.get("Error", {}).get("Code") or "") not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
    if (origins := [o.strip() for o in (cors_origins or ()) if isinstance(o, str) and o.strip()]) and hasattr(client, "put_bucket_cors"):
        try:
            rule = {"AllowedOrigins": origins, "AllowedMethods": ["PUT", "GET", "HEAD"], "AllowedHeaders": ["*"], "ExposeHeaders": ["ETag"]}
            rule["MaxAgeSeconds"] = 3600
            client.put_bucket_cors(Bucket=bucket, CORSConfiguration={"CORSRules": [rule]})
        except (ClientError, BotoCoreError, NotImplementedError, AttributeError) as exc:
            logger.warning("配置对象存储桶 CORS 失败（忽略不阻断启动）：bucket={} err={}", bucket, type(exc).__name__)


def presign_upload_put(
    key: str, *, content_type: str, expires_in: int, public_endpoint_url: str, namespace: str = STAGING_BLOB_NAMESPACE, settings: _Cfg | None = None
) -> tuple[str, dict[str, str]]:
    _req(expires_in > 0, "预签名有效期必须大于零")
    active, _, obj_key = _resolve(key, namespace, settings)
    ep = (public_endpoint_url or "").strip() or (active.s3_endpoint_url or "")
    client = _get_s3_client(active) if _get_s3_client is not _DEFAULT_GET_S3_CLIENT else _build_s3_client(active, endpoint_url=ep)
    url = client.generate_presigned_url(
        "put_object", Params={"Bucket": active.s3_bucket, "Key": obj_key, "ContentType": content_type}, ExpiresIn=expires_in, HttpMethod="PUT"
    )
    return str(url), {"Content-Type": content_type}


async def head_blob(key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> int:
    active, client, obj_key = _resolve(key, namespace, settings)
    return await asyncio.to_thread(lambda: int(_s3_call(client.head_object, Bucket=active.s3_bucket, Key=obj_key)["ContentLength"]))


async def download_blob_to_temp_file(key: str, *, max_bytes: int, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> StagedTempBlob:
    active, client, obj_key = _resolve(key, namespace, settings)

    def _dl() -> StagedTempBlob:
        body = _s3_call(client.get_object, Bucket=active.s3_bucket, Key=obj_key)["Body"]
        stream = tempfile.NamedTemporaryFile(mode="wb", prefix=f"loom-blob-{key}-", suffix=".tmp", delete=False)
        temp_path, total, digest = Path(stream.name), 0, hashlib.sha256()
        try:
            with stream:
                while chunk := body.read(64 * 1024):
                    _req((total := total + len(chunk)) <= max_bytes, f"单个文件超过 {max_bytes / (1024 * 1024):g} MiB", BlobTooLargeError)
                    digest.update(chunk)
                    stream.write(chunk)
            return StagedTempBlob(temp_path, total, digest.hexdigest())
        except BaseException:
            temp_path.unlink(missing_ok=True)
            raise
        finally:
            with suppress(Exception):
                body.close()

    return await asyncio.to_thread(_dl)


async def store_blob(key: str, path: Path, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> None:
    active, client, obj_key = _resolve(key, namespace, settings)
    await asyncio.to_thread(client.upload_file, str(path), active.s3_bucket, obj_key)


async def commit_temp_blob(temp_path: Path, key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> None:
    try:
        await store_blob(key, temp_path, namespace=namespace, settings=settings)
    finally:
        await asyncio.to_thread(temp_path.unlink, True)


async def write_bytes_blob(key: str, data: bytes, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> None:
    active, client, obj_key = _resolve(key, namespace, settings)
    await asyncio.to_thread(client.upload_fileobj, io.BytesIO(data), active.s3_bucket, obj_key)


async def read_blob(
    key: str,
    *,
    max_bytes: int,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: _Cfg | None = None,
) -> bytes:
    active, client, obj_key = _resolve(key, namespace, settings)

    def _fetch() -> bytes:
        resp = _s3_call(client.get_object, Bucket=active.s3_bucket, Key=obj_key)
        data = _stream_verify_body(resp["Body"], max_bytes=max_bytes, expected_size=expected_size, expected_sha256=expected_sha256, collect=True)
        if expected_sha256 is not None and expected_size is not None:
            _record_verified_etag((id(client), active.s3_bucket, obj_key, expected_sha256, expected_size), str(resp.get("ETag") or ""))
        return data

    return await asyncio.to_thread(_fetch)


async def verify_blob_integrity(
    key: str, *, expected_sha256: str, expected_size: int, max_bytes: int | None = None, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None
) -> str:
    _req(max_bytes is None or expected_size <= max_bytes, "文件超过读取限制", BlobTooLargeError)
    active, client, obj_key = _resolve(key, namespace, settings)
    ck = (id(client), active.s3_bucket, obj_key, expected_sha256, expected_size)
    with _VERIFIED_ETAG_LOCK:
        if (cached := _VERIFIED_S3_ETAGS.get(ck)) is not None:
            _VERIFIED_S3_ETAGS.move_to_end(ck)

    def _verify() -> str:
        if cached and hasattr(client, "head_object"):
            head = _s3_call(client.head_object, Bucket=active.s3_bucket, Key=obj_key)
            if int(head.get("ContentLength", -1)) == expected_size and str(head.get("ETag") or "") == cached:
                return cached
        resp = _s3_call(client.get_object, Bucket=active.s3_bucket, Key=obj_key)
        etag, lim = str(resp.get("ETag") or ""), (expected_size if max_bytes is None else min(expected_size, max_bytes))
        _stream_verify_body(resp["Body"], max_bytes=lim, expected_size=expected_size, expected_sha256=expected_sha256, collect=False)
        _record_verified_etag(ck, etag)
        return etag

    return await asyncio.to_thread(_verify)


async def open_blob_stream(
    key: str,
    *,
    byte_range: tuple[int, int] | None = None,
    chunk_size: int = _STREAM_CHUNK_BYTES,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
    max_bytes: int | None = None,
    namespace: str = DEFAULT_BLOB_NAMESPACE,
    settings: _Cfg | None = None,
) -> BlobStreamHandle:
    active, client, obj_key = _resolve(key, namespace, settings)
    has_exp = expected_sha256 is not None and expected_size is not None
    vk: dict[str, Any] = dict(expected_sha256=expected_sha256, expected_size=expected_size, max_bytes=max_bytes, namespace=namespace, settings=active)
    v_etag = await verify_blob_integrity(key, **vk) if has_exp else ""

    def _hl() -> int:
        return int(_s3_call(client.head_object, Bucket=active.s3_bucket, Key=obj_key).get("ContentLength", -1))

    total = expected_size if expected_size is not None else (await asyncio.to_thread(_hl) if hasattr(client, "head_object") else -1)
    if byte_range is None:
        start, end, is_partial = 0, max(0, total - 1) if total >= 0 else 0, False
    else:
        start, end, is_partial = byte_range[0], min(byte_range[1], total - 1) if total >= 0 else byte_range[1], True
    if total >= 0:
        _req(max_bytes is None or total <= max_bytes, "文件超过读取限制", BlobTooLargeError)
        _req(not is_partial or (total > 0 and 0 <= start < total), "请求字节区间超出文件范围")
        _req(not is_partial or end >= start, "请求字节区间无效")

    def _open() -> tuple[Any, int]:
        resp = _s3_call(client.get_object, Bucket=active.s3_bucket, Key=obj_key, **({"Range": f"bytes={start}-{end}"} if is_partial else {}))
        body, r_etag = resp["Body"], str(resp.get("ETag") or "")
        if v_etag and r_etag and r_etag != v_etag:
            with suppress(Exception):
                body.close()
            raise BlobIntegrityError("正式对象在读取期间发生篡改")
        return body, int(resp.get("ContentLength", total))

    body, reported = await asyncio.to_thread(_open)
    if total < 0 and reported >= 0:
        total, end = reported, (end if is_partial else max(0, reported - 1))

    async def _chunks() -> AsyncIterator[bytes]:
        try:
            while chunk := await asyncio.to_thread(body.read, chunk_size):
                yield chunk
        finally:
            await asyncio.to_thread(body.close)

    return BlobStreamHandle(total, start, end, is_partial, _chunks())


async def delete_blob(key: str, *, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None) -> None:
    active, client, obj_key = _resolve(key, namespace, settings)
    await asyncio.to_thread(client.delete_object, Bucket=active.s3_bucket, Key=obj_key)
    with _VERIFIED_ETAG_LOCK:
        [_VERIFIED_S3_ETAGS.pop(k, None) for k in list(_VERIFIED_S3_ETAGS) if k[1] == active.s3_bucket and k[2] == obj_key]


async def old_blob_batches(
    *, before: datetime, batch_size: int, namespace: str = DEFAULT_BLOB_NAMESPACE, settings: _Cfg | None = None
) -> AsyncIterator[list[str]]:
    active = _cfg(settings)
    prefix, client, token, cutoff = _namespace_s3_prefix(namespace, active), _get_s3_client(active), None, before.timestamp()
    while True:
        resp = await asyncio.to_thread(
            client.list_objects_v2, Bucket=active.s3_bucket, Prefix=prefix, MaxKeys=batch_size, **({"ContinuationToken": token} if token else {})
        )
        items = resp.get("Contents", [])

        def _old_key(it: dict[str, Any]) -> str | None:
            k = it["Key"][len(prefix) :] if it["Key"].startswith(prefix) else ""
            return k if it["LastModified"].timestamp() < cutoff and len(k) == 32 and "/" not in k and all(c in _HEX_CHARS for c in k) else None

        yield [k for it in items if (k := _old_key(it))]
        if not resp.get("IsTruncated"):
            return
        _req(bool(token := resp.get("NextContinuationToken")), "对象存储分页缺少继续标记", RuntimeError)
