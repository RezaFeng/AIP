# -*- coding: utf-8 -*-
"""零外部依赖内存 S3 兼容测试客户端，真实覆盖 boto3 S3 代码路径与异常契约。"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import io
from pathlib import Path
import threading
from typing import Any

from botocore.exceptions import ClientError

import app.services.artifacts.blob as _blob_module

ORIGINAL_GET_S3_CLIENT = _blob_module._get_s3_client


def _client_error(operation: str, code: str, message: str, status: int) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": code, "Message": message},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        operation,
    )


def _md5_etag(data: bytes) -> str:
    return f'"{hashlib.md5(data).hexdigest()}"'


def _normalize_etag(tag: str) -> str:
    cleaned = tag.strip()
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    return cleaned.strip('"')


def _etag_matches(header: str, etag: str) -> bool:
    target = _normalize_etag(etag)
    for part in header.split(","):
        candidate = part.strip()
        if candidate == "*" or _normalize_etag(candidate) == target:
            return True
    return False


def _parse_byte_range(range_header: str, total_size: int) -> tuple[int, int]:
    if not range_header.startswith("bytes="):
        raise _client_error("GetObject", "InvalidRange", "Invalid Range header", 416)
    spec = range_header[6:].strip()
    if "," in spec or "-" not in spec:
        raise _client_error("GetObject", "InvalidRange", "Invalid Range header", 416)
    start_s, end_s = spec.split("-", 1)
    if total_size <= 0:
        raise _client_error("GetObject", "InvalidRange", "Requested range not satisfiable", 416)
    try:
        if not start_s:
            suffix = int(end_s)
            if suffix <= 0:
                raise ValueError
            start = max(0, total_size - suffix)
            end = total_size - 1
        else:
            start = int(start_s)
            end = int(end_s) if end_s else total_size - 1
    except ValueError:
        raise _client_error("GetObject", "InvalidRange", "Invalid Range header", 416) from None
    if start < 0 or start >= total_size:
        raise _client_error("GetObject", "InvalidRange", "Requested range not satisfiable", 416)
    end = min(end, total_size - 1)
    if end < start:
        raise _client_error("GetObject", "InvalidRange", "Requested range not satisfiable", 416)
    return start, end


@dataclass(slots=True)
class _StoredObject:
    data: bytes
    last_modified: datetime
    etag: str
    extra_args: dict[str, Any] = field(default_factory=dict)


class InMemoryS3Client:
    """线程安全的内存 S3 兼容客户端（严格复刻 botocore/S3 返回与 ClientError 行为）。"""

    def __init__(self, *, initial_buckets: Iterable[str] = ("y-point",)) -> None:
        self._lock = threading.RLock()
        self._buckets: dict[str, dict[str, _StoredObject]] = {}
        self._bucket_cors: dict[str, dict[str, Any]] = {}
        self.encryption: list[str] = []
        self.list_calls: list[dict[str, Any]] = []
        self.head_calls: list[tuple[str, str]] = []
        self.get_calls: list[tuple[str, str]] = []
        self.create_bucket_calls: list[str] = []
        self.cors_calls: list[tuple[str, dict[str, Any]]] = []
        self.presign_calls: list[dict[str, Any]] = []
        for bucket in initial_buckets:
            if bucket:
                self._buckets[bucket] = {}

    def reset(self, *, initial_buckets: Iterable[str] = ("y-point",)) -> None:
        with self._lock:
            self._buckets.clear()
            self._bucket_cors.clear()
            self.encryption.clear()
            self.list_calls.clear()
            self.head_calls.clear()
            self.get_calls.clear()
            self.create_bucket_calls.clear()
            self.cors_calls.clear()
            self.presign_calls.clear()
            for bucket in initial_buckets:
                if bucket:
                    self._buckets[bucket] = {}

    @property
    def buckets(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._buckets)

    def objects(self, bucket: str = "y-point") -> dict[str, bytes]:
        with self._lock:
            store = self._buckets.get(bucket, {})
            return {key: obj.data for key, obj in store.items()}

    def exists(self, bucket: str, key: str) -> bool:
        with self._lock:
            return key in self._buckets.get(bucket, {})

    def get_bytes(self, bucket: str, key: str) -> bytes | None:
        with self._lock:
            obj = self._buckets.get(bucket, {}).get(key)
            return None if obj is None else obj.data

    def seed_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        last_modified: datetime | None = None,
    ) -> None:
        raw = bytes(data)
        ts = last_modified or datetime.now(timezone.utc)
        with self._lock:
            store = self._buckets.setdefault(bucket, {})
            store[key] = _StoredObject(data=raw, last_modified=ts, etag=_md5_etag(raw))

    def overwrite_bytes(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        last_modified: datetime | None = None,
    ) -> None:
        raw = bytes(data)
        with self._lock:
            store = self._require_bucket(bucket, "PutObject")
            prev = store.get(key)
            ts = last_modified or (prev.last_modified if prev is not None else datetime.now(timezone.utc))
            store[key] = _StoredObject(data=raw, last_modified=ts, etag=_md5_etag(raw))

    def set_last_modified(self, bucket: str, key: str, last_modified: datetime) -> None:
        with self._lock:
            store = self._require_bucket(bucket, "PutObject")
            obj = store.get(key)
            if obj is None:
                raise KeyError(f"{bucket}/{key}")
            obj.last_modified = last_modified

    def _require_bucket(self, bucket: str, operation: str) -> dict[str, _StoredObject]:
        store = self._buckets.get(bucket)
        if store is None:
            raise _client_error(operation, "NoSuchBucket", f"The specified bucket does not exist: {bucket}", 404)
        return store

    def _store_bytes(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        operation: str,
        extra_args: dict[str, Any] | None = None,
    ) -> _StoredObject:
        raw = bytes(data)
        extras = dict(extra_args or {})
        sse = extras.get("ServerSideEncryption")
        with self._lock:
            store = self._require_bucket(bucket, operation)
            if sse is not None:
                self.encryption.append(str(sse))
            obj = _StoredObject(
                data=raw,
                last_modified=datetime.now(timezone.utc),
                etag=_md5_etag(raw),
                extra_args=extras,
            )
            store[key] = obj
            return obj

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        with self._lock:
            if Bucket not in self._buckets:
                raise _client_error("HeadBucket", "404", "Not Found", 404)
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def create_bucket(
        self,
        *,
        Bucket: str,
        CreateBucketConfiguration: dict[str, Any] | None = None,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        _ = CreateBucketConfiguration
        with self._lock:
            if Bucket in self._buckets:
                raise _client_error("CreateBucket", "BucketAlreadyOwnedByYou", "Bucket already exists", 409)
            self._buckets[Bucket] = {}
            self.create_bucket_calls.append(Bucket)
            return {"Location": f"/{Bucket}", "ResponseMetadata": {"HTTPStatusCode": 200}}

    def put_bucket_cors(
        self,
        *,
        Bucket: str,
        CORSConfiguration: dict[str, Any],
        **_kwargs: Any,
    ) -> dict[str, Any]:
        with self._lock:
            self._require_bucket(Bucket, "PutBucketCors")
            rules = [dict(rule) for rule in CORSConfiguration.get("CORSRules", [])]
            stored = {"CORSRules": rules}
            self._bucket_cors[Bucket] = stored
            self.cors_calls.append((Bucket, stored))
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def get_bucket_cors(self, *, Bucket: str, **_kwargs: Any) -> dict[str, Any]:
        with self._lock:
            self._require_bucket(Bucket, "GetBucketCors")
            stored = self._bucket_cors.get(Bucket)
            if stored is None:
                raise _client_error(
                    "GetBucketCors",
                    "NoSuchCORSConfiguration",
                    "The CORS configuration does not exist",
                    404,
                )
            return {
                "CORSRules": [dict(rule) for rule in stored.get("CORSRules", [])],
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }

    def generate_presigned_url(
        self,
        ClientMethod: str,
        Params: dict[str, Any] | None = None,
        ExpiresIn: int = 3600,
        HttpMethod: str | None = None,
        **_kwargs: Any,
    ) -> str:
        params = dict(Params or {})
        bucket = str(params.get("Bucket") or "")
        key = str(params.get("Key") or "")
        url = f"https://s3.test/{bucket}/{key}?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires={int(ExpiresIn)}"
        with self._lock:
            self.presign_calls.append(
                {
                    "ClientMethod": ClientMethod,
                    "Params": params,
                    "ExpiresIn": int(ExpiresIn),
                    "HttpMethod": HttpMethod,
                    "url": url,
                }
            )
        return url

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes | bytearray | io.IOBase = b"",
        ServerSideEncryption: str | None = None,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        raw = Body.read() if isinstance(Body, io.IOBase) else bytes(Body)
        extra_args = {"ServerSideEncryption": ServerSideEncryption} if ServerSideEncryption is not None else None
        obj = self._store_bytes(Bucket, Key, raw, operation="PutObject", extra_args=extra_args)
        return {"ETag": obj.etag, "ResponseMetadata": {"HTTPStatusCode": 200}}

    def upload_file(
        self,
        Filename: str,
        Bucket: str,
        Key: str,
        ExtraArgs: dict[str, Any] | None = None,
        **_kwargs: Any,
    ) -> None:
        raw = Path(Filename).read_bytes()
        self._store_bytes(Bucket, Key, raw, operation="PutObject", extra_args=ExtraArgs)

    def upload_fileobj(
        self,
        Fileobj: Any,
        Bucket: str,
        Key: str,
        ExtraArgs: dict[str, Any] | None = None,
        **_kwargs: Any,
    ) -> None:
        raw = bytes(Fileobj.read())
        self._store_bytes(Bucket, Key, raw, operation="PutObject", extra_args=ExtraArgs)

    def head_object(
        self,
        *,
        Bucket: str,
        Key: str,
        IfNoneMatch: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        if_none_match = IfNoneMatch if IfNoneMatch is not None else kwargs.get("If-None-Match")
        with self._lock:
            store = self._require_bucket(Bucket, "HeadObject")
            self.head_calls.append((Bucket, Key))
            obj = store.get(Key)
            if obj is None:
                raise _client_error("HeadObject", "404", "Not Found", 404)
            if if_none_match is not None and _etag_matches(str(if_none_match), obj.etag):
                raise _client_error("HeadObject", "304", "Not Modified", 304)
            return {
                "ContentLength": len(obj.data),
                "ETag": obj.etag,
                "LastModified": obj.last_modified,
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }

    def get_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Range: str | None = None,
        IfNoneMatch: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        if_none_match = IfNoneMatch if IfNoneMatch is not None else kwargs.get("If-None-Match")
        with self._lock:
            store = self._require_bucket(Bucket, "GetObject")
            self.get_calls.append((Bucket, Key))
            obj = store.get(Key)
            if obj is None:
                raise _client_error("GetObject", "NoSuchKey", "The specified key does not exist.", 404)
            if if_none_match is not None and _etag_matches(str(if_none_match), obj.etag):
                raise _client_error("GetObject", "304", "Not Modified", 304)
            if Range:
                start, end = _parse_byte_range(Range, len(obj.data))
                sliced = obj.data[start : end + 1]
                return {
                    "Body": io.BytesIO(sliced),
                    "ContentLength": len(sliced),
                    "ContentRange": f"bytes {start}-{end}/{len(obj.data)}",
                    "ETag": obj.etag,
                    "LastModified": obj.last_modified,
                    "ResponseMetadata": {"HTTPStatusCode": 206},
                }
            return {
                "Body": io.BytesIO(obj.data),
                "ContentLength": len(obj.data),
                "ETag": obj.etag,
                "LastModified": obj.last_modified,
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }

    def delete_object(self, *, Bucket: str, Key: str, **_kwargs: Any) -> dict[str, Any]:
        with self._lock:
            store = self._require_bucket(Bucket, "DeleteObject")
            store.pop(Key, None)
            return {"ResponseMetadata": {"HTTPStatusCode": 204}}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, Any], **_kwargs: Any) -> dict[str, Any]:
        with self._lock:
            store = self._require_bucket(Bucket, "DeleteObjects")
            deleted: list[dict[str, str]] = []
            for entry in Delete.get("Objects", ()):
                key = str(entry["Key"])
                store.pop(key, None)
                deleted.append({"Key": key})
            return {
                "Deleted": deleted,
                "Errors": [],
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str = "",
        MaxKeys: int = 1000,
        ContinuationToken: str | None = None,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        with self._lock:
            store = self._require_bucket(Bucket, "ListObjectsV2")
            self.list_calls.append(
                {
                    "Bucket": Bucket,
                    "Prefix": Prefix,
                    "MaxKeys": MaxKeys,
                    "ContinuationToken": ContinuationToken,
                }
            )
            keys = sorted(key for key in store if key.startswith(Prefix))
            start = 0 if ContinuationToken is None else next((idx for idx, key in enumerate(keys) if key > ContinuationToken), len(keys))
            page = keys[start : start + MaxKeys]
            is_truncated = start + MaxKeys < len(keys)
            response: dict[str, Any] = {
                "Name": Bucket,
                "Prefix": Prefix,
                "KeyCount": len(page),
                "MaxKeys": MaxKeys,
                "IsTruncated": is_truncated,
                "Contents": [
                    {
                        "Key": key,
                        "LastModified": store[key].last_modified,
                        "ETag": store[key].etag,
                        "Size": len(store[key].data),
                    }
                    for key in page
                ],
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }
            if is_truncated and page:
                response["NextContinuationToken"] = page[-1]
            return response
