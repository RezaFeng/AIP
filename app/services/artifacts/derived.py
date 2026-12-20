# -*- coding: utf-8 -*-
"""纯零数据库进程内 L1 字节预算 LRU 派生视图缓存（未命中时单次流式读取并边读边校验 SHA-256）。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import json
import threading
from typing import Any

from app.core.settings import ArtifactStorageSettings
from app.services.artifacts.blob import DEFAULT_BLOB_NAMESPACE, read_blob, verify_blob_integrity
from app.services.artifacts.codecs import (
    CODEC_VERSION,
    MAX_IMAGE_BYTES,
    VISION_CODEC_VERSION,
    ExtractedDocument,
    artifact_read_max_bytes,
    extract_document_async,
    get_document_ocr_hook,
    normalize_image_for_vision,
)

_L1_MAX_BYTES = 64 * 1024 * 1024
_L1_SINGLE_ENTRY_MAX_BYTES = 16 * 1024 * 1024


class _ByteBudgetLRU:
    """线程安全的字节预算 LRU 缓存。"""

    def __init__(self, max_bytes: int = _L1_MAX_BYTES) -> None:
        self._max_bytes = max_bytes
        self._total_bytes = 0
        self._lock = threading.Lock()
        self._entries: OrderedDict[tuple[Any, ...], tuple[int, Any]] = OrderedDict()

    def get(self, key: tuple[Any, ...]) -> Any | None:
        with self._lock:
            hit = self._entries.get(key)
            if hit is None:
                return None
            self._entries.move_to_end(key)
            return hit[1]

    def put(self, key: tuple[Any, ...], value: Any, size_bytes: int) -> None:
        if size_bytes <= 0 or size_bytes > _L1_SINGLE_ENTRY_MAX_BYTES:
            return
        with self._lock:
            existing = self._entries.pop(key, None)
            if existing is not None:
                self._total_bytes -= existing[0]
            self._entries[key] = (size_bytes, value)
            self._total_bytes += size_bytes
            while self._total_bytes > self._max_bytes and self._entries:
                _, (evicted_size, _) = self._entries.popitem(last=False)
                self._total_bytes -= evicted_size

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._total_bytes = 0


_L1_CACHE = _ByteBudgetLRU()


def clear_derived_l1_cache() -> None:
    _L1_CACHE.clear()


async def get_or_extract_document(
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    max_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> ExtractedDocument:
    """命中 L1 时仅做 ETag 快路径防篡改校验；未命中时单次流式读取并边读边算 SHA-256 后提取缓存。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    read_limit = max(artifact_read_max_bytes(active), expected_size)
    ocr_flag = 1 if (media_type == "application/pdf" and get_document_ocr_hook() is not None) else 0
    l1_key = ("doc", storage_key, expected_sha256, media_type, max_bytes, ocr_flag, CODEC_VERSION)
    cached = _L1_CACHE.get(l1_key)
    if isinstance(cached, ExtractedDocument):
        await verify_blob_integrity(
            storage_key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_bytes=read_limit,
            namespace=DEFAULT_BLOB_NAMESPACE,
            settings=active,
        )
        return cached

    content = await read_blob(
        storage_key,
        max_bytes=read_limit,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )
    doc = await extract_document_async(content, media_type, max_bytes=max_bytes)
    size_bytes = len(json.dumps(doc.to_dict(), ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    _L1_CACHE.put(l1_key, doc, size_bytes)
    return doc


async def get_or_normalize_vision_image(
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    max_bytes: int = MAX_IMAGE_BYTES,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[str, bytes]:
    """命中 L1 时仅做 ETag 快路径防篡改校验；未命中时单次流式读取校验并剥离元数据/动态缩放。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    read_limit = max(artifact_read_max_bytes(active), expected_size)
    l1_key = ("vision", storage_key, expected_sha256, media_type, max_bytes, VISION_CODEC_VERSION)
    cached = _L1_CACHE.get(l1_key)
    if isinstance(cached, tuple) and len(cached) == 2:
        await verify_blob_integrity(
            storage_key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_bytes=read_limit,
            namespace=DEFAULT_BLOB_NAMESPACE,
            settings=active,
        )
        return cached

    content = await read_blob(
        storage_key,
        max_bytes=read_limit,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )
    out_media, clean_bytes = await asyncio.to_thread(normalize_image_for_vision, content, media_type, max_bytes=max_bytes)
    result = (out_media, clean_bytes)
    _L1_CACHE.put(l1_key, result, len(clean_bytes))
    return result
