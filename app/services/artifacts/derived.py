# -*- coding: utf-8 -*-
"""进程内 L1 字节预算 LRU 派生视图缓存（零数据库，边读边校验 SHA-256）。"""
from __future__ import annotations
import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable
import json
import threading
from typing import Any, TypeVar, cast
from app.core.settings import ArtifactStorageSettings
from app.services.artifacts.blob import read_blob, verify_blob_integrity
from app.services.artifacts.codecs import (
    CODEC_VERSION, MAX_IMAGE_BYTES, VISION_CODEC_VERSION, ExtractedDocument,
    artifact_read_max_bytes, extract_document_async, get_document_ocr_hook, normalize_image_for_vision,
)
_L1_MAX_BYTES, _L1_SINGLE_ENTRY_MAX_BYTES = 64 * 1024 * 1024, 16 * 1024 * 1024
_L1_LOCK, _L1_ENTRIES, _L1_BYTES = threading.Lock(), OrderedDict[tuple[Any, ...], tuple[int, Any]](), 0
_T = TypeVar("_T")
def clear_derived_l1_cache() -> None:
    global _L1_BYTES
    with _L1_LOCK:
        _L1_ENTRIES.clear()
        _L1_BYTES = 0
async def _get_or_derive(
    l1_key: tuple[Any, ...], key: str, sha256: str, size: int, settings: ArtifactStorageSettings | None,
    match: Callable[[Any], bool], build: Callable[[bytes], Awaitable[tuple[_T, int]]],
) -> _T:
    global _L1_BYTES
    active = settings if settings is not None else ArtifactStorageSettings()
    limit = max(artifact_read_max_bytes(active), size)
    with _L1_LOCK:
        if (hit := _L1_ENTRIES.get(l1_key)) is not None:
            _L1_ENTRIES.move_to_end(l1_key)
    if hit is not None and match(hit[1]):
        await verify_blob_integrity(key, expected_sha256=sha256, expected_size=size, max_bytes=limit, settings=active)
        return cast(_T, hit[1])
    value, sz = await build(await read_blob(key, max_bytes=limit, expected_sha256=sha256, expected_size=size, settings=active))
    if 0 < sz <= _L1_SINGLE_ENTRY_MAX_BYTES:
        with _L1_LOCK:
            _L1_BYTES = _L1_BYTES - (old[0] if (old := _L1_ENTRIES.pop(l1_key, None)) else 0) + sz
            _L1_ENTRIES[l1_key] = (sz, value)
            while _L1_BYTES > _L1_MAX_BYTES and _L1_ENTRIES:
                _L1_BYTES -= _L1_ENTRIES.popitem(last=False)[1][0]
    return value
async def get_or_extract_document(
    storage_key: str, *, expected_sha256: str, expected_size: int, media_type: str, max_bytes: int, settings: ArtifactStorageSettings | None = None
) -> ExtractedDocument:
    ocr = int(media_type == "application/pdf" and get_document_ocr_hook() is not None)
    async def _build(raw: bytes) -> tuple[ExtractedDocument, int]:
        doc = await extract_document_async(raw, media_type, max_bytes=max_bytes)
        return doc, len(json.dumps(doc.to_dict(), ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    k = ("doc", storage_key, expected_sha256, media_type, max_bytes, ocr, CODEC_VERSION)
    return await _get_or_derive(k, storage_key, expected_sha256, expected_size, settings, lambda v: isinstance(v, ExtractedDocument), _build)
async def get_or_normalize_vision_image(
    storage_key: str, *, expected_sha256: str, expected_size: int, media_type: str,
    max_bytes: int = MAX_IMAGE_BYTES, settings: ArtifactStorageSettings | None = None,
) -> tuple[str, bytes]:
    async def _build(raw: bytes) -> tuple[tuple[str, bytes], int]:
        res = await asyncio.to_thread(normalize_image_for_vision, raw, media_type, max_bytes=max_bytes)
        return res, len(res[1])
    k = ("vision", storage_key, expected_sha256, media_type, max_bytes, VISION_CODEC_VERSION)
    return await _get_or_derive(k, storage_key, expected_sha256, expected_size, settings, lambda v: isinstance(v, tuple) and len(v) == 2, _build)
