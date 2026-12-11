# -*- coding: utf-8 -*-
"""纯零数据库跨进程内容寻址派生视图与 O(1) 分页缓存引擎（L1 字节预算 LRU + L2 CAS）。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
import threading
from typing import Any

from app.core.settings import ArtifactStorageSettings
from app.services.artifacts.blob import (
    DEFAULT_BLOB_NAMESPACE,
    artifact_root,
    read_blob,
    read_derived_bytes,
    verify_blob_integrity,
    write_derived_bytes,
)
from app.services.artifacts.codecs import (
    CODEC_VERSION,
    MAX_IMAGE_BYTES,
    PREVIEW_CODEC_VERSION,
    UTF8_TEXT_MEDIA_TYPES,
    VISION_CODEC_VERSION,
    ExtractedDocument,
    PreviewDocument,
    artifact_read_max_bytes,
    build_artifact_preview,
    extract_document_async,
    get_document_ocr_hook,
    normalize_image_for_vision,
)

_L1_MAX_BYTES = 64 * 1024 * 1024
_L1_SINGLE_ENTRY_MAX_BYTES = 16 * 1024 * 1024
_L2_MAX_BYTES = 24 * 1024 * 1024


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


@dataclass(frozen=True, slots=True)
class PaginatedTextSlice:
    text_fragment: str
    total_chars: int
    offset: int
    end_offset: int
    has_more: bool
    next_offset: int | None
    outline: str | None = None
    truncated: bool = False
    warnings: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)


async def get_or_extract_document(
    root: Path,
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    max_bytes: int,
    progressive: bool = True,
    settings: ArtifactStorageSettings | None = None,
) -> ExtractedDocument:
    """先做零大堆分配完整性核验，再按 (sha256, codec_version) 命中 L1/L2 派生缓存，仅 Miss 时读取源正文并解析。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    read_limit = max(artifact_read_max_bytes(active), expected_size)
    await verify_blob_integrity(
        root,
        storage_key,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        max_bytes=read_limit,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )

    ocr_flag = 1 if (media_type == "application/pdf" and get_document_ocr_hook() is not None) else 0
    l1_key = ("doc", expected_sha256, media_type, max_bytes, progressive, ocr_flag, CODEC_VERSION)
    cached = _L1_CACHE.get(l1_key)
    if isinstance(cached, ExtractedDocument):
        return cached

    media_hash = hashlib.sha256(media_type.encode("utf-8")).hexdigest()[:12]
    suffix = f"doc-{media_hash}-p{int(progressive)}-b{max_bytes}-o{ocr_flag}.v{CODEC_VERSION}.json"
    raw_l2 = await read_derived_bytes(root, expected_sha256, suffix, max_bytes=_L2_MAX_BYTES, settings=active)
    if raw_l2 is not None:
        try:
            doc = ExtractedDocument.from_dict(json.loads(raw_l2.decode("utf-8")))
            _L1_CACHE.put(l1_key, doc, len(raw_l2))
            return doc
        except (ValueError, KeyError, UnicodeError):
            pass

    content = await read_blob(
        root,
        storage_key,
        max_bytes=read_limit,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )
    doc = await extract_document_async(content, media_type, max_bytes=max_bytes, progressive=progressive)
    serialized = json.dumps(doc.to_dict(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    _L1_CACHE.put(l1_key, doc, len(serialized))
    if len(serialized) <= _L2_MAX_BYTES:
        await write_derived_bytes(root, expected_sha256, suffix, serialized, settings=active)
    return doc


async def get_or_build_preview(
    root: Path,
    storage_key: str,
    *,
    artifact_id: str,
    filename: str,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    max_bytes: int,
    settings: ArtifactStorageSettings | None = None,
) -> PreviewDocument:
    """预览逐次核验 SHA-256 完整性，并通过 L1/L2 派生缓存避免重复解析 Office/PDF。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    await verify_blob_integrity(
        root,
        storage_key,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        max_bytes=max_bytes,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )

    l1_key = ("preview", expected_sha256, media_type, PREVIEW_CODEC_VERSION)
    cached = _L1_CACHE.get(l1_key)
    if isinstance(cached, PreviewDocument):
        return PreviewDocument(
            artifact_id=artifact_id,
            filename=filename,
            media_type=cached.media_type,
            kind=cached.kind,
            content=cached.content,
            sheets=cached.sheets,
            truncated=cached.truncated,
            notice=cached.notice,
        )

    media_hash = hashlib.sha256(media_type.encode("utf-8")).hexdigest()[:12]
    suffix = f"preview-{media_hash}.v{PREVIEW_CODEC_VERSION}.json"
    raw_l2 = await read_derived_bytes(root, expected_sha256, suffix, max_bytes=_L2_MAX_BYTES, settings=active)
    if raw_l2 is not None:
        try:
            doc = PreviewDocument.from_dict(json.loads(raw_l2.decode("utf-8")), artifact_id=artifact_id, filename=filename)
            _L1_CACHE.put(l1_key, doc, len(raw_l2))
            return doc
        except (ValueError, KeyError, UnicodeError):
            pass

    content = await read_blob(
        root,
        storage_key,
        max_bytes=max_bytes,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )
    doc = await asyncio.to_thread(build_artifact_preview, artifact_id, filename, media_type, content)
    serialized = json.dumps(doc.to_dict(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    _L1_CACHE.put(l1_key, doc, len(serialized))
    if len(serialized) <= _L2_MAX_BYTES:
        await write_derived_bytes(root, expected_sha256, suffix, serialized, settings=active)
    return doc


async def read_paginated_text(
    root: Path,
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    offset: int,
    max_chars: int,
    max_bytes: int,
    progressive: bool = True,
    settings: ArtifactStorageSettings | None = None,
) -> PaginatedTextSlice:
    """面向 read_session_file 与 read_tool_result 的 O(1) 缓存分页引擎（每次均做 C 级防篡改核验）。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    resolved_root = root if root is not None else artifact_root(active)
    if media_type in UTF8_TEXT_MEDIA_TYPES:
        await verify_blob_integrity(
            resolved_root,
            storage_key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_bytes=max_bytes,
            namespace=DEFAULT_BLOB_NAMESPACE,
            settings=active,
        )
        l1_key = ("utf8_raw", expected_sha256, expected_size)
        text = _L1_CACHE.get(l1_key)
        if not isinstance(text, str):
            content = await read_blob(
                resolved_root,
                storage_key,
                max_bytes=max_bytes,
                expected_sha256=expected_sha256,
                expected_size=expected_size,
                namespace=DEFAULT_BLOB_NAMESPACE,
                settings=active,
            )
            text = content.decode("utf-8")
            _L1_CACHE.put(l1_key, text, expected_size)
        outline = None
        truncated = False
        warnings: tuple[str, ...] = ()
        metadata: dict[str, Any] = {}
    else:
        doc = await get_or_extract_document(
            resolved_root,
            storage_key,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            media_type=media_type,
            max_bytes=max_bytes,
            progressive=progressive,
            settings=active,
        )
        text = doc.text
        outline = doc.outline
        truncated = doc.truncated
        warnings = doc.warnings
        metadata = dict(doc.metadata)

    if offset > len(text):
        raise ValueError("偏移超出文件总字符长度")
    chunk = text[offset : offset + max_chars]
    end_offset = offset + len(chunk)
    has_more = end_offset < len(text)
    return PaginatedTextSlice(
        text_fragment=chunk,
        total_chars=len(text),
        offset=offset,
        end_offset=end_offset,
        has_more=has_more,
        next_offset=end_offset if has_more else None,
        outline=outline,
        truncated=truncated,
        warnings=warnings,
        metadata=metadata,
    )


async def get_or_normalize_vision_image(
    root: Path,
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    max_bytes: int = MAX_IMAGE_BYTES,
    settings: ArtifactStorageSettings | None = None,
) -> tuple[str, bytes]:
    """核验图片完整性并异步剥离元数据/动态缩放（命中 L1/L2 派生缓存免重算）。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    read_limit = max(artifact_read_max_bytes(active), expected_size)
    await verify_blob_integrity(
        root,
        storage_key,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        max_bytes=read_limit,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )

    l1_key = ("vision", expected_sha256, media_type, max_bytes, VISION_CODEC_VERSION)
    cached = _L1_CACHE.get(l1_key)
    if isinstance(cached, tuple) and len(cached) == 2:
        return cached

    suffix = f"vision-b{max_bytes}.v{VISION_CODEC_VERSION}.bin"
    raw_l2 = await read_derived_bytes(root, expected_sha256, suffix, max_bytes=max_bytes + 64, settings=active)
    if raw_l2 is not None and b"\n" in raw_l2[:64]:
        header, payload = raw_l2.split(b"\n", 1)
        out_media = header.decode("ascii", errors="ignore")
        if out_media in {"image/png", "image/jpeg"} and len(payload) <= max_bytes:
            result = (out_media, payload)
            _L1_CACHE.put(l1_key, result, len(payload))
            return result

    content = await read_blob(
        root,
        storage_key,
        max_bytes=read_limit,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        namespace=DEFAULT_BLOB_NAMESPACE,
        settings=active,
    )
    out_media, clean_bytes = await asyncio.to_thread(normalize_image_for_vision, content, media_type, max_bytes=max_bytes)
    _L1_CACHE.put(l1_key, (out_media, clean_bytes), len(clean_bytes))
    await write_derived_bytes(root, expected_sha256, suffix, out_media.encode("ascii") + b"\n" + clean_bytes, settings=active)
    return out_media, clean_bytes
