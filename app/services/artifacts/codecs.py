# -*- coding: utf-8 -*-
"""纯零数据库内容编解码引擎：SSOT 格式注册表、魔数/结构校验、渐进披露提取与动态视觉缩放。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from html.parser import HTMLParser
import io
import mimetypes
import os
from pathlib import Path
import posixpath
import stat
import struct
from typing import Any
import unicodedata
from xml.etree import ElementTree as ET
import zipfile
import zlib

from docx import Document
from docx.table import Table
from docx.text.paragraph import Paragraph
from openpyxl import load_workbook
from PIL import Image, UnidentifiedImageError
import pymupdf

from app.core.registry import PluginSlot
from app.core.settings import MAX_UPLOAD_FILES, ArtifactStorageSettings

# ── 统一领域异常体系（零 HTTP 框架耦合） ──


class ArtifactError(Exception):
    """产物域受控业务异常基类。"""


class ArtifactValidationError(ArtifactError, ValueError):
    """文件格式、内容、命名或参数校验失败。"""


class ArtifactNotFoundError(ArtifactError):
    """文件不存在、无权访问或已过期失效。"""


class ArtifactConflictError(ArtifactError):
    """文件状态冲突、资源受保护或在用不可修改。"""


class ArtifactQuotaExceededError(ArtifactValidationError):
    """用户文件数量或总存储容量超出配额。"""


class ArtifactTooLargeError(ArtifactValidationError):
    """文件或提取正文超出允许的字节预算上限。"""


class ArtifactUnsupportedMediaError(ArtifactValidationError):
    """当前操作不支持该文件媒体类型（如不支持预览）。"""


# ── 核心常量与版本 ──

CODEC_VERSION = 4
VISION_CODEC_VERSION = 1

MAX_FILES = MAX_UPLOAD_FILES
MAX_IMAGE_BYTES = 2 * 1024 * 1024
MAX_UPLOAD_IMAGE_BYTES = 20 * 1024 * 1024
MAX_VISION_IMAGE_DIMENSION = 2048
MAX_UPLOAD_IMAGE_DIMENSION = 8192

# ── 宿主机降级解析安全边界（仅用于宿主机进程内文档抽取，不用于上传存储门禁） ──

_HOST_XML_PART_MAX_BYTES = 16 * 1024 * 1024
_HOST_DOM_XML_MAX_BYTES = 64 * 1024 * 1024

DOCX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PPTX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.presentationml.presentation"

# ── 渐进披露提取边界 ──

MAX_PROGRESSIVE_PDF_PAGES = 500
MAX_PROGRESSIVE_XLSX_SHEETS = 20
MAX_PROGRESSIVE_XLSX_ROWS_PER_SHEET = 10_000
MAX_PROGRESSIVE_XLSX_COLS = 128

# ── PPTX 解析常量 ──

PPTX_MAX_TEXT_CHARACTERS = 500_000
PPTX_MAX_SOURCE_BYTES = 8192
PPTX_MAX_SOURCE_NODES = 20_000
PRESENTATION_NS = "http://schemas.openxmlformats.org/presentationml/2006/main"
DRAWING_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
RELATIONSHIP_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PPTX_NS = {"p": PRESENTATION_NS, "a": DRAWING_NS}
EXCLUDED_PLACEHOLDERS = frozenset({"dt", "ftr", "hdr", "sldNum"})


# ── SSOT 媒体格式注册表 ──


@dataclass(frozen=True, slots=True)
class MediaFormatSpec:
    extension: str
    media_type: str
    allow_upload: bool
    allow_generated: bool
    validator_kind: str  # "utf8_text" | "pdf" | "image" | "office_zip"
    context_mode: str  # "text" | "image" | "none"
    office_required_entry: str | None = None
    pillow_format: str | None = None


_FORMAT_SPECS: tuple[MediaFormatSpec, ...] = (
    MediaFormatSpec(".txt", "text/plain", True, True, "utf8_text", "text"),
    MediaFormatSpec(".md", "text/markdown", True, True, "utf8_text", "text"),
    MediaFormatSpec(".csv", "text/csv", True, True, "utf8_text", "text"),
    MediaFormatSpec(".tsv", "text/tab-separated-values", True, True, "utf8_text", "text"),
    MediaFormatSpec(".json", "application/json", True, True, "utf8_text", "text"),
    MediaFormatSpec(".yaml", "application/yaml", True, True, "utf8_text", "text"),
    MediaFormatSpec(".yml", "application/yaml", True, True, "utf8_text", "text"),
    MediaFormatSpec(".xml", "application/xml", True, True, "utf8_text", "text"),
    MediaFormatSpec(".html", "text/html", True, True, "utf8_text", "text"),
    MediaFormatSpec(".svg", "image/svg+xml", True, True, "utf8_text", "text"),
    MediaFormatSpec(".sql", "application/sql", True, True, "utf8_text", "text"),
    MediaFormatSpec(".py", "text/x-python", True, True, "utf8_text", "text"),
    MediaFormatSpec(".js", "text/javascript", True, True, "utf8_text", "text"),
    MediaFormatSpec(".ts", "text/typescript", True, True, "utf8_text", "text"),
    MediaFormatSpec(".pdf", "application/pdf", True, True, "pdf", "text"),
    MediaFormatSpec(".docx", DOCX_MEDIA_TYPE, True, True, "office_zip", "text", office_required_entry="word/document.xml"),
    MediaFormatSpec(".xlsx", XLSX_MEDIA_TYPE, True, True, "office_zip", "text", office_required_entry="xl/workbook.xml"),
    MediaFormatSpec(".pptx", PPTX_MEDIA_TYPE, True, True, "office_zip", "text", office_required_entry="ppt/presentation.xml"),
    MediaFormatSpec(".zip", "application/zip", True, True, "zip", "none"),
    MediaFormatSpec(".png", "image/png", True, True, "image", "image", pillow_format="PNG"),
    MediaFormatSpec(".jpg", "image/jpeg", True, True, "image", "image", pillow_format="JPEG"),
    MediaFormatSpec(".jpeg", "image/jpeg", True, True, "image", "image", pillow_format="JPEG"),
    MediaFormatSpec(".webp", "image/webp", True, True, "image", "image", pillow_format="WEBP"),
)

# ── 高危可执行文件黑名单（上传与交付统一拦截） ──

BLOCKED_FILE_EXTENSIONS: frozenset[str] = frozenset({
    ".exe",
    ".dll",
    ".msi",
    ".msp",
    ".com",
    ".scr",
    ".cpl",
    ".pif",
    ".bat",
    ".cmd",
    ".vbs",
    ".vbe",
    ".jse",
    ".wsf",
    ".wsh",
    ".hta",
    ".lnk",
    ".ps1",
    ".psm1",
    ".psd1",
    ".reg",
    ".inf",
    ".app",
    ".dmg",
    ".pkg",
    ".iso",
    ".img",
    ".so",
    ".dylib",
    ".sys",
    ".drv",
    ".elf",
    ".deb",
    ".rpm",
    ".apk",
    ".ipa",
})

GENERATED_SKIP_EXTENSIONS: frozenset[str] = BLOCKED_FILE_EXTENSIONS | frozenset({
    ".tmp",
    ".temp",
    ".bak",
    ".swp",
    ".swo",
    ".pyc",
    ".pyo",
    ".lock",
    ".part",
    ".crdownload",
})

ZIP_MAX_ENTRIES = 5000
ZIP_MAX_UNCOMPRESSED_BYTES = 1024 * 1024 * 1024

# 仅允许安全非脚本类型走 disposition=inline 浏览器内联渲染，其余一律强制 attachment 防止存储型 XSS
SAFE_INLINE_MEDIA_TYPES: frozenset[str] = frozenset({
    "application/pdf",
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/gif",
    "text/plain",
    "text/markdown",
    "text/csv",
    "text/tab-separated-values",
    "application/json",
    "application/yaml",
})

MEDIA_FORMAT_REGISTRY: dict[str, MediaFormatSpec] = {spec.extension: spec for spec in _FORMAT_SPECS}
MEDIA_TYPES: dict[str, str] = {spec.extension: spec.media_type for spec in _FORMAT_SPECS if spec.allow_upload}
GENERATED_MEDIA_TYPES: dict[str, str] = {spec.extension: spec.media_type for spec in _FORMAT_SPECS if spec.allow_generated}
UTF8_TEXT_MEDIA_TYPES: frozenset[str] = frozenset(
    spec.media_type for spec in _FORMAT_SPECS if spec.validator_kind == "utf8_text" and spec.media_type != "text/html"
)
CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(
    spec.media_type for spec in _FORMAT_SPECS if spec.allow_upload and spec.context_mode == "text"
)
IMAGE_CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(spec.media_type for spec in _FORMAT_SPECS if spec.context_mode == "image")
GENERATED_CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(spec.media_type for spec in _FORMAT_SPECS if spec.context_mode == "text")


def upload_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return (settings if settings is not None else ArtifactStorageSettings()).upload_max_bytes


def image_upload_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    active = settings if settings is not None else ArtifactStorageSettings()
    return min(active.image_upload_max_bytes, active.upload_max_bytes)


def upload_limit_for_filename(filename: str, settings: ArtifactStorageSettings | None = None) -> int:
    suffix = Path(filename).suffix.lower()
    media_type = MEDIA_TYPES.get(suffix)
    if media_type in IMAGE_CONTEXT_MEDIA_TYPES:
        return image_upload_max_bytes(settings)
    return upload_max_bytes(settings)


def _guess_media_type(filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    spec = MEDIA_FORMAT_REGISTRY.get(suffix)
    if spec is not None:
        return spec.media_type
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or "application/octet-stream"


def is_generated_filename_allowed(filename: str) -> bool:
    """判断工作区输出文件名是否允许自动发布为交付物（拦截高危可执行文件、临时文件与无后缀二进制）。"""
    suffix = Path(filename).suffix.lower()
    return bool(suffix) and suffix not in GENERATED_SKIP_EXTENSIONS


def validate_upload_filename(filename: str) -> tuple[str, str]:
    """校验上传文件名安全性与高危可执行黑名单，返回规范化文件名及预期媒体类型。"""
    cleaned = filename.strip()
    if not cleaned or len(cleaned) > 255 or cleaned in {".", ".."}:
        raise ArtifactValidationError("文件名无效")
    if Path(cleaned).name != cleaned or any(ord(char) < 32 for char in cleaned) or "\\" in cleaned:
        raise ArtifactValidationError("文件名包含非法字符")
    suffix = Path(cleaned).suffix.lower()
    if suffix in BLOCKED_FILE_EXTENSIONS:
        raise ArtifactValidationError("不支持的文件格式")
    return cleaned, _guess_media_type(cleaned)


def generated_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    active = settings if settings is not None else ArtifactStorageSettings()
    return max(active.generated_max_bytes, active.upload_max_bytes)


def artifact_read_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return max(upload_max_bytes(settings), generated_max_bytes(settings))


def context_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return (settings if settings is not None else ArtifactStorageSettings()).attachment_context_max_bytes


# ── 可插拔 OCR 钩子（零耦合 providers） ──

DocumentOcrHook = Callable[[bytes, str], Awaitable[str | None]]
_DOCUMENT_OCR_HOOK: PluginSlot[DocumentOcrHook] = PluginSlot("artifacts.codecs.document_ocr_hook")


def register_document_ocr_hook(hook: DocumentOcrHook | None) -> None:
    _DOCUMENT_OCR_HOOK.set(hook)


def get_document_ocr_hook() -> DocumentOcrHook | None:
    return _DOCUMENT_OCR_HOOK.get()


# ── 纯数据结构 ──


class SlideContentRole(StrEnum):
    HEADING = "heading"
    TEXT = "text"
    TABLE = "table"
    NOTES = "notes"


@dataclass(frozen=True, slots=True)
class ParsedPptx:
    text: str
    blocks: list[dict[str, Any]]
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ExtractedSection:
    title: str
    char_start: int
    char_end: int
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "title": self.title,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExtractedSection:
        return cls(
            title=str(data["title"]),
            char_start=int(data["char_start"]),
            char_end=int(data["char_end"]),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(frozen=True, slots=True)
class ExtractedDocument:
    codec_version: int
    text: str
    sections: tuple[ExtractedSection, ...]
    total_chars: int
    truncated: bool
    outline: str
    warnings: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "codec_version": self.codec_version,
            "text": self.text,
            "sections": [s.to_dict() for s in self.sections],
            "total_chars": self.total_chars,
            "truncated": self.truncated,
            "outline": self.outline,
            "warnings": list(self.warnings),
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExtractedDocument:
        return cls(
            codec_version=int(data["codec_version"]),
            text=str(data["text"]),
            sections=tuple(ExtractedSection.from_dict(s) for s in (data.get("sections") or ())),
            total_chars=int(data["total_chars"]),
            truncated=bool(data.get("truncated", False)),
            outline=str(data.get("outline") or ""),
            warnings=tuple(str(w) for w in (data.get("warnings") or ())),
            metadata=dict(data.get("metadata") or {}),
        )


# ── 统一 Office ZIP 零解压结构校验（存储面）与宿主机解析单条目保护（消费面） ──


def _validate_office_zip_archive(archive: zipfile.ZipFile, *, required_entry: str | None = None) -> set[str]:
    """仅读取已打开 ZIP 的中央目录（零解压）：校验无重复路径、必需 OOXML 入口及安全卫生，返回条目名集合。"""
    infos = archive.infolist()
    names = {info.filename for info in infos}
    if len(names) != len(infos):
        raise ArtifactValidationError("Office 文件结构无效")
    if required_entry is not None and ("[Content_Types].xml" not in names or required_entry not in names):
        raise ArtifactValidationError("Office 文件结构无效")
    for info in infos:
        parts = Path(info.filename).parts
        if (
            info.filename.startswith("/")
            or ".." in parts
            or "\\" in info.filename
            or stat.S_ISLNK(info.external_attr >> 16)
            or "vbaproject.bin" in info.filename.lower()
            or info.flag_bits & 1
        ):
            raise ArtifactValidationError("Office 文件包含不允许的内容")
    return names


def _validate_office_zip_structure(
    source: Path | bytes,
    *,
    required_entry: str | None = None,
    guard_xml_entry: tuple[str, int, str] | None = None,
) -> None:
    """仅读取 ZIP 中央目录（零解压）：校验合法 ZIP 与 OOXML 结构卫生，并可选在同一次打开中保护单个宿主机 XML 条目。"""
    try:
        zip_input: Any = io.BytesIO(source) if isinstance(source, bytes) else source
        with zipfile.ZipFile(zip_input) as archive:
            _validate_office_zip_archive(archive, required_entry=required_entry)
            if guard_xml_entry is not None:
                entry_name, max_bytes, label = guard_xml_entry
                _guard_host_xml_entry(archive, entry_name, max_bytes=max_bytes, label=label)
    except ArtifactValidationError:
        raise
    except (zipfile.BadZipFile, RuntimeError, OSError, EOFError, zlib.error, NotImplementedError) as exc:
        raise ArtifactValidationError("Office 文件损坏或不可读取") from exc


def _guard_host_xml_entry(archive: zipfile.ZipFile, entry_name: str, *, max_bytes: int, label: str) -> None:
    """仅保护宿主机进程内即将整体加载为 DOM 的单个 XML 条目，不触碰无关媒体文件。"""
    try:
        info = archive.getinfo(entry_name)
    except KeyError:
        return
    if info.file_size > max_bytes:
        raise ArtifactValidationError(f"{label}体积超过宿主机解析安全限制，请通过代码沙箱按需读取")
    read_total = 0
    with archive.open(info) as stream:
        while chunk := stream.read(1024 * 1024):
            read_total += len(chunk)
            if read_total > max_bytes:
                raise ArtifactValidationError(f"{label}体积超过宿主机解析安全限制，请通过代码沙箱按需读取")


def _verify_png_chunks(path: Path, *, max_bytes: int = MAX_UPLOAD_IMAGE_BYTES) -> None:
    """流式校验 PNG 魔数与完整 chunk 链（包含合法 IEND 块），避免小文件 seek 报错或尾部填充误杀。"""
    file_size = path.stat().st_size
    if file_size < 24:
        raise ArtifactValidationError("PNG 文件损坏或缺少结束块")
    with path.open("rb") as stream:
        if stream.read(8) != b"\x89PNG\r\n\x1a\n":
            raise ArtifactValidationError("PNG 文件签名无效")
        found_iend = False
        while True:
            header = stream.read(8)
            if len(header) < 8:
                break
            length, chunk_type = struct.unpack(">I4s", header)
            if length > max_bytes:
                raise ArtifactValidationError("PNG 数据块异常")
            if chunk_type == b"IEND":
                if length != 0:
                    raise ArtifactValidationError("PNG 结束块无效")
                crc_bytes = stream.read(4)
                if len(crc_bytes) != 4 or crc_bytes != b"\xae\x42\x60\x82":
                    raise ArtifactValidationError("PNG 文件缺少结束块")
                found_iend = True
                break
            # 跳过 data + 4 字节 CRC
            skip = length + 4
            current_pos = stream.tell()
            if current_pos + skip > file_size:
                raise ArtifactValidationError("PNG 文件已截断")
            stream.seek(skip, os.SEEK_CUR)
        if not found_iend:
            raise ArtifactValidationError("PNG 文件缺少结束块")


def _validate_zip_archive(path: Path) -> None:
    """仅读取 ZIP 中央目录（零解压）：校验合法 ZIP 魔数、防 Zip Bomb（条目数与总解压体积）及路径穿越。"""
    try:
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            if len(infos) > ZIP_MAX_ENTRIES:
                raise ArtifactValidationError(f"ZIP 条目数量超过上限（{ZIP_MAX_ENTRIES}）")
            total_uncompressed = 0
            for info in infos:
                parts = Path(info.filename).parts
                if info.filename.startswith("/") or ".." in parts or "\\" in info.filename:
                    raise ArtifactValidationError("ZIP 文件包含非法路径")
                total_uncompressed += max(0, int(info.file_size))
                if total_uncompressed > ZIP_MAX_UNCOMPRESSED_BYTES:
                    raise ArtifactValidationError("ZIP 解压后总大小超过安全上限")
    except ArtifactValidationError:
        raise
    except (zipfile.BadZipFile, RuntimeError, OSError, EOFError, zlib.error, NotImplementedError) as exc:
        raise ArtifactValidationError("ZIP 文件损坏或不可读取") from exc


def validate_file(
    path: Path,
    filename: str,
    *,
    generated: bool = False,
    max_image_bytes: int | None = None,
) -> str:
    if not filename or len(filename) > 255 or filename in {".", ".."}:
        raise ArtifactValidationError("文件名无效")
    if Path(filename).name != filename or any(ord(char) < 32 for char in filename) or "\\" in filename:
        raise ArtifactValidationError("文件名包含非法字符")
    suffix = Path(filename).suffix.lower()
    if generated:
        if not is_generated_filename_allowed(filename):
            raise ArtifactValidationError("不支持的文件格式")
    elif suffix in BLOCKED_FILE_EXTENSIONS:
        raise ArtifactValidationError("不支持的文件格式")

    spec = MEDIA_FORMAT_REGISTRY.get(suffix)
    if spec is None:
        return _guess_media_type(filename)

    if spec.validator_kind == "utf8_text":
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeError as exc:
            raise ArtifactValidationError("文本文件必须使用 UTF-8 编码") from exc
        if "\x00" in content:
            raise ArtifactValidationError("文本文件包含二进制内容")
    elif spec.validator_kind == "pdf":
        file_size = path.stat().st_size
        with path.open("rb") as stream:
            if stream.read(5) != b"%PDF-":
                raise ArtifactValidationError("PDF 文件签名无效")
            stream.seek(max(0, file_size - 1024))
            if b"%%EOF" not in stream.read():
                raise ArtifactValidationError("PDF 文件缺少结束标记")
    elif spec.validator_kind == "image":
        image_limit = MAX_UPLOAD_IMAGE_BYTES if max_image_bytes is None else max_image_bytes
        if path.stat().st_size > image_limit:
            raise ArtifactTooLargeError(f"图片超过 {image_limit / (1024 * 1024):g} MiB")
        try:
            if spec.pillow_format == "PNG":
                _verify_png_chunks(path, max_bytes=image_limit)
            with Image.open(path) as image:
                if image.format != spec.pillow_format or getattr(image, "n_frames", 1) != 1:
                    raise ArtifactValidationError("图片格式与扩展名不一致")
                if not 1 <= image.width <= MAX_UPLOAD_IMAGE_DIMENSION or not 1 <= image.height <= MAX_UPLOAD_IMAGE_DIMENSION:
                    raise ArtifactValidationError("图片尺寸超过限制")
                image.load()
        except ArtifactValidationError:
            raise
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            raise ArtifactValidationError("图片损坏或不可读取") from exc
    elif spec.validator_kind == "office_zip":
        _validate_office_zip_structure(path, required_entry=spec.office_required_entry)
    elif spec.validator_kind == "zip":
        _validate_zip_archive(path)
    else:
        raise ArtifactValidationError("不支持的文件格式")
    return spec.media_type


# ── PPTX 统一解析器 ──


def _normalize_text(text: str) -> str:
    text = unicodedata.normalize("NFC", text.replace("\r\n", "\n").replace("\r", "\n"))
    return "\n".join(line.rstrip() for line in text.replace("\x00", "").splitlines()).strip()


class _SlideBuilder:
    def __init__(self) -> None:
        self.parts: list[str] = []
        self.blocks: list[dict[str, Any]] = []
        self.offset = 0
        self.metadata: dict[str, Any] = {"format": "pptx"}

    def append(self, text: str, source: dict[str, Any], *, heading: str | None = None, page: int | None = None) -> None:
        text = _normalize_text(text)
        if not text:
            return
        if len(text.encode()) > PPTX_MAX_SOURCE_BYTES or len(self.blocks) >= 10_000:
            raise ArtifactTooLargeError("PPTX 内容超过大小限制")
        if self.parts:
            self.parts.append("\n")
            self.offset += 1
        start = self.offset
        self.offset += len(text)
        if self.offset > PPTX_MAX_TEXT_CHARACTERS:
            raise ArtifactTooLargeError("PPTX 内容超过字符限制")
        self.parts.append(text)
        self.blocks.append(
            {
                "start": start,
                "end": self.offset,
                "page": page,
                "heading": heading[:512] if heading else None,
                "source_locator": source,
            }
        )

    def append_text(self, text: str, source: dict[str, Any], *, heading: str | None = None, page: int | None = None) -> None:
        text = _normalize_text(text)
        for start in range(0, len(text), 2000):
            self.append(text[start : start + 2000], dict(source), heading=heading, page=page)

    def finish(self) -> ParsedPptx:
        if not self.blocks:
            raise ArtifactValidationError("PPTX 没有可提取的文本")
        self.metadata["block_count"] = len(self.blocks)
        return ParsedPptx("".join(self.parts), self.blocks, self.metadata)


def _table_row_text(table: int, row: int, values: list[str], headers: list[str] | None = None) -> str:
    columns = []
    for index, value in enumerate(values, 1):
        label = f"列{index}"
        if headers is not None and len(headers) == len(values) and headers[index - 1]:
            label += f"（{headers[index - 1]}）"
        columns.append(f"{label}={value or '[空单元格]'}")
    return f"表{table}；行{row}；" + "；".join(columns)


def _read_pptx_xml(archive: zipfile.ZipFile, name: str):
    try:
        with archive.open(name) as stream:
            raw = stream.read(_HOST_XML_PART_MAX_BYTES + 1)
        if len(raw) > _HOST_XML_PART_MAX_BYTES:
            raise ArtifactValidationError("PPTX XML 超过安全读取限制")
        text = raw.decode("utf-8-sig")
        if "<!DOCTYPE" in text.upper() or "<!ENTITY" in text.upper():
            raise ArtifactValidationError("PPTX XML 结构无效")
        root = ET.fromstring(text)
        pending, count = [(root, 0)], 0
        while pending:
            node, depth = pending.pop()
            count += 1
            if count > PPTX_MAX_SOURCE_NODES or depth > 48:
                raise ArtifactValidationError("PPTX XML 超过节点限制")
            pending.extend((child, depth + 1) for child in node)
        return root
    except (KeyError, UnicodeError, ET.ParseError):
        raise ArtifactValidationError("PPTX XML 结构无效") from None


def _pptx_relationships(archive: zipfile.ZipFile, part: str, namelist_set: set[str]) -> dict[str, tuple[str, str]]:
    directory, filename = posixpath.split(part)
    relation_file = posixpath.join(directory, "_rels", filename + ".rels")
    if relation_file not in namelist_set:
        return {}
    result: dict[str, tuple[str, str]] = {}
    seen: set[str] = set()
    for row in _read_pptx_xml(archive, relation_file):
        identity = row.get("Id")
        if not identity or identity in seen:
            raise ArtifactValidationError("PPTX 关系表无效")
        seen.add(identity)
        target = row.get("Target", "")
        if row.get("TargetMode") == "External":
            continue
        resolved = posixpath.normpath(target.lstrip("/") if target.startswith("/") else posixpath.join(directory, target))
        if not target or ":" in target or "\\" in target or resolved.startswith("../") or resolved not in namelist_set:
            raise ArtifactValidationError("PPTX 关系目标无效")
        result[identity] = (row.get("Type", "").rsplit("/", 1)[-1], resolved)
    return result


def _shape_text(shape) -> str:
    parts = []
    for paragraph in shape.findall("./p:txBody/a:p", PPTX_NS):
        line = []
        for item in paragraph.iter():
            if item.tag == f"{{{DRAWING_NS}}}t":
                line.append(item.text or "")
            elif item.tag == f"{{{DRAWING_NS}}}br":
                line.append("\n")
        parts.append("".join(line))
    return _normalize_text("\n".join(parts))


def _shape_identity(shape) -> tuple[str, str | None, bool]:
    identity = shape.find(".//p:cNvPr", PPTX_NS)
    placeholder = shape.find(".//p:ph", PPTX_NS)
    return (
        identity.get("id", "") if identity is not None else "",
        placeholder.get("type", "body") if placeholder is not None else None,
        identity is not None and identity.get("hidden") in {"1", "true"},
    )


def _iter_shapes(tree):
    for shape in tree:
        if _shape_identity(shape)[2]:
            continue
        if shape.tag == f"{{{PRESENTATION_NS}}}grpSp":
            yield from _iter_shapes(shape)
        elif shape.tag in {f"{{{PRESENTATION_NS}}}sp", f"{{{PRESENTATION_NS}}}graphicFrame"}:
            yield shape


def _collect_slide_units(root, builder: _SlideBuilder, page: int, title: str, *, notes: bool = False) -> None:
    tree = root.find("./p:cSld/p:spTree", PPTX_NS)
    if tree is None:
        return
    table_number = 0
    for shape in _iter_shapes(tree):
        identity, placeholder, hidden = _shape_identity(shape)
        if hidden or placeholder in EXCLUDED_PLACEHOLDERS or (notes and placeholder == "sldImg"):
            continue
        role = SlideContentRole.NOTES if notes else SlideContentRole.HEADING if placeholder in {"title", "ctrTitle"} else SlideContentRole.TEXT
        source: dict[str, Any] = {
            "kind": "slide",
            "format": "pptx",
            "slide": page,
            "slide_title": title,
            "shape_id": identity,
            "role": role,
            "reading_order": "shape-tree",
        }
        text = _shape_text(shape)
        if text:
            builder.append_text(text, source, heading=f"第 {page} 页 · {title}" + (" · 演讲者备注" if notes else ""), page=page)
        for table in shape.findall(".//a:tbl", PPTX_NS):
            table_number += 1
            rows = table.findall("a:tr", PPTX_NS)
            if len(rows) > 2000:
                raise ArtifactValidationError("PPTX 表格行数超过限制")
            properties = table.find("a:tblPr", PPTX_NS)
            has_header = properties is not None and properties.get("firstRow") in {"1", "true"}
            headers = None
            for number, row in enumerate(rows, 1):
                cells = row.findall("a:tc", PPTX_NS)
                if len(cells) > 128:
                    raise ArtifactValidationError("PPTX 表格列数超过限制")
                values = [
                    "\n".join("".join(item.text or "" for item in paragraph.findall(".//a:t", PPTX_NS)) for paragraph in cell.findall(".//a:p", PPTX_NS))
                    for cell in cells
                ]
                if not any(values):
                    continue
                locator = {
                    **source,
                    "role": SlideContentRole.NOTES if notes else SlideContentRole.TABLE,
                    "table": table_number,
                    "row": number,
                    "merged_cells": any(
                        cell.get("gridSpan", "1") != "1"
                        or cell.get("rowSpan", "1") != "1"
                        or cell.get("hMerge") in {"1", "true"}
                        or cell.get("vMerge") in {"1", "true"}
                        for cell in cells
                    ),
                }
                if number == 1 and has_header and not locator["merged_cells"]:
                    headers = values
                row_text = _table_row_text(table_number, number, values, headers if number > 1 and not locator["merged_cells"] else None)
                builder.append(row_text, locator, heading=f"第 {page} 页 · {title}" + (" · 演讲者备注" if notes else ""), page=page)


def parse_pptx_slides(content: bytes) -> ParsedPptx:
    builder = _SlideBuilder()
    hidden = notes_count = unsupported = 0
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            namelist_set = _validate_office_zip_archive(archive, required_entry="ppt/presentation.xml")
            presentation = "ppt/presentation.xml"
            slides = _read_pptx_xml(archive, presentation).findall("./p:sldIdLst/p:sldId", PPTX_NS)
            if not slides:
                raise ArtifactValidationError("PPTX 缺少幻灯片内容")
            if len(slides) > 200:
                raise ArtifactValidationError("PPTX 幻灯片页数超过限制")
            relationships = _pptx_relationships(archive, presentation, namelist_set)
            for page, slide in enumerate(slides, 1):
                relation = relationships.get(slide.get(f"{{{RELATIONSHIP_NS}}}id", ""))
                if relation is None or relation[0] != "slide":
                    raise ArtifactValidationError("PPTX 幻灯片引用无效")
                root = _read_pptx_xml(archive, relation[1])
                if root.tag != f"{{{PRESENTATION_NS}}}sld":
                    raise ArtifactValidationError("PPTX 幻灯片结构无效")
                if root.get("show", "1") in {"0", "false"}:
                    hidden += 1
                    continue
                title = ""
                tree = root.find("./p:cSld/p:spTree", PPTX_NS)
                if tree is not None:
                    for shape in _iter_shapes(tree):
                        _, placeholder, excluded = _shape_identity(shape)
                        if not excluded and placeholder in {"title", "ctrTitle"}:
                            title = _shape_text(shape)[:512]
                            break
                _collect_slide_units(root, builder, page, title or "未命名幻灯片")
                unsupported += len(root.findall(".//p:pic", PPTX_NS)) + len(root.findall(".//a:graphicData", PPTX_NS)) - len(root.findall(".//a:tbl", PPTX_NS))
                for kind, target in _pptx_relationships(archive, relation[1], namelist_set).values():
                    if kind == "notesSlide":
                        beginning = len(builder.blocks)
                        notes_root = _read_pptx_xml(archive, target)
                        if notes_root.tag != f"{{{PRESENTATION_NS}}}notes":
                            raise ArtifactValidationError("PPTX 备注结构无效")
                        _collect_slide_units(notes_root, builder, page, title or "未命名幻灯片", notes=True)
                        notes_count += len(builder.blocks) - beginning
    except ArtifactValidationError:
        raise
    except (zipfile.BadZipFile, OSError, RuntimeError, EOFError, zlib.error, NotImplementedError):
        raise ArtifactValidationError("PPTX 文件损坏或无法解析") from None
    builder.metadata.update(
        {
            "slide_count": len(slides),
            "hidden_slides": hidden,
            "notes_blocks": notes_count,
            "unsupported_visual_objects": unsupported,
            "reading_order": "shape-tree",
            "warnings": ["图片、图表及嵌入对象不作语义识别；复杂版面按对象顺序提取，请核对原文件。"],
        }
    )
    return builder.finish()


# ── 统一文本提取与渐进披露 ──


class _HTMLText(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines: list[str] = []
        self.skip = 0

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in {"script", "style"}:
            self.skip += 1
        elif tag in {"p", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6"}:
            self.lines.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style"} and self.skip:
            self.skip -= 1
        elif tag in {"p", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6"}:
            self.lines.append("\n")

    def handle_data(self, data: str) -> None:
        if not self.skip:
            self.lines.append(data)


def _iter_docx_blocks(content: bytes) -> Iterator[Paragraph | Table]:
    _validate_office_zip_structure(
        content,
        required_entry="word/document.xml",
        guard_xml_entry=("word/document.xml", _HOST_DOM_XML_MAX_BYTES, "DOCX 正文 XML"),
    )
    document = Document(io.BytesIO(content))
    yield from document.iter_inner_content()


def _collect_bounded_lines(lines: Iterable[str], *, max_bytes: int) -> tuple[str, bool]:
    collected: list[str] = []
    size = 0
    truncated = False
    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        added = len(line.encode("utf-8")) + (1 if collected else 0)
        if size + added > max_bytes:
            truncated = True
            break
        size += added
        collected.append(line)
    if not collected:
        raise ArtifactValidationError("文档没有可提取的文本")
    return "\n".join(collected), truncated


NO_TEXT_LAYER_PDF_NOTICE = (
    "该 PDF 未检测到可提取文字层（可能为扫描件或纯图片），当前未配置外部 OCR 服务。"
    "若当前模型支持视觉能力且具备代码沙箱，可通过 execute_python 使用 pymupdf (fitz) 读取 sandbox_path 并将所需页面渲染为 PNG 保存到 /workspace/，"
    "再调用 read_workspace_file 查看图片内容；"
    "若当前模型不支持视觉能力且无 OCR 工具，请勿编造内容，应如实告知用户这是扫描件 PDF 并说明当前模型限制。"
)


def is_no_text_layer_pdf(metadata: dict[str, Any] | None) -> bool:
    """判断提取结果是否为无文字层且未经 OCR 兜底的扫描件 PDF。"""
    return bool(metadata) and metadata.get("has_text_layer") is False and not metadata.get("ocr_fallback")


def build_no_text_layer_pdf_fields(
    *,
    sandbox_path: str,
    outline: str | None = None,
    warnings: Sequence[str] = (),
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """生成无文字层扫描件 PDF 的统一结构化提示字段（供上下文注入与 read_session_file 共享）。"""
    fields: dict[str, Any] = {"status": "no_text_layer"}
    if metadata:
        if metadata.get("total_pages") is not None:
            fields["total_pages"] = metadata["total_pages"]
        if metadata.get("embedded_images") is not None:
            fields["embedded_images"] = metadata["embedded_images"]
    if outline:
        fields["outline"] = outline
    if warnings:
        fields["warnings"] = list(warnings)
    fields["sandbox_path"] = sandbox_path
    fields["notice"] = NO_TEXT_LAYER_PDF_NOTICE
    return fields


def _open_pdf_document(content: bytes) -> pymupdf.Document:
    """使用 PyMuPDF 打开内存 PDF，自动解锁空用户密码的权限保护，精准区分损坏与打开密码。"""
    try:
        doc = pymupdf.open(stream=content, filetype="pdf")
    except Exception as exc:  # noqa: BLE001 - 统一归类底层 MuPDF 损坏文件异常
        raise ArtifactValidationError("PDF 文件损坏或无法解析") from exc
    try:
        if doc.needs_pass:
            if not doc.authenticate(""):
                raise ArtifactValidationError("PDF 已设置打开密码，暂不支持直接读取，请先解密后再上传")
        if doc.page_count < 1:
            raise ArtifactValidationError("PDF 文件为空（无有效页面）")
    except Exception:
        doc.close()
        raise
    return doc


def extract_document(
    content: bytes,
    media_type: str,
    *,
    max_bytes: int | None = None,
) -> ExtractedDocument:
    """统一提取文档正文与结构大纲，对超长文档采用有界渐进披露而非硬拒绝。"""
    limit = context_max_bytes() if max_bytes is None else max_bytes
    sections: list[ExtractedSection] = []
    warnings: list[str] = []
    metadata: dict[str, Any] = {"media_type": media_type}

    if media_type in UTF8_TEXT_MEDIA_TYPES:
        decoded = content.decode("utf-8")
        text, truncated = _collect_bounded_lines(decoded.splitlines(), max_bytes=limit)
        outline = f"文本文件（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）"
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="正文", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=outline,
            warnings=tuple(warnings),
            metadata=metadata,
        )

    if media_type == "text/html":
        parser = _HTMLText()
        parser.feed(content.decode("utf-8"))
        text, truncated = _collect_bounded_lines("".join(parser.lines).splitlines(), max_bytes=limit)
        outline = f"HTML 文档（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）"
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="HTML 正文", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=outline,
            warnings=tuple(warnings),
            metadata=metadata,
        )

    if media_type == PPTX_MEDIA_TYPE:
        parsed = parse_pptx_slides(content)
        lines: list[str] = ["PPTX 内容提取：按对象顺序读取可见页；图片、图表及嵌入对象未作语义识别。"]
        if parsed.metadata.get("hidden_slides"):
            lines.append("隐藏幻灯片已排除。")
        heading = None
        for block in parsed.blocks:
            if block["heading"] != heading:
                heading = block["heading"]
                if heading:
                    lines.append(heading)
            lines.extend(parsed.text[block["start"] : block["end"]].splitlines())
        text, truncated = _collect_bounded_lines(lines, max_bytes=limit)
        metadata.update(parsed.metadata)
        outline = f"PPTX 演示文稿（共 {parsed.metadata.get('slide_count', 0)} 页，{len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）"
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=tuple(sections),
            total_chars=len(text),
            truncated=truncated,
            outline=outline,
            warnings=tuple(parsed.metadata.get("warnings") or ()),
            metadata=metadata,
        )

    if media_type == "application/pdf":
        with _open_pdf_document(content) as doc:
            total_pages = doc.page_count
            truncated = total_pages > MAX_PROGRESSIVE_PDF_PAGES
            parts: list[str] = []
            used_bytes = 0
            char_cursor = 0
            extracted_pages = 0
            embedded_images = 0
            no_text_pages: list[int] = []

            for page_idx in range(min(total_pages, MAX_PROGRESSIVE_PDF_PAGES)):
                idx = page_idx + 1
                page = doc.load_page(page_idx)
                try:
                    embedded_images += len(page.get_images(full=False))
                except Exception:  # noqa: BLE001 - 单页图像统计失败不阻断正文抽取
                    pass
                try:
                    page_text = (page.get_text("text") or "").strip()
                except Exception as exc:  # noqa: BLE001
                    raise ArtifactValidationError("PDF 文件无法提取文本") from exc
                cleaned_lines = [ln.strip() for ln in page_text.splitlines() if ln.strip()]
                if not cleaned_lines:
                    no_text_pages.append(idx)
                    continue
                block_text = "\n".join(cleaned_lines)
                added = len(block_text.encode("utf-8")) + (1 if parts else 0)
                if used_bytes + added > limit:
                    truncated = True
                    break
                if parts:
                    char_cursor += 1
                sec_start = char_cursor
                parts.append(block_text)
                used_bytes += added
                char_cursor += len(block_text)
                extracted_pages += 1
                sections.append(ExtractedSection(title=f"第 {idx} 页", char_start=sec_start, char_end=char_cursor, metadata={"page": idx}))

        if not parts:
            metadata.update(
                {
                    "total_pages": total_pages,
                    "extracted_pages": 0,
                    "embedded_images": embedded_images,
                    "has_text_layer": False,
                }
            )
            outline = f"PDF 文档（共 {total_pages} 页，未检测到可提取文字层，内嵌图像 {embedded_images} 张）"
            return ExtractedDocument(
                codec_version=CODEC_VERSION,
                text="",
                sections=(),
                total_chars=0,
                truncated=False,
                outline=outline,
                warnings=("该 PDF 未检测到可提取文字层（可能为扫描件或纯图片），当前未配置外部 OCR 服务。",),
                metadata=metadata,
            )

        text = "\n".join(parts)
        metadata.update(
            {
                "total_pages": total_pages,
                "extracted_pages": extracted_pages,
                "embedded_images": embedded_images,
                "has_text_layer": True,
            }
        )
        if no_text_pages:
            metadata["no_text_pages"] = no_text_pages[:20]
            warnings.append(
                f"其中 {len(no_text_pages)} 页未检测到可提取文字层（可能为扫描图或纯图片页）；如需查看原图细节，视觉模型可在沙箱使用 pymupdf 渲染页面查看。"
            )
        if truncated:
            warnings.append(f"PDF 共 {total_pages} 页，已提取前 {extracted_pages} 页正文；完整内容请通过分页读取或沙箱分析。")
        outline = f"PDF 文档（共 {total_pages} 页，已提取 {extracted_pages} 页，{len(text)} 字符" + ("，已截断" if truncated else "") + "）"
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=tuple(sections),
            total_chars=len(text),
            truncated=truncated,
            outline=outline,
            warnings=tuple(warnings),
            metadata=metadata,
        )

    if media_type == DOCX_MEDIA_TYPE:
        def _docx_lines() -> Iterator[str]:
            for block in _iter_docx_blocks(content):
                if isinstance(block, Paragraph):
                    yield block.text
                elif isinstance(block, Table):
                    for row in block.rows:
                        yield "\t".join(cell.text for cell in row.cells)

        text, truncated = _collect_bounded_lines(_docx_lines(), max_bytes=limit)
        outline = f"DOCX 文档（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）"
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="DOCX 正文", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=outline,
            warnings=tuple(warnings),
            metadata=metadata,
        )

    if media_type == XLSX_MEDIA_TYPE:
        _validate_office_zip_structure(
            content,
            required_entry="xl/workbook.xml",
            guard_xml_entry=("xl/sharedStrings.xml", _HOST_DOM_XML_MAX_BYTES, "XLSX 共享字符串表"),
        )
        workbook = load_workbook(io.BytesIO(content), read_only=True, data_only=True, keep_links=False)
        try:
            total_sheets = len(workbook.worksheets)
            if total_sheets < 1:
                raise ArtifactValidationError("工作簿不包含有效工作表")

            truncated = total_sheets > MAX_PROGRESSIVE_XLSX_SHEETS
            parts: list[str] = []
            used_bytes = 0
            char_cursor = 0
            sheet_summaries: list[str] = []

            for sheet in workbook.worksheets[:MAX_PROGRESSIVE_XLSX_SHEETS]:
                sheet_lines: list[str] = [f"[工作表: {sheet.title}]"]
                non_empty_rows = 0
                header_preview = ""
                for row in sheet.iter_rows(values_only=True):
                    # 裁剪尾部连续空单元格，彻底免疫 Excel 整列带格式导致的 phantom max_row/max_col 膨胀
                    trimmed = list(row[: MAX_PROGRESSIVE_XLSX_COLS + 1])
                    while trimmed and trimmed[-1] is None:
                        trimmed.pop()
                    if not trimmed:
                        continue
                    if len(trimmed) > MAX_PROGRESSIVE_XLSX_COLS:
                        trimmed = trimmed[:MAX_PROGRESSIVE_XLSX_COLS]
                        truncated = True
                    non_empty_rows += 1
                    if non_empty_rows > MAX_PROGRESSIVE_XLSX_ROWS_PER_SHEET:
                        truncated = True
                        break
                    line = "\t".join("" if value is None else str(value) for value in trimmed)
                    if non_empty_rows == 1:
                        header_preview = line[:120]
                    sheet_lines.append(line)

                block_text = "\n".join(sheet_lines)
                added = len(block_text.encode("utf-8")) + (1 if parts else 0)
                if used_bytes + added > limit:
                    # 仅追加到字节预算内
                    remaining = limit - used_bytes - (1 if parts else 0)
                    if remaining > 32:
                        partial_lines: list[str] = []
                        cur = 0
                        for sl in sheet_lines:
                            sl_bytes = len(sl.encode("utf-8")) + (1 if partial_lines else 0)
                            if cur + sl_bytes > remaining:
                                break
                            partial_lines.append(sl)
                            cur += sl_bytes
                        if partial_lines:
                            part_str = "\n".join(partial_lines)
                            if parts:
                                char_cursor += 1
                            parts.append(part_str)
                            used_bytes += cur + (1 if len(parts) > 1 else 0)
                            char_cursor += len(part_str)
                    truncated = True
                    sheet_summaries.append(f"{sheet.title}({non_empty_rows}行,截断)")
                    break

                if parts:
                    char_cursor += 1
                sec_start = char_cursor
                parts.append(block_text)
                used_bytes += added
                char_cursor += len(block_text)
                sheet_summaries.append(f"{sheet.title}({non_empty_rows}行)")
                sections.append(
                    ExtractedSection(
                        title=sheet.title,
                        char_start=sec_start,
                        char_end=char_cursor,
                        metadata={"sheet": sheet.title, "rows": non_empty_rows, "header": header_preview},
                    )
                )

            if not parts:
                raise ArtifactValidationError("文档没有可提取的文本")
            text = "\n".join(parts)
            metadata.update({"total_sheets": total_sheets, "sheets": sheet_summaries})
            if truncated:
                warnings.append(f"XLSX 共 {total_sheets} 个工作表，内容已按预算提取；完整数据分析请挂载沙箱使用 Python 处理。")
            outline = f"XLSX 工作簿（{', '.join(sheet_summaries)}，{len(text)} 字符" + ("，已截断" if truncated else "") + "）"
            return ExtractedDocument(
                codec_version=CODEC_VERSION,
                text=text,
                sections=tuple(sections),
                total_chars=len(text),
                truncated=truncated,
                outline=outline,
                warnings=tuple(warnings),
                metadata=metadata,
            )
        finally:
            workbook.close()

    raise ArtifactValidationError("附件格式不能作为模型文本上下文")


def _build_ocr_document(
    ocr_text: str,
    media_type: str,
    *,
    max_bytes: int | None,
    base_metadata: dict[str, Any] | None = None,
) -> ExtractedDocument:
    cleaned = ocr_text.strip()
    limit = context_max_bytes() if max_bytes is None else max_bytes
    encoded = cleaned.encode("utf-8")
    truncated = len(encoded) > limit
    if truncated:
        cleaned = encoded[:limit].decode("utf-8", errors="ignore")
    meta = dict(base_metadata or {})
    meta.update({"media_type": media_type, "has_text_layer": False, "ocr_fallback": True})
    return ExtractedDocument(
        codec_version=CODEC_VERSION,
        text=cleaned,
        sections=(ExtractedSection(title="OCR 识别正文", char_start=0, char_end=len(cleaned)),),
        total_chars=len(cleaned),
        truncated=truncated,
        outline=f"PDF（OCR 识别，共 {len(cleaned)} 字符）",
        warnings=("原始 PDF 无可选中文字层，已通过内网 OCR 识别提取。",),
        metadata=meta,
    )


async def extract_document_async(
    content: bytes,
    media_type: str,
    *,
    max_bytes: int | None = None,
) -> ExtractedDocument:
    """异步提取文档；当 PDF 无可提取文字且已注册外部 OCR 钩子时自动降级调用 OCR。"""
    doc = await asyncio.to_thread(extract_document, content, media_type, max_bytes=max_bytes)
    if media_type == "application/pdf" and is_no_text_layer_pdf(doc.metadata):
        ocr_hook = get_document_ocr_hook()
        if ocr_hook is not None:
            ocr_text = await ocr_hook(content, media_type)
            if ocr_text and ocr_text.strip():
                return _build_ocr_document(ocr_text, media_type, max_bytes=max_bytes, base_metadata=doc.metadata)
    return doc


# ── 动态视觉图片派生（剥离 EXIF + 自动缩略） ──


def normalize_image_for_vision(
    content: bytes,
    media_type: str,
    *,
    max_bytes: int = MAX_IMAGE_BYTES,
    max_dimension: int = MAX_VISION_IMAGE_DIMENSION,
) -> tuple[str, bytes]:
    """剥离全部元数据并按视觉模型预算动态缩略/重编码，返回 (target_media_type, clean_bytes)。"""
    expected_fmt = {"image/png": "PNG", "image/jpeg": "JPEG", "image/webp": "WEBP"}.get(media_type)
    if expected_fmt is None:
        raise ArtifactValidationError("不支持的图片格式")
    with Image.open(io.BytesIO(content)) as image:
        if image.format != expected_fmt or getattr(image, "n_frames", 1) != 1:
            raise ArtifactValidationError("图片格式无效")
        if not 1 <= image.width <= MAX_UPLOAD_IMAGE_DIMENSION or not 1 <= image.height <= MAX_UPLOAD_IMAGE_DIMENSION:
            raise ArtifactValidationError("图片尺寸无效")
        rgb = image.convert("RGB")
        if rgb.width > max_dimension or rgb.height > max_dimension:
            rgb.thumbnail((max_dimension, max_dimension), Image.Resampling.LANCZOS)

        # WebP 统一转为 PNG/JPEG 保证所有多模态视觉网关兼容
        out_format = "PNG" if expected_fmt == "PNG" else "JPEG"
        out_media = "image/png" if out_format == "PNG" else "image/jpeg"

        output = io.BytesIO()
        save_kwargs: dict[str, Any] = {"format": out_format}
        if out_format == "JPEG":
            save_kwargs["quality"] = 88
            save_kwargs["optimize"] = True
        rgb.save(output, **save_kwargs)

        # 若仍超字节预算，优先改 JPEG 质量降档再按 0.75 倍率缩略
        if output.tell() > max_bytes:
            out_format = "JPEG"
            out_media = "image/jpeg"
            for quality in (82, 72, 60):
                output = io.BytesIO()
                rgb.save(output, format="JPEG", quality=quality, optimize=True)
                if output.tell() <= max_bytes:
                    break
            while output.tell() > max_bytes and min(rgb.width, rgb.height) > 256:
                rgb = rgb.resize((max(1, int(rgb.width * 0.75)), max(1, int(rgb.height * 0.75))), Image.Resampling.LANCZOS)
                output = io.BytesIO()
                rgb.save(output, format="JPEG", quality=72, optimize=True)
        if output.tell() > max_bytes:
            raise ArtifactTooLargeError("图片编码超过限制")
        return out_media, output.getvalue()
