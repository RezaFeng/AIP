# -*- coding: utf-8 -*-
"""纯零数据库内容编解码引擎：SSOT 格式注册表、魔数/ZIP 炸弹校验、原生文档纯文本提取与动态视觉缩放。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from html.parser import HTMLParser
import io
import mimetypes
import os
from pathlib import Path
import stat
import struct
from typing import Any
import zipfile
import zlib

from docx import Document
from docx.table import Table
from docx.text.paragraph import Paragraph
from openpyxl import load_workbook
from PIL import Image, UnidentifiedImageError
from pptx import Presentation
from pptx.enum.shapes import MSO_SHAPE_TYPE
import pymupdf

from app.core.registry import PluginSlot
from app.core.settings import MAX_UPLOAD_FILES, ArtifactStorageSettings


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
    """当前操作不支持该文件媒体类型。"""


CODEC_VERSION = 5
VISION_CODEC_VERSION = 1

MAX_FILES = MAX_UPLOAD_FILES
MAX_IMAGE_BYTES = 2 * 1024 * 1024
MAX_UPLOAD_IMAGE_BYTES = 20 * 1024 * 1024
MAX_VISION_IMAGE_DIMENSION = 2048
MAX_UPLOAD_IMAGE_DIMENSION = 8192

_HOST_XML_PART_MAX_BYTES = 16 * 1024 * 1024
_HOST_DOM_XML_MAX_BYTES = 64 * 1024 * 1024

DOCX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PPTX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.presentationml.presentation"

MAX_PROGRESSIVE_PDF_PAGES = 500
MAX_PROGRESSIVE_PPTX_SLIDES = 200
MAX_PROGRESSIVE_XLSX_SHEETS = 20
MAX_PROGRESSIVE_XLSX_ROWS_PER_SHEET = 10_000
MAX_PROGRESSIVE_XLSX_COLS = 128

ZIP_MAX_ENTRIES = 5000
ZIP_MAX_UNCOMPRESSED_BYTES = 1024 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class MediaFormatSpec:
    extension: str
    media_type: str
    allow_upload: bool
    allow_generated: bool
    validator_kind: str
    context_mode: str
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

BLOCKED_FILE_EXTENSIONS: frozenset[str] = frozenset(
    {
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
    }
)

GENERATED_SKIP_EXTENSIONS: frozenset[str] = BLOCKED_FILE_EXTENSIONS | frozenset(
    {".tmp", ".temp", ".bak", ".swp", ".swo", ".pyc", ".pyo", ".lock", ".part", ".crdownload"}
)

SAFE_INLINE_MEDIA_TYPES: frozenset[str] = frozenset(
    {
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
    }
)

MEDIA_FORMAT_REGISTRY: dict[str, MediaFormatSpec] = {spec.extension: spec for spec in _FORMAT_SPECS}
MEDIA_TYPES: dict[str, str] = {spec.extension: spec.media_type for spec in _FORMAT_SPECS if spec.allow_upload}
GENERATED_MEDIA_TYPES: dict[str, str] = {spec.extension: spec.media_type for spec in _FORMAT_SPECS if spec.allow_generated}
UTF8_TEXT_MEDIA_TYPES: frozenset[str] = frozenset(
    spec.media_type for spec in _FORMAT_SPECS if spec.validator_kind == "utf8_text" and spec.media_type != "text/html"
)
CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(spec.media_type for spec in _FORMAT_SPECS if spec.allow_upload and spec.context_mode == "text")
IMAGE_CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(spec.media_type for spec in _FORMAT_SPECS if spec.context_mode == "image")
GENERATED_CONTEXT_MEDIA_TYPES: frozenset[str] = frozenset(spec.media_type for spec in _FORMAT_SPECS if spec.context_mode == "text")


def upload_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return (settings if settings is not None else ArtifactStorageSettings()).upload_max_bytes


def image_upload_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    active = settings if settings is not None else ArtifactStorageSettings()
    return min(active.image_upload_max_bytes, active.upload_max_bytes)


def upload_limit_for_filename(filename: str, settings: ArtifactStorageSettings | None = None) -> int:
    suffix = Path(filename).suffix.lower()
    return image_upload_max_bytes(settings) if MEDIA_TYPES.get(suffix) in IMAGE_CONTEXT_MEDIA_TYPES else upload_max_bytes(settings)


def _guess_media_type(filename: str) -> str:
    spec = MEDIA_FORMAT_REGISTRY.get(Path(filename).suffix.lower())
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
    if Path(cleaned).suffix.lower() in BLOCKED_FILE_EXTENSIONS:
        raise ArtifactValidationError("不支持的文件格式")
    return cleaned, _guess_media_type(cleaned)


def generated_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    active = settings if settings is not None else ArtifactStorageSettings()
    return max(active.generated_max_bytes, active.upload_max_bytes)


def artifact_read_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return max(upload_max_bytes(settings), generated_max_bytes(settings))


def context_max_bytes(settings: ArtifactStorageSettings | None = None) -> int:
    return (settings if settings is not None else ArtifactStorageSettings()).attachment_context_max_bytes


DocumentOcrHook = Callable[[bytes, str], Awaitable[str | None]]
_DOCUMENT_OCR_HOOK: PluginSlot[DocumentOcrHook] = PluginSlot("artifacts.codecs.document_ocr_hook")


def register_document_ocr_hook(hook: DocumentOcrHook | None) -> None:
    _DOCUMENT_OCR_HOOK.set(hook)


def get_document_ocr_hook() -> DocumentOcrHook | None:
    return _DOCUMENT_OCR_HOOK.get()


@dataclass(frozen=True, slots=True)
class ExtractedSection:
    title: str
    char_start: int
    char_end: int
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"title": self.title, "char_start": self.char_start, "char_end": self.char_end, "metadata": self.metadata}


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


def _guard_xml_entry(archive: zipfile.ZipFile, entry_name: str, *, max_bytes: int, label: str) -> None:
    try:
        info = archive.getinfo(entry_name)
    except KeyError:
        return
    if info.file_size > max_bytes:
        raise ArtifactValidationError(f"{label}体积超过宿主机解析安全限制，请通过代码沙箱按需读取")
    total = 0
    with archive.open(info) as stream:
        while chunk := stream.read(1024 * 1024):
            total += len(chunk)
            if total > max_bytes:
                raise ArtifactValidationError(f"{label}体积超过宿主机解析安全限制，请通过代码沙箱按需读取")


def _validate_office_zip_structure(
    source: Path | bytes,
    *,
    required_entry: str,
    guard_xml_entry: tuple[str, int, str] | None = None,
    guard_xml_prefixes: tuple[tuple[str, int, str], ...] = (),
) -> None:
    """仅读取 ZIP 中央目录（零解压）：校验无重复条目、必需入口、无宏/加密/符号链接/路径穿越及可选单 XML 条目体积保护。"""
    try:
        zip_input: Any = io.BytesIO(source) if isinstance(source, bytes) else source
        with zipfile.ZipFile(zip_input) as archive:
            infos = archive.infolist()
            names = {info.filename for info in infos}
            if len(names) != len(infos) or "[Content_Types].xml" not in names or required_entry not in names:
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
            if guard_xml_entry is not None:
                entry_name, max_bytes, label = guard_xml_entry
                _guard_xml_entry(archive, entry_name, max_bytes=max_bytes, label=label)
            for prefix, max_bytes, label in guard_xml_prefixes:
                for info in infos:
                    if info.filename.startswith(prefix) and info.filename.endswith(".xml"):
                        _guard_xml_entry(archive, info.filename, max_bytes=max_bytes, label=label)
    except ArtifactValidationError:
        raise
    except (zipfile.BadZipFile, RuntimeError, OSError, EOFError, zlib.error, NotImplementedError) as exc:
        raise ArtifactValidationError("Office 文件损坏或不可读取") from exc


def _verify_png_chunks(path: Path, *, max_bytes: int = MAX_UPLOAD_IMAGE_BYTES) -> None:
    """流式校验 PNG 魔数与完整 chunk 链（包含合法 IEND 块）。"""
    file_size = path.stat().st_size
    if file_size < 24:
        raise ArtifactValidationError("PNG 文件损坏或缺少结束块")
    with path.open("rb") as stream:
        if stream.read(8) != b"\x89PNG\r\n\x1a\n":
            raise ArtifactValidationError("PNG 文件签名无效")
        found_iend = False
        while len(header := stream.read(8)) == 8:
            length, chunk_type = struct.unpack(">I4s", header)
            if length > max_bytes:
                raise ArtifactValidationError("PNG 数据块异常")
            if chunk_type == b"IEND":
                if length != 0 or stream.read(4) != b"\xae\x42\x60\x82":
                    raise ArtifactValidationError("PNG 文件缺少结束块")
                found_iend = True
                break
            skip = length + 4
            if stream.tell() + skip > file_size:
                raise ArtifactValidationError("PNG 文件已截断")
            stream.seek(skip, os.SEEK_CUR)
        if not found_iend:
            raise ArtifactValidationError("PNG 文件缺少结束块")


def _validate_zip_archive(path: Path) -> None:
    """仅读取 ZIP 中央目录（零解压）：防 Zip Bomb（条目数与总解压体积）及路径穿越。"""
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


def validate_file(path: Path, filename: str, *, generated: bool = False, max_image_bytes: int | None = None) -> str:
    """统一魔数、结构与 ZIP 炸弹安全校验，返回服务端核验后的媒体类型。"""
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
        assert spec.office_required_entry is not None
        _validate_office_zip_structure(path, required_entry=spec.office_required_entry)
    elif spec.validator_kind == "zip":
        _validate_zip_archive(path)
    else:
        raise ArtifactValidationError("不支持的文件格式")
    return spec.media_type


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
    """生成无文字层扫描件 PDF 的统一结构化提示字段。"""
    fields: dict[str, Any] = {"status": "no_text_layer"}
    if metadata:
        for key in ("total_pages", "embedded_images"):
            if metadata.get(key) is not None:
                fields[key] = metadata[key]
    if outline:
        fields["outline"] = outline
    if warnings:
        fields["warnings"] = list(warnings)
    fields["sandbox_path"] = sandbox_path
    fields["notice"] = NO_TEXT_LAYER_PDF_NOTICE
    return fields


def _iter_shape_lines(shapes: Iterable[Any]) -> Iterator[str]:
    for shape in shapes:
        if shape.shape_type == MSO_SHAPE_TYPE.GROUP:
            yield from _iter_shape_lines(shape.shapes)
            continue
        if shape.has_text_frame:
            yield from shape.text_frame.text.splitlines()
        if shape.has_table:
            for row in shape.table.rows:
                vals = [cell.text.replace("\n", " ").strip() for cell in row.cells]
                if any(vals):
                    yield "\t".join(vals)


def _extract_pptx(content: bytes, *, limit: int) -> ExtractedDocument:
    _validate_office_zip_structure(
        content,
        required_entry="ppt/presentation.xml",
        guard_xml_prefixes=(
            ("ppt/slides/", _HOST_XML_PART_MAX_BYTES, "PPTX 幻灯片 XML"),
            ("ppt/notesSlides/", _HOST_XML_PART_MAX_BYTES, "PPTX 备注 XML"),
        ),
    )
    try:
        prs = Presentation(io.BytesIO(content))
    except Exception as exc:  # noqa: BLE001 - 统一归类损坏文件异常
        raise ArtifactValidationError("PPTX 文件损坏或无法解析") from exc
    slides = list(prs.slides)
    if not slides:
        raise ArtifactValidationError("PPTX 缺少幻灯片内容")
    if len(slides) > MAX_PROGRESSIVE_PPTX_SLIDES:
        raise ArtifactValidationError("PPTX 幻灯片页数超过限制")

    lines: list[str] = []
    hidden_count = 0
    for page, slide in enumerate(slides, 1):
        if slide._element.get("show", "1") in {"0", "false"}:
            hidden_count += 1
            continue
        slide_lines = [ln.strip() for ln in _iter_shape_lines(slide.shapes) if ln.strip()]
        notes_text = ""
        if slide.has_notes_slide and slide.notes_slide.notes_text_frame is not None:
            notes_text = slide.notes_slide.notes_text_frame.text.strip()
        if slide_lines or notes_text:
            lines.append(f"[幻灯片 {page}]")
            lines.extend(slide_lines)
            if notes_text:
                lines.append(f"[备注] {notes_text}")

    text, truncated = _collect_bounded_lines(lines, max_bytes=limit)
    metadata: dict[str, Any] = {"media_type": PPTX_MEDIA_TYPE, "slide_count": len(slides), "hidden_slides": hidden_count}
    warnings = ("图片、图表及嵌入对象不作语义识别；如需完整版面请核对原文件。",)
    outline = f"PPTX 演示文稿（共 {len(slides)} 页，{len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）"
    return ExtractedDocument(
        codec_version=CODEC_VERSION,
        text=text,
        sections=(ExtractedSection(title="PPTX 正文", char_start=0, char_end=len(text)),),
        total_chars=len(text),
        truncated=truncated,
        outline=outline,
        warnings=warnings,
        metadata=metadata,
    )


def _extract_pdf(content: bytes, *, limit: int) -> ExtractedDocument:
    try:
        doc = pymupdf.open(stream=content, filetype="pdf")
    except Exception as exc:  # noqa: BLE001 - 统一归类底层 MuPDF 损坏文件异常
        raise ArtifactValidationError("PDF 文件损坏或无法解析") from exc
    with doc:
        if doc.needs_pass and not doc.authenticate(""):
            raise ArtifactValidationError("PDF 已设置打开密码，暂不支持直接读取，请先解密后再上传")
        total_pages = doc.page_count
        if total_pages < 1:
            raise ArtifactValidationError("PDF 文件为空（无有效页面）")
        truncated = total_pages > MAX_PROGRESSIVE_PDF_PAGES
        parts: list[str] = []
        sections: list[ExtractedSection] = []
        used_bytes = char_cursor = extracted_pages = embedded_images = 0
        no_text_pages: list[int] = []

        for page_idx in range(min(total_pages, MAX_PROGRESSIVE_PDF_PAGES)):
            page = doc.load_page(page_idx)
            try:
                embedded_images += len(page.get_images(full=False))
            except Exception:  # noqa: BLE001
                pass
            try:
                page_text = (page.get_text("text") or "").strip()
            except Exception as exc:  # noqa: BLE001
                raise ArtifactValidationError("PDF 文件无法提取文本") from exc
            cleaned = [ln.strip() for ln in page_text.splitlines() if ln.strip()]
            if not cleaned:
                no_text_pages.append(page_idx + 1)
                continue
            block_text = "\n".join(cleaned)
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
            sections.append(ExtractedSection(title=f"第 {page_idx + 1} 页", char_start=sec_start, char_end=char_cursor, metadata={"page": page_idx + 1}))

    if not parts:
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text="",
            sections=(),
            total_chars=0,
            truncated=False,
            outline=f"PDF 文档（共 {total_pages} 页，未检测到可提取文字层，内嵌图像 {embedded_images} 张）",
            warnings=("该 PDF 未检测到可提取文字层（可能为扫描件或纯图片），当前未配置外部 OCR 服务。",),
            metadata={
                "media_type": "application/pdf",
                "total_pages": total_pages,
                "extracted_pages": 0,
                "embedded_images": embedded_images,
                "has_text_layer": False,
            },
        )

    warnings: list[str] = []
    metadata: dict[str, Any] = {
        "media_type": "application/pdf",
        "total_pages": total_pages,
        "extracted_pages": extracted_pages,
        "embedded_images": embedded_images,
        "has_text_layer": True,
    }
    if no_text_pages:
        metadata["no_text_pages"] = no_text_pages[:20]
        warnings.append(
            f"其中 {len(no_text_pages)} 页未检测到可提取文字层（可能为扫描图或纯图片页）；如需查看原图细节，视觉模型可在沙箱使用 pymupdf 渲染页面查看。"
        )
    if truncated:
        warnings.append(f"PDF 共 {total_pages} 页，已提取前 {extracted_pages} 页正文；完整内容请通过分页读取或沙箱分析。")
    text = "\n".join(parts)
    return ExtractedDocument(
        codec_version=CODEC_VERSION,
        text=text,
        sections=tuple(sections),
        total_chars=len(text),
        truncated=truncated,
        outline=f"PDF 文档（共 {total_pages} 页，已提取 {extracted_pages} 页，{len(text)} 字符" + ("，已截断" if truncated else "") + "）",
        warnings=tuple(warnings),
        metadata=metadata,
    )


def _extract_docx(content: bytes, *, limit: int) -> ExtractedDocument:
    _validate_office_zip_structure(
        content,
        required_entry="word/document.xml",
        guard_xml_entry=("word/document.xml", _HOST_DOM_XML_MAX_BYTES, "DOCX 正文 XML"),
    )

    def _lines() -> Iterator[str]:
        document = Document(io.BytesIO(content))
        for block in document.iter_inner_content():
            if isinstance(block, Paragraph):
                yield block.text
            elif isinstance(block, Table):
                for row in block.rows:
                    yield "\t".join(cell.text for cell in row.cells)

    text, truncated = _collect_bounded_lines(_lines(), max_bytes=limit)
    return ExtractedDocument(
        codec_version=CODEC_VERSION,
        text=text,
        sections=(ExtractedSection(title="DOCX 正文", char_start=0, char_end=len(text)),),
        total_chars=len(text),
        truncated=truncated,
        outline=f"DOCX 文档（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）",
        metadata={"media_type": DOCX_MEDIA_TYPE},
    )


def _extract_xlsx(content: bytes, *, limit: int) -> ExtractedDocument:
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
        lines: list[str] = []
        used_bytes = 0
        summaries: list[str] = []
        for sheet in workbook.worksheets[:MAX_PROGRESSIVE_XLSX_SHEETS]:
            sheet_lines = [f"[工作表: {sheet.title}]"]
            non_empty_rows = 0
            for row in sheet.iter_rows(values_only=True):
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
                sheet_lines.append("\t".join("" if value is None else str(value) for value in trimmed))
            block_bytes = len("\n".join(sheet_lines).encode("utf-8")) + (1 if lines else 0)
            if used_bytes + block_bytes > limit:
                for sl in sheet_lines:
                    sl_bytes = len(sl.encode("utf-8")) + (1 if lines else 0)
                    if used_bytes + sl_bytes > limit:
                        break
                    lines.append(sl)
                    used_bytes += sl_bytes
                truncated = True
                summaries.append(f"{sheet.title}({non_empty_rows}行,截断)")
                break
            lines.extend(sheet_lines)
            used_bytes += block_bytes
            summaries.append(f"{sheet.title}({non_empty_rows}行)")
        if not lines:
            raise ArtifactValidationError("文档没有可提取的文本")
        text = "\n".join(lines)
        warnings = (f"XLSX 共 {total_sheets} 个工作表，内容已按预算提取；完整数据分析请挂载沙箱使用 Python 处理。",) if truncated else ()
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="XLSX 工作簿", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=f"XLSX 工作簿（{', '.join(summaries)}，{len(text)} 字符" + ("，已截断" if truncated else "") + "）",
            warnings=warnings,
            metadata={"media_type": XLSX_MEDIA_TYPE, "total_sheets": total_sheets, "sheets": summaries},
        )
    finally:
        workbook.close()


def extract_document(content: bytes, media_type: str, *, max_bytes: int | None = None) -> ExtractedDocument:
    """统一提取文档有界纯文本与大纲（PDF/DOCX/XLSX/PPTX 均采用官方库原生 API）。"""
    limit = context_max_bytes() if max_bytes is None else max_bytes
    if media_type in UTF8_TEXT_MEDIA_TYPES:
        text, truncated = _collect_bounded_lines(content.decode("utf-8").splitlines(), max_bytes=limit)
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="正文", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=f"文本文件（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）",
            metadata={"media_type": media_type},
        )
    if media_type == "text/html":
        parser = _HTMLText()
        parser.feed(content.decode("utf-8"))
        text, truncated = _collect_bounded_lines("".join(parser.lines).splitlines(), max_bytes=limit)
        return ExtractedDocument(
            codec_version=CODEC_VERSION,
            text=text,
            sections=(ExtractedSection(title="HTML 正文", char_start=0, char_end=len(text)),),
            total_chars=len(text),
            truncated=truncated,
            outline=f"HTML 文档（共 {len(text)} 字符" + ("，已按预算截断" if truncated else "") + "）",
            metadata={"media_type": media_type},
        )
    if media_type == PPTX_MEDIA_TYPE:
        return _extract_pptx(content, limit=limit)
    if media_type == "application/pdf":
        return _extract_pdf(content, limit=limit)
    if media_type == DOCX_MEDIA_TYPE:
        return _extract_docx(content, limit=limit)
    if media_type == XLSX_MEDIA_TYPE:
        return _extract_xlsx(content, limit=limit)
    raise ArtifactValidationError("附件格式不能作为模型文本上下文")


async def extract_document_async(content: bytes, media_type: str, *, max_bytes: int | None = None) -> ExtractedDocument:
    """异步提取文档；当 PDF 无可提取文字且已注册外部 OCR 钩子时自动降级调用 OCR。"""
    doc = await asyncio.to_thread(extract_document, content, media_type, max_bytes=max_bytes)
    if media_type == "application/pdf" and is_no_text_layer_pdf(doc.metadata):
        ocr_hook = get_document_ocr_hook()
        if ocr_hook is not None:
            ocr_text = await ocr_hook(content, media_type)
            if ocr_text and ocr_text.strip():
                cleaned = ocr_text.strip()
                limit = context_max_bytes() if max_bytes is None else max_bytes
                encoded = cleaned.encode("utf-8")
                truncated = len(encoded) > limit
                if truncated:
                    cleaned = encoded[:limit].decode("utf-8", errors="ignore")
                meta = {**doc.metadata, "media_type": media_type, "has_text_layer": False, "ocr_fallback": True}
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
    return doc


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

        out_format = "PNG" if expected_fmt == "PNG" else "JPEG"
        out_media = "image/png" if out_format == "PNG" else "image/jpeg"
        output = io.BytesIO()
        save_kwargs: dict[str, Any] = {"format": out_format, **({"quality": 88, "optimize": True} if out_format == "JPEG" else {})}
        rgb.save(output, **save_kwargs)

        if output.tell() > max_bytes:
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
