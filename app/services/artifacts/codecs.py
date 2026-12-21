# -*- coding: utf-8 -*-
"""纯零数据库内容编解码引擎：格式注册表、魔数/ZIP 炸弹校验、文档纯文本提取与视觉缩放。"""
from __future__ import annotations
import asyncio
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from contextlib import suppress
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
from app.core.custom_exception import CustomException
from app.core.registry import PluginSlot
from app.core.settings import MAX_UPLOAD_FILES, ArtifactStorageSettings as _Cfg
class ArtifactError(CustomException):
    status_code, custom_code, error_code = 400, 10006, "BAD_REQUEST"
    def __init__(self, detail: str = "文件处理异常", *, status_code: int | None = None, custom_code: int | None = None, error_code: str | None = None) -> None:
        st = self.__class__.status_code if status_code is None else status_code
        code = error_code if error_code is not None else (None if st != self.__class__.status_code else self.__class__.error_code)
        super().__init__(status_code=st, detail=detail, custom_code=self.__class__.custom_code if custom_code is None else custom_code, error_code=code)
        Exception.__init__(self, detail)
    def __str__(self) -> str:
        return str(self.detail)
class ArtifactValidationError(ArtifactError, ValueError):
    status_code, custom_code, error_code = 422, 10006, "VALIDATION_ERROR"
class ArtifactNotFoundError(ArtifactError):
    status_code, custom_code, error_code = 404, 10002, "NOT_FOUND"
class ArtifactConflictError(ArtifactError):
    status_code, custom_code, error_code = 409, 10005, "CONFLICT"
class ArtifactQuotaExceededError(ArtifactValidationError): ...
class ArtifactTooLargeError(ArtifactValidationError):
    status_code, custom_code, error_code = 413, 10005, "PAYLOAD_TOO_LARGE"
def _req(cond: bool, msg: str, err: type[Exception] = ArtifactValidationError) -> None:
    if not cond:
        raise err(msg)
CODEC_VERSION, VISION_CODEC_VERSION, MAX_FILES = 5, 1, MAX_UPLOAD_FILES
MAX_IMAGE_BYTES, MAX_UPLOAD_IMAGE_BYTES = 2 * 1024 * 1024, 20 * 1024 * 1024
MAX_VISION_IMAGE_DIMENSION, MAX_UPLOAD_IMAGE_DIMENSION = 2048, 8192
_HOST_XML_PART_MAX_BYTES, _HOST_DOM_XML_MAX_BYTES = 16 * 1024 * 1024, 64 * 1024 * 1024
DOCX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PPTX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
MAX_PROGRESSIVE_PDF_PAGES, MAX_PROGRESSIVE_PPTX_SLIDES = 500, 200
MAX_PROGRESSIVE_XLSX_SHEETS, MAX_PROGRESSIVE_XLSX_ROWS_PER_SHEET, MAX_PROGRESSIVE_XLSX_COLS = 20, 10_000, 128
ZIP_MAX_ENTRIES, ZIP_MAX_UNCOMPRESSED_BYTES = 5000, 1024 * 1024 * 1024
_ZIP_ERRORS = (zipfile.BadZipFile, RuntimeError, OSError, EOFError, zlib.error, NotImplementedError)
@dataclass(frozen=True, slots=True)
class MediaFormatSpec:
    extension: str
    media_type: str
    validator_kind: str
    context_mode: str
    office_required_entry: str | None = None
    pillow_format: str | None = None
_FORMAT_SPECS: tuple[MediaFormatSpec, ...] = (
    *(MediaFormatSpec(ext, mt, "utf8_text", "text") for ext, mt in (
        (".txt", "text/plain"), (".md", "text/markdown"), (".csv", "text/csv"), (".tsv", "text/tab-separated-values"), (".json", "application/json"),
        (".yaml", "application/yaml"), (".yml", "application/yaml"), (".xml", "application/xml"), (".html", "text/html"), (".svg", "image/svg+xml"),
        (".sql", "application/sql"), (".py", "text/x-python"), (".js", "text/javascript"), (".ts", "text/typescript"))),
    MediaFormatSpec(".pdf", "application/pdf", "pdf", "text"),
    MediaFormatSpec(".docx", DOCX_MEDIA_TYPE, "office_zip", "text", office_required_entry="word/document.xml"),
    MediaFormatSpec(".xlsx", XLSX_MEDIA_TYPE, "office_zip", "text", office_required_entry="xl/workbook.xml"),
    MediaFormatSpec(".pptx", PPTX_MEDIA_TYPE, "office_zip", "text", office_required_entry="ppt/presentation.xml"),
    MediaFormatSpec(".zip", "application/zip", "zip", "none"),
    *(MediaFormatSpec(ext, mt, "image", "image", pillow_format=pf) for ext, mt, pf in (
        (".png", "image/png", "PNG"), (".jpg", "image/jpeg", "JPEG"), (".jpeg", "image/jpeg", "JPEG"), (".webp", "image/webp", "WEBP"))))
BLOCKED_FILE_EXTENSIONS: frozenset[str] = frozenset(
    ".exe .dll .msi .msp .com .scr .cpl .pif .bat .cmd .vbs .vbe .jse .wsf .wsh .hta .lnk .ps1 .psm1 .psd1 .reg .inf .app .dmg "
    ".pkg .iso .img .so .dylib .sys .drv .elf .deb .rpm .apk .ipa".split())
GENERATED_SKIP_EXTENSIONS: frozenset[str] = BLOCKED_FILE_EXTENSIONS | frozenset(".tmp .temp .bak .swp .swo .pyc .pyo .lock .part .crdownload".split())
SAFE_INLINE_MEDIA_TYPES: frozenset[str] = frozenset(
    ("application/pdf image/png image/jpeg image/webp image/gif text/plain text/markdown text/csv "
     "text/tab-separated-values application/json application/yaml").split())
MEDIA_FORMAT_REGISTRY: dict[str, MediaFormatSpec] = {s.extension: s for s in _FORMAT_SPECS}
MEDIA_TYPES = GENERATED_MEDIA_TYPES = {s.extension: s.media_type for s in _FORMAT_SPECS}
UTF8_TEXT_MEDIA_TYPES = frozenset(s.media_type for s in _FORMAT_SPECS if s.validator_kind == "utf8_text" and s.media_type != "text/html")
CONTEXT_MEDIA_TYPES = GENERATED_CONTEXT_MEDIA_TYPES = frozenset(s.media_type for s in _FORMAT_SPECS if s.context_mode == "text")
IMAGE_CONTEXT_MEDIA_TYPES = frozenset(s.media_type for s in _FORMAT_SPECS if s.context_mode == "image")
def _cfg(settings: _Cfg | None) -> _Cfg:
    return settings if settings is not None else _Cfg()
def upload_max_bytes(settings: _Cfg | None = None) -> int:
    return _cfg(settings).upload_max_bytes
def image_upload_max_bytes(settings: _Cfg | None = None) -> int:
    return min((a := _cfg(settings)).image_upload_max_bytes, a.upload_max_bytes)
def upload_limit_for_filename(filename: str, settings: _Cfg | None = None) -> int:
    return image_upload_max_bytes(settings) if MEDIA_TYPES.get(Path(filename).suffix.lower()) in IMAGE_CONTEXT_MEDIA_TYPES else upload_max_bytes(settings)
def generated_max_bytes(settings: _Cfg | None = None) -> int:
    return max((a := _cfg(settings)).generated_max_bytes, a.upload_max_bytes)
def artifact_read_max_bytes(settings: _Cfg | None = None) -> int:
    return max(upload_max_bytes(settings), generated_max_bytes(settings))
def context_max_bytes(settings: _Cfg | None = None) -> int:
    return _cfg(settings).attachment_context_max_bytes
def _guess_media_type(filename: str) -> str:
    spec = MEDIA_FORMAT_REGISTRY.get(Path(filename).suffix.lower())
    return spec.media_type if spec is not None else (mimetypes.guess_type(filename)[0] or "application/octet-stream")
def is_generated_filename_allowed(filename: str) -> bool:
    return bool(suffix := Path(filename).suffix.lower()) and suffix not in GENERATED_SKIP_EXTENSIONS
def _check_filename_chars(name: str) -> None:
    _req(bool(name) and len(name) <= 255 and name not in {".", ".."}, "文件名无效")
    _req(Path(name).name == name and not any(ord(c) < 32 for c in name) and "\\" not in name, "文件名包含非法字符")
def validate_upload_filename(filename: str) -> tuple[str, str]:
    _check_filename_chars(cleaned := filename.strip())
    _req(Path(cleaned).suffix.lower() not in BLOCKED_FILE_EXTENSIONS, "不支持的文件格式")
    return cleaned, _guess_media_type(cleaned)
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
        return {"codec_version": self.codec_version, "text": self.text, "sections": [s.to_dict() for s in self.sections], "total_chars": self.total_chars,
                "truncated": self.truncated, "outline": self.outline, "warnings": list(self.warnings), "metadata": self.metadata}
def _bad_zip_path(name: str) -> bool:
    return name.startswith("/") or ".." in Path(name).parts or "\\" in name
def _validate_office_zip(
    source: Path | bytes, *, required_entry: str, guard_entry: tuple[str, int, str] | None = None, guard_prefixes: tuple[tuple[str, int, str], ...] = ()
) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(source) if isinstance(source, bytes) else source) as arc:
            infos, names = arc.infolist(), {i.filename for i in arc.infolist()}
            _req(len(names) == len(infos) and "[Content_Types].xml" in names and required_entry in names, "Office 文件结构无效")
            _req(not any(_bad_zip_path(i.filename) or stat.S_ISLNK(i.external_attr >> 16) or "vbaproject.bin" in i.filename.lower() or i.flag_bits & 1
                         for i in infos), "Office 文件包含不允许的内容")
            checks = [*([guard_entry] if guard_entry else ()),
                      *((i.filename, mb, lb) for pfx, mb, lb in guard_prefixes for i in infos if i.filename.startswith(pfx) and i.filename.endswith(".xml"))]
            for name, max_b, label in checks:
                if (info := arc.NameToInfo.get(name)) is None:
                    continue
                msg, total = f"{label}体积超过宿主机解析安全限制，请通过代码沙箱按需读取", 0
                _req(info.file_size <= max_b, msg)
                with arc.open(info) as s:
                    while chunk := s.read(1024 * 1024):
                        _req((total := total + len(chunk)) <= max_b, msg)
    except _ZIP_ERRORS as exc:
        raise ArtifactValidationError("Office 文件损坏或不可读取") from exc
def _verify_png_chunks(path: Path, max_bytes: int) -> None:
    _req((file_size := path.stat().st_size) >= 24, "PNG 文件损坏或缺少结束块")
    with path.open("rb") as s:
        _req(s.read(8) == b"\x89PNG\r\n\x1a\n", "PNG 文件签名无效")
        while len(hdr := s.read(8)) == 8:
            length, ctype = struct.unpack(">I4s", hdr)
            _req(length <= max_bytes, "PNG 数据块异常")
            if ctype == b"IEND":
                _req(length == 0 and s.read(4) == b"\xae\x42\x60\x82", "PNG 文件缺少结束块")
                return
            _req(s.tell() + length + 4 <= file_size, "PNG 文件已截断")
            s.seek(length + 4, os.SEEK_CUR)
        raise ArtifactValidationError("PNG 文件缺少结束块")
def validate_file(path: Path, filename: str, *, generated: bool = False, max_image_bytes: int | None = None) -> str:
    _check_filename_chars(filename)
    suffix = Path(filename).suffix.lower()
    _req(is_generated_filename_allowed(filename) if generated else suffix not in BLOCKED_FILE_EXTENSIONS, "不支持的文件格式")
    if (spec := MEDIA_FORMAT_REGISTRY.get(suffix)) is None:
        return _guess_media_type(filename)
    if spec.validator_kind == "utf8_text":
        try:
            _req("\x00" not in path.read_text(encoding="utf-8"), "文本文件包含二进制内容")
        except UnicodeError as exc:
            raise ArtifactValidationError("文本文件必须使用 UTF-8 编码") from exc
    elif spec.validator_kind == "pdf":
        with path.open("rb") as s:
            _req(s.read(5) == b"%PDF-", "PDF 文件签名无效")
            s.seek(max(0, path.stat().st_size - 1024))
            _req(b"%%EOF" in s.read(), "PDF 文件缺少结束标记")
    elif spec.validator_kind == "image":
        limit = MAX_UPLOAD_IMAGE_BYTES if max_image_bytes is None else max_image_bytes
        _req(path.stat().st_size <= limit, f"图片超过 {limit / (1024 * 1024):g} MiB", ArtifactTooLargeError)
        try:
            _verify_png_chunks(path, limit) if spec.pillow_format == "PNG" else None
            with Image.open(path) as img:
                _req(img.format == spec.pillow_format and getattr(img, "n_frames", 1) == 1, "图片格式与扩展名不一致")
                _req(1 <= img.width <= MAX_UPLOAD_IMAGE_DIMENSION and 1 <= img.height <= MAX_UPLOAD_IMAGE_DIMENSION, "图片尺寸超过限制")
                img.load()
        except ArtifactValidationError:
            raise
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            raise ArtifactValidationError("图片损坏或不可读取") from exc
    elif spec.validator_kind == "office_zip":
        _validate_office_zip(path, required_entry=spec.office_required_entry or "")
    elif spec.validator_kind == "zip":
        try:
            with zipfile.ZipFile(path) as arc:
                _req(len(infos := arc.infolist()) <= ZIP_MAX_ENTRIES, f"ZIP 条目数量超过上限（{ZIP_MAX_ENTRIES}）")
                _req(not any(_bad_zip_path(i.filename) for i in infos), "ZIP 文件包含非法路径")
                _req(sum(max(0, int(i.file_size)) for i in infos) <= ZIP_MAX_UNCOMPRESSED_BYTES, "ZIP 解压后总大小超过安全上限")
        except _ZIP_ERRORS as exc:
            raise ArtifactValidationError("ZIP 文件损坏或不可读取") from exc
    else:
        raise ArtifactValidationError("不支持的文件格式")
    return spec.media_type
class _HTMLText(HTMLParser):
    _BLOCKS = frozenset({"p", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6"})
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines, self.skip = [], 0
    def handle_starttag(self, tag: str, attrs: Any) -> None:
        self.skip += int(tag in {"script", "style"})
        self.lines.append("\n") if (tag == "br" or tag in self._BLOCKS) else None
    def handle_endtag(self, tag: str) -> None:
        self.skip = max(0, self.skip - int(tag in {"script", "style"}))
        self.lines.append("\n") if tag in self._BLOCKS else None
    def handle_data(self, data: str) -> None:
        self.lines.append(data) if not self.skip else None
def _collect_bounded_lines(lines: Iterable[str], *, max_bytes: int) -> tuple[str, bool]:
    collected, size, truncated = [], 0, False
    for raw in lines:
        if not (line := raw.strip()):
            continue
        if size + (added := len(line.encode("utf-8")) + int(bool(collected))) > max_bytes:
            truncated = True
            break
        size += added
        collected.append(line)
    _req(bool(collected), "文档没有可提取的文本")
    return "\n".join(collected), truncated
NO_TEXT_LAYER_PDF_NOTICE = (
    "该 PDF 未检测到可提取文字层（可能为扫描件或纯图片），当前未配置外部 OCR 服务。"
    "若当前模型支持视觉能力且具备代码沙箱，可通过 execute_python 使用 pymupdf (fitz) 读取 sandbox_path 并将所需页面渲染为 PNG 保存到 /workspace/，"
    "再调用 read_workspace_file 查看图片内容；"
    "若当前模型不支持视觉能力且无 OCR 工具，请勿编造内容，应如实告知用户这是扫描件 PDF 并说明当前模型限制。")
def is_no_text_layer_pdf(metadata: dict[str, Any] | None) -> bool:
    return bool(metadata) and metadata.get("has_text_layer") is False and not metadata.get("ocr_fallback")
def build_no_text_layer_pdf_fields(
    *, sandbox_path: str, outline: str | None = None, warnings: Sequence[str] = (), metadata: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "status": "no_text_layer", "sandbox_path": sandbox_path, "notice": NO_TEXT_LAYER_PDF_NOTICE,
        **({k: metadata[k] for k in ("total_pages", "embedded_images") if metadata.get(k) is not None} if metadata else {}),
        **({"outline": outline} if outline else {}), **({"warnings": list(warnings)} if warnings else {})}
def _single_doc(
    text: str, title: str, outline: str, media_type: str, *, truncated: bool, warnings: tuple[str, ...] = (), extra: dict[str, Any] | None = None
) -> ExtractedDocument:
    return ExtractedDocument(CODEC_VERSION, text, (ExtractedSection(title, 0, len(text)),), len(text), truncated, outline, warnings,
                             {"media_type": media_type, **(extra or {})})
def _iter_shape_lines(shapes: Iterable[Any]) -> Iterator[str]:
    for s in shapes:
        if s.shape_type == MSO_SHAPE_TYPE.GROUP:
            yield from _iter_shape_lines(s.shapes)
        else:
            if s.has_text_frame:
                yield from s.text_frame.text.splitlines()
            if s.has_table:
                for row in s.table.rows:
                    if any(vals := [c.text.replace("\n", " ").strip() for c in row.cells]):
                        yield "\t".join(vals)
def _extract_pptx(content: bytes, *, limit: int) -> ExtractedDocument:
    g = (("ppt/slides/", _HOST_XML_PART_MAX_BYTES, "PPTX 幻灯片 XML"), ("ppt/notesSlides/", _HOST_XML_PART_MAX_BYTES, "PPTX 备注 XML"))
    _validate_office_zip(content, required_entry="ppt/presentation.xml", guard_prefixes=g)
    try:
        slides = list(Presentation(io.BytesIO(content)).slides)
    except Exception as exc:  # noqa: BLE001
        raise ArtifactValidationError("PPTX 文件损坏或无法解析") from exc
    _req(bool(slides), "PPTX 缺少幻灯片内容")
    _req(len(slides) <= MAX_PROGRESSIVE_PPTX_SLIDES, "PPTX 幻灯片页数超过限制")
    lines, hidden = [], 0
    for page, slide in enumerate(slides, 1):
        if slide._element.get("show", "1") in {"0", "false"}:
            hidden += 1
            continue
        s_lines = [ln.strip() for ln in _iter_shape_lines(slide.shapes) if ln.strip()]
        notes = slide.notes_slide.notes_text_frame.text.strip() if (slide.has_notes_slide and slide.notes_slide.notes_text_frame is not None) else ""
        lines.extend([f"[幻灯片 {page}]", *s_lines, *([f"[备注] {notes}"] if notes else [])]) if (s_lines or notes) else None
    text, trunc = _collect_bounded_lines(lines, max_bytes=limit)
    outline = f"PPTX 演示文稿（共 {len(slides)} 页，{len(text)} 字符" + ("，已按预算截断" if trunc else "") + "）"
    return _single_doc(text, "PPTX 正文", outline, PPTX_MEDIA_TYPE, truncated=trunc,
                       warnings=("图片、图表及嵌入对象不作语义识别；如需完整版面请核对原文件。",), extra={"slide_count": len(slides), "hidden_slides": hidden})
def _extract_pdf(content: bytes, *, limit: int) -> ExtractedDocument:
    try:
        doc = pymupdf.open(stream=content, filetype="pdf")
    except Exception as exc:  # noqa: BLE001
        raise ArtifactValidationError("PDF 文件损坏或无法解析") from exc
    with doc:
        _req(not (doc.needs_pass and not doc.authenticate("")), "PDF 已设置打开密码，暂不支持直接读取，请先解密后再上传")
        _req((total_pages := doc.page_count) >= 1, "PDF 文件为空（无有效页面）")
        trunc, parts, sections, no_text, used, cursor, images = total_pages > MAX_PROGRESSIVE_PDF_PAGES, [], [], [], 0, 0, 0
        for idx in range(min(total_pages, MAX_PROGRESSIVE_PDF_PAGES)):
            page = doc.load_page(idx)
            with suppress(Exception):
                images += len(page.get_images(full=False))
            try:
                page_text = (page.get_text("text") or "").strip()
            except Exception as exc:  # noqa: BLE001
                raise ArtifactValidationError("PDF 文件无法提取文本") from exc
            if not (cleaned := [ln.strip() for ln in page_text.splitlines() if ln.strip()]):
                no_text.append(idx + 1)
                continue
            block = "\n".join(cleaned)
            if used + (added := len(block.encode("utf-8")) + int(bool(parts))) > limit:
                trunc = True
                break
            parts.append(block)
            used, cursor = used + added, (start := cursor + int(len(parts) > 1)) + len(block)
            sections.append(ExtractedSection(f"第 {idx + 1} 页", start, cursor, {"page": idx + 1}))
    extracted = len(parts)
    meta: dict[str, Any] = {"media_type": "application/pdf", "total_pages": total_pages, "extracted_pages": extracted,
                            "embedded_images": images, "has_text_layer": bool(parts), **({"no_text_pages": no_text[:20]} if (parts and no_text) else {})}
    if not parts:
        return ExtractedDocument(CODEC_VERSION, "", (), 0, False, f"PDF 文档（共 {total_pages} 页，未检测到可提取文字层，内嵌图像 {images} 张）",
                                 ("该 PDF 未检测到可提取文字层（可能为扫描件或纯图片），当前未配置外部 OCR 服务。",), meta)
    wn = f"其中 {len(no_text)} 页未检测到可提取文字层（可能为扫描图或纯图片页）；如需查看原图细节，视觉模型可在沙箱使用 pymupdf 渲染页面查看。"
    wt = f"PDF 共 {total_pages} 页，已提取前 {extracted} 页正文；完整内容请通过分页读取或沙箱分析。"
    warns = (*([wn] if no_text else ()), *([wt] if trunc else ()))
    text = "\n".join(parts)
    return ExtractedDocument(CODEC_VERSION, text, tuple(sections), len(text), trunc,
                             f"PDF 文档（共 {total_pages} 页，已提取 {extracted} 页，{len(text)} 字符" + ("，已截断" if trunc else "") + "）", warns, meta)
def _extract_docx(content: bytes, *, limit: int) -> ExtractedDocument:
    _validate_office_zip(content, required_entry="word/document.xml", guard_entry=("word/document.xml", _HOST_DOM_XML_MAX_BYTES, "DOCX 正文 XML"))
    lines = [t for b in Document(io.BytesIO(content)).iter_inner_content()
             for t in ([b.text] if isinstance(b, Paragraph) else (["\t".join(c.text for c in r.cells) for r in b.rows] if isinstance(b, Table) else []))]
    text, trunc = _collect_bounded_lines(lines, max_bytes=limit)
    return _single_doc(text, "DOCX 正文", f"DOCX 文档（共 {len(text)} 字符" + ("，已按预算截断" if trunc else "") + "）", DOCX_MEDIA_TYPE, truncated=trunc)
def _extract_xlsx(content: bytes, *, limit: int) -> ExtractedDocument:
    _validate_office_zip(content, required_entry="xl/workbook.xml", guard_entry=("xl/sharedStrings.xml", _HOST_DOM_XML_MAX_BYTES, "XLSX 共享字符串表"))
    def _push(lines: list[str], used: list[int], line: str) -> bool:
        if used[0] + (sb := len(line.encode("utf-8")) + int(bool(lines))) > limit:
            return False
        lines.append(line)
        used[0] += sb
        return True
    wb = load_workbook(io.BytesIO(content), read_only=True, data_only=True, keep_links=False)
    try:
        _req((total_sheets := len(wb.worksheets)) >= 1, "工作簿不包含有效工作表")
        trunc, lines, used, summaries, hit = total_sheets > MAX_PROGRESSIVE_XLSX_SHEETS, [], [0], [], False
        for sheet in wb.worksheets[:MAX_PROGRESSIVE_XLSX_SHEETS]:
            non_empty = 0
            if not _push(lines, used, f"[工作表: {sheet.title}]"):
                trunc = hit = True
                summaries.append(f"{sheet.title}(0行,截断)")
                break
            for row in sheet.iter_rows(values_only=True):
                trimmed = list(row[: MAX_PROGRESSIVE_XLSX_COLS + 1])
                while trimmed and trimmed[-1] is None:
                    trimmed.pop()
                if not trimmed:
                    continue
                if len(trimmed) > MAX_PROGRESSIVE_XLSX_COLS:
                    trimmed, trunc = trimmed[:MAX_PROGRESSIVE_XLSX_COLS], True
                if (non_empty := non_empty + 1) > MAX_PROGRESSIVE_XLSX_ROWS_PER_SHEET:
                    trunc = True
                    break
                if not _push(lines, used, "\t".join("" if v is None else str(v) for v in trimmed)):
                    trunc = hit = True
                    break
            summaries.append(f"{sheet.title}({non_empty}行{',截断' if hit else ''})")
            if hit:
                break
        _req(bool(lines), "文档没有可提取的文本")
        text = "\n".join(lines)
        warns = (f"XLSX 共 {total_sheets} 个工作表，内容已按预算提取；完整数据分析请挂载沙箱使用 Python 处理。",) if trunc else ()
        outline = f"XLSX 工作簿（{', '.join(summaries)}，{len(text)} 字符" + ("，已截断" if trunc else "") + "）"
        ex = {"total_sheets": total_sheets, "sheets": summaries}
        return _single_doc(text, "XLSX 工作簿", outline, XLSX_MEDIA_TYPE, truncated=trunc, warnings=warns, extra=ex)
    finally:
        wb.close()
_EXTRACTORS = {PPTX_MEDIA_TYPE: _extract_pptx, "application/pdf": _extract_pdf, DOCX_MEDIA_TYPE: _extract_docx, XLSX_MEDIA_TYPE: _extract_xlsx}
def extract_document(content: bytes, media_type: str, *, max_bytes: int | None = None) -> ExtractedDocument:
    limit = context_max_bytes() if max_bytes is None else max_bytes
    if media_type in UTF8_TEXT_MEDIA_TYPES or media_type == "text/html":
        raw = content.decode("utf-8")
        if media_type == "text/html":
            (p := _HTMLText()).feed(raw)
            raw = "".join(p.lines)
        text, trunc = _collect_bounded_lines(raw.splitlines(), max_bytes=limit)
        title, kind = ("HTML 正文", "HTML 文档") if media_type == "text/html" else ("正文", "文本文件")
        return _single_doc(text, title, f"{kind}（共 {len(text)} 字符" + ("，已按预算截断" if trunc else "") + "）", media_type, truncated=trunc)
    if (fn := _EXTRACTORS.get(media_type)) is not None:
        return fn(content, limit=limit)
    raise ArtifactValidationError("附件格式不能作为模型文本上下文")
async def extract_document_async(content: bytes, media_type: str, *, max_bytes: int | None = None) -> ExtractedDocument:
    doc = await asyncio.to_thread(extract_document, content, media_type, max_bytes=max_bytes)
    if (media_type == "application/pdf" and is_no_text_layer_pdf(doc.metadata) and (hook := get_document_ocr_hook()) is not None
            and (ocr := await hook(content, media_type)) and (cleaned := ocr.strip())):
        limit, enc = context_max_bytes() if max_bytes is None else max_bytes, cleaned.encode("utf-8")
        cleaned = enc[:limit].decode("utf-8", errors="ignore") if (trunc := len(enc) > limit) else cleaned
        extra = {**doc.metadata, "has_text_layer": False, "ocr_fallback": True}
        return _single_doc(cleaned, "OCR 识别正文", f"PDF（OCR 识别，共 {len(cleaned)} 字符）", media_type, truncated=trunc,
                           warnings=("原始 PDF 无可选中文字层，已通过内网 OCR 识别提取。",), extra=extra)
    return doc
def normalize_image_for_vision(
    content: bytes, media_type: str, *, max_bytes: int = MAX_IMAGE_BYTES, max_dimension: int = MAX_VISION_IMAGE_DIMENSION
) -> tuple[str, bytes]:
    _req((expected_fmt := {"image/png": "PNG", "image/jpeg": "JPEG", "image/webp": "WEBP"}.get(media_type)) is not None, "不支持的图片格式")
    def _save(im: Image.Image, fmt: str, q: int | None = None) -> bytes:
        im.save(buf := io.BytesIO(), format=fmt, **({"quality": q, "optimize": True} if q is not None else {}))
        return buf.getvalue()
    with Image.open(io.BytesIO(content)) as img:
        _req(img.format == expected_fmt and getattr(img, "n_frames", 1) == 1, "图片格式无效")
        _req(1 <= img.width <= MAX_UPLOAD_IMAGE_DIMENSION and 1 <= img.height <= MAX_UPLOAD_IMAGE_DIMENSION, "图片尺寸无效")
        rgb = img.convert("RGB")
        rgb.thumbnail((max_dimension, max_dimension), Image.Resampling.LANCZOS) if (rgb.width > max_dimension or rgb.height > max_dimension) else None
        is_png = expected_fmt == "PNG"
        out_media, data = ("image/png" if is_png else "image/jpeg"), _save(rgb, "PNG" if is_png else "JPEG", None if is_png else 88)
        if len(data) > max_bytes:
            out_media = "image/jpeg"
            for q in (82, 72, 60):
                if len(data := _save(rgb, "JPEG", q)) <= max_bytes:
                    break
            while len(data) > max_bytes and min(rgb.width, rgb.height) > 256:
                rgb = rgb.resize((max(1, int(rgb.width * 0.75)), max(1, int(rgb.height * 0.75))), Image.Resampling.LANCZOS)
                data = _save(rgb, "JPEG", 72)
        _req(len(data) <= max_bytes, "图片编码超过限制", ArtifactTooLargeError)
        return out_media, data
