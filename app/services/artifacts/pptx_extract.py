from dataclasses import dataclass, field
from enum import StrEnum
import io
import posixpath
import unicodedata
from xml.etree import ElementTree as ET
import zipfile

PPTX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
MAX_TEXT_CHARACTERS = 500000
MAX_SOURCE_BYTES = 8192
MAX_SOURCE_NODES = 20000
PRESENTATION_NS = "http://schemas.openxmlformats.org/presentationml/2006/main"
DRAWING_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
RELATIONSHIP_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
NS = {
    "p": PRESENTATION_NS,
    "a": DRAWING_NS,
}
EXCLUDED_PLACEHOLDERS = frozenset({"dt", "ftr", "hdr", "sldNum"})


class SlideContentRole(StrEnum):
    HEADING = "heading"
    TEXT = "text"
    TABLE = "table"
    NOTES = "notes"


@dataclass(frozen=True)
class ParsedPptx:
    text: str
    blocks: list[dict]
    metadata: dict = field(default_factory=dict)


def _normalize_text(text: str) -> str:
    text = unicodedata.normalize("NFC", text.replace("\r\n", "\n").replace("\r", "\n"))
    return "\n".join((line.rstrip() for line in text.replace("\x00", "").splitlines())).strip()


class _SlideBuilder:
    def __init__(self) -> None:
        self.parts: list[str] = []
        self.blocks: list[dict] = []
        self.offset = 0
        self.metadata: dict = {
            "format": "pptx",
        }

    def append(self, text: str, source: dict, *, heading: str | None = None, page: int | None = None) -> None:
        text = _normalize_text(text)
        if not text:
            return
        if len(text.encode()) > MAX_SOURCE_BYTES or len(self.blocks) >= 10000:
            raise ValueError("PPTX 内容超过大小限制")
        if self.parts:
            self.parts.append("\n")
            self.offset += 1
        start = self.offset
        self.offset += len(text)
        if self.offset > MAX_TEXT_CHARACTERS:
            raise ValueError("PPTX 内容超过字符限制")
        self.parts.append(text)
        self.blocks.append(
            {
                "start": start,
                "end": self.offset,
                "page": page,
                "heading": heading[:512] if heading else None,
                "source_locator": source,
            },
        )

    def append_text(self, text: str, source: dict, *, heading: str | None = None, page: int | None = None) -> None:
        text = _normalize_text(text)
        for start in range(0, len(text), 2000):
            self.append(text[start : start + 2000], dict(source), heading=heading, page=page)

    def finish(self) -> ParsedPptx:
        if not self.blocks:
            raise ValueError("PPTX 没有可提取的文本")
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


def _read_xml(archive: zipfile.ZipFile, name: str):
    try:
        text = archive.read(name).decode("utf-8-sig")
        if "<!DOCTYPE" in text.upper() or "<!ENTITY" in text.upper():
            raise ValueError("PPTX XML 结构无效")
        root = ET.fromstring(text)
        pending, count = [(root, 0)], 0
        while pending:
            node, depth = pending.pop()
            count += 1
            if count > MAX_SOURCE_NODES or depth > 48:
                raise ValueError("PPTX XML 超过节点限制")
            pending.extend((child, depth + 1) for child in node)
        return root
    except (KeyError, UnicodeError, ET.ParseError):
        raise ValueError("PPTX XML 结构无效") from None


def _relationships(archive: zipfile.ZipFile, part: str) -> dict:
    directory, filename = posixpath.split(part)
    relation_file = posixpath.join(directory, "_rels", filename + ".rels")
    if relation_file not in archive.namelist():
        return {}
    result, seen = {}, set()
    for row in _read_xml(archive, relation_file):
        identity = row.get("Id")
        if not identity or identity in seen:
            raise ValueError("PPTX 关系表无效")
        seen.add(identity)
        target = row.get("Target", "")
        if row.get("TargetMode") == "External":
            continue
        resolved = posixpath.normpath(target.lstrip("/") if target.startswith("/") else posixpath.join(directory, target))
        if not target or ":" in target or "\\" in target or resolved.startswith("../") or resolved not in archive.namelist():
            raise ValueError("PPTX 关系目标无效")
        result[identity] = (row.get("Type", "").rsplit("/", 1)[-1], resolved)
    return result


def _shape_text(shape) -> str:
    parts = []
    for paragraph in shape.findall("./p:txBody/a:p", NS):
        line = []
        for item in paragraph.iter():
            if item.tag == f"{{{DRAWING_NS}}}t":
                line.append(item.text or "")
            elif item.tag == f"{{{DRAWING_NS}}}br":
                line.append("\n")
        parts.append("".join(line))
    return _normalize_text("\n".join(parts))


def _shape_identity(shape) -> tuple[str, str | None, bool]:
    identity = shape.find(".//p:cNvPr", NS)
    placeholder = shape.find(".//p:ph", NS)
    return (
        identity.get("id", "") if identity is not None else "",
        placeholder.get("type", "body") if placeholder is not None else None,
        identity is not None and identity.get("hidden") in {"1", "true"},
    )


def _shapes(tree):
    for shape in tree:
        if _shape_identity(shape)[2]:
            continue
        if shape.tag == f"{{{PRESENTATION_NS}}}grpSp":
            yield from _shapes(shape)
        elif shape.tag in {f"{{{PRESENTATION_NS}}}sp", f"{{{PRESENTATION_NS}}}graphicFrame"}:
            yield shape


def _slide_units(root, builder: _SlideBuilder, page: int, title: str, *, notes: bool = False) -> None:
    tree = root.find("./p:cSld/p:spTree", NS)
    if tree is None:
        return
    table_number = 0
    for shape in _shapes(tree):
        identity, placeholder, hidden = _shape_identity(shape)
        if hidden or placeholder in EXCLUDED_PLACEHOLDERS or notes and placeholder == "sldImg":
            continue
        role = SlideContentRole.NOTES if notes else SlideContentRole.HEADING if placeholder in {"title", "ctrTitle"} else SlideContentRole.TEXT
        source = {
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
        for table in shape.findall(".//a:tbl", NS):
            table_number += 1
            rows = table.findall("a:tr", NS)
            if len(rows) > 2000:
                raise ValueError("PPTX 表格行数超过限制")
            properties = table.find("a:tblPr", NS)
            has_header = properties is not None and properties.get("firstRow") in {"1", "true"}
            headers = None
            for number, row in enumerate(rows, 1):
                cells = row.findall("a:tc", NS)
                if len(cells) > 128:
                    raise ValueError("PPTX 表格列数超过限制")
                values = [
                    "\n".join("".join(item.text or "" for item in paragraph.findall(".//a:t", NS)) for paragraph in cell.findall(".//a:p", NS))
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
            infos = archive.infolist()
            names = [item.filename for item in infos]
            if len(infos) > 1000 or len(set(names)) != len(names) or sum(item.file_size for item in infos) > 32 * 1024 * 1024:
                raise ValueError("PPTX 文件大小超过限制")
            if any("vbaproject.bin" in name.casefold() or ".." in name.split("/") or "\\" in name or name.startswith("/") for name in names):
                raise ValueError("PPTX 文件结构无效")
            presentation = "ppt/presentation.xml"
            slides = _read_xml(archive, presentation).findall("./p:sldIdLst/p:sldId", NS)
            if not slides:
                raise ValueError("PPTX 缺少幻灯片内容")
            if len(slides) > 200:
                raise ValueError("PPTX 幻灯片页数超过限制")
            relationships = _relationships(archive, presentation)
            for page, slide in enumerate(slides, 1):
                relation = relationships.get(slide.get(f"{{{RELATIONSHIP_NS}}}id"))
                if relation is None or relation[0] != "slide":
                    raise ValueError("PPTX 幻灯片引用无效")
                root = _read_xml(archive, relation[1])
                if root.tag != f"{{{PRESENTATION_NS}}}sld":
                    raise ValueError("PPTX 幻灯片结构无效")
                if root.get("show", "1") in {"0", "false"}:
                    hidden += 1
                    continue
                title = ""
                tree = root.find("./p:cSld/p:spTree", NS)
                if tree is not None:
                    for shape in _shapes(tree):
                        _, placeholder, excluded = _shape_identity(shape)
                        if not excluded and placeholder in {"title", "ctrTitle"}:
                            title = _shape_text(shape)[:512]
                            break
                _slide_units(root, builder, page, title or "未命名幻灯片")
                unsupported += len(root.findall(".//p:pic", NS)) + len(root.findall(".//a:graphicData", NS)) - len(root.findall(".//a:tbl", NS))
                for kind, target in _relationships(archive, relation[1]).values():
                    if kind == "notesSlide":
                        beginning = len(builder.blocks)
                        notes_root = _read_xml(archive, target)
                        if notes_root.tag != f"{{{PRESENTATION_NS}}}notes":
                            raise ValueError("PPTX 备注结构无效")
                        _slide_units(notes_root, builder, page, title or "未命名幻灯片", notes=True)
                        notes_count += len(builder.blocks) - beginning
    except (zipfile.BadZipFile, OSError, RuntimeError, EOFError):
        raise ValueError("PPTX 文件损坏或无法解析") from None
    builder.metadata.update(
        {
            "slide_count": len(slides),
            "hidden_slides": hidden,
            "notes_blocks": notes_count,
            "unsupported_visual_objects": unsupported,
            "reading_order": "shape-tree",
            "warnings": ["图片、图表及嵌入对象不作语义识别；复杂版面按对象顺序提取，请核对原文件。"],
        },
    )
    return builder.finish()
