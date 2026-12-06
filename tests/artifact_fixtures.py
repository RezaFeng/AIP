# -*- coding: utf-8 -*-
"""测试辅助真实 Office/PDF 字节生成器，仅供测试样例构造使用。"""

from collections.abc import Sequence
from io import BytesIO
from typing import Any

from docx import Document
from openpyxl import Workbook
from pptx import Presentation
from pptx.util import Inches
from reportlab.lib.pagesizes import A4
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.cidfonts import UnicodeCIDFont
from reportlab.pdfgen import canvas


def build_docx_bytes(content: str) -> bytes:
    """生成真实可读的 DOCX 字节内容。"""
    doc = Document()
    for line in content.splitlines():
        text = line.strip()
        if not text:
            continue
        if text.startswith("# "):
            doc.add_heading(text[2:].strip(), level=1)
        else:
            doc.add_paragraph(text)
    buf = BytesIO()
    doc.save(buf)
    return buf.getvalue()


def build_pdf_bytes(text: str) -> bytes:
    """生成含可提取文本的真实 PDF 字节内容。"""
    if "STSong-Light" not in pdfmetrics.getRegisteredFontNames():
        pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
    buf = BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    pdf.setFont("STSong-Light", 12)
    y = 780
    for line in text.splitlines():
        stripped = line.lstrip("# ").strip()
        if not stripped:
            continue
        pdf.drawString(60, y, stripped)
        y -= 18
        if y < 60:
            pdf.showPage()
            pdf.setFont("STSong-Light", 12)
            y = 780
    pdf.save()
    return buf.getvalue()


def build_xlsx_bytes(sheets: Sequence[tuple[str, Sequence[Sequence[Any]]]]) -> bytes:
    """生成真实可读的 XLSX 工作簿字节内容。"""
    wb = Workbook()
    default = wb.active
    for index, (title, rows) in enumerate(sheets):
        ws = default if index == 0 else wb.create_sheet(title=title)
        ws.title = title
        for row in rows:
            ws.append(list(row))
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def build_pptx_bytes(slides: Sequence[dict[str, Any]]) -> bytes:
    """生成真实 16:9 可编辑 PPTX 演示文稿字节内容。"""
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    for item in slides:
        slide = prs.slides.add_slide(prs.slide_layouts[1])
        slide.shapes.title.text = str(item.get("title", ""))
        body = slide.placeholders[1].text_frame
        body.clear()
        lines: list[str] = []
        if item.get("content"):
            lines.append(str(item["content"]))
        lines.extend(str(b) for b in item.get("bullets") or ())
        for idx, line in enumerate(lines):
            paragraph = body.paragraphs[0] if idx == 0 else body.add_paragraph()
            paragraph.text = line
        table_spec = item.get("table")
        if table_spec:
            headers = list(table_spec["headers"])
            rows = list(table_spec["rows"])
            table = slide.shapes.add_table(
                len(rows) + 1,
                len(headers),
                Inches(0.8),
                Inches(3.2),
                Inches(11.7),
                Inches(3.0),
            ).table
            for col_idx, header in enumerate(headers):
                table.cell(0, col_idx).text = str(header)
            for row_idx, row in enumerate(rows, start=1):
                for col_idx, value in enumerate(row):
                    table.cell(row_idx, col_idx).text = str(value)
        notes = item.get("notes")
        if notes:
            slide.notes_slide.notes_text_frame.text = str(notes)
    buf = BytesIO()
    prs.save(buf)
    return buf.getvalue()


class StaticCodeSandbox:
    """按队列或固定输出响应的测试用异步代码沙箱后端。"""

    def __init__(self, responses: Sequence[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, list[Any]]] = []

    async def execute(self, code: str, *, input_files: Sequence[Any], timeout_seconds: int) -> Any:
        from app.services.tools.code_sandbox import CodeExecutionResult

        self.calls.append((code, list(input_files)))
        item = self._responses.pop(0) if len(self._responses) > 1 else self._responses[0]
        if callable(item):
            item = item(code, list(input_files))
        if isinstance(item, CodeExecutionResult):
            return item
        return CodeExecutionResult(
            exit_code=0,
            stdout="ok\n",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=10,
            output_files=list(item),
        )
