# -*- coding: utf-8 -*-
"""聚合验证文档编解码、L1/L2 派生缓存、Office 零解压解耦、PDF/视觉处理、Pointer-Only 与 Token 预算截断。"""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
from uuid import uuid4
import zipfile

from openpyxl import Workbook
from PIL import Image
from pydantic_ai.messages import BinaryContent
import pytest
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.context_budget import estimate_tokens
from app.core.enums.common import UserRole
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.space import CollabSpace, CollabSpaceMember
import app.services.artifacts.blob as blob_module
from app.services.artifacts.blob import write_bytes_blob
from app.services.artifacts.codecs import (
    _HOST_XML_PART_MAX_BYTES,
    DOCX_MEDIA_TYPE,
    PPTX_MEDIA_TYPE,
    XLSX_MEDIA_TYPE,
    ArtifactValidationError,
    extract_document,
    extract_document_async,
    normalize_image_for_vision,
    register_document_ocr_hook,
    validate_file,
)
import app.services.artifacts.context as context_module
from app.services.artifacts.context import (
    AttachmentContextUnavailable,
    _build_attachment_chunks,
    _truncate_text_to_token_budget,
    check_context_files,
    load_model_attachment_context,
    load_model_image_context,
    save_run_attachments,
)
import app.services.artifacts.derived as derived_module
from app.services.artifacts.derived import clear_derived_l1_cache, get_or_extract_document
from app.services.runtime.lifecycle import create_run
from tests.support.artifacts import build_docx_bytes, build_pptx_bytes, save_test_upload
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import cached_password_hash, create_test_sqlite_engine


def _build_xlsx_bytes(rows: int = 40) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "线路清单"
    ws.append(["序号", "线路名称", "融冰阈值"])
    for idx in range(1, rows + 1):
        ws.append([idx, f"500kV测试线路-{idx:04d}-覆冰监测段", "0.6"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_pdf_bytes() -> bytes:
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    pdf.drawString(60, 760, "Ice coating forecast summary line")
    pdf.showPage()
    pdf.save()
    return buf.getvalue()


def _build_multipage_pdf(pages: int) -> bytes:
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    for idx in range(1, pages + 1):
        pdf.drawString(60, 760, f"Page {idx} contract clause content")
        pdf.showPage()
    pdf.save()
    return buf.getvalue()


def _build_blank_pdf() -> bytes:
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf, pagesize=A4)
    pdf.showPage()
    pdf.save()
    return buf.getvalue()


def _build_image_only_pdf() -> bytes:
    import pymupdf

    img_buf = io.BytesIO()
    Image.new("RGB", (240, 120), color=(240, 240, 240)).save(img_buf, format="JPEG")
    doc = pymupdf.open()
    page = doc.new_page(width=400, height=300)
    page.insert_image(pymupdf.Rect(20, 20, 380, 280), stream=img_buf.getvalue())
    out = doc.tobytes()
    doc.close()
    return out


def _build_hybrid_pdf() -> bytes:
    import pymupdf

    img_buf = io.BytesIO()
    Image.new("RGB", (200, 100), color=(180, 200, 220)).save(img_buf, format="JPEG")
    doc = pymupdf.open()
    p1 = doc.new_page(width=400, height=300)
    p1.insert_text((40, 60), "Hybrid page 1 digital text")
    p2 = doc.new_page(width=400, height=300)
    p2.insert_image(pymupdf.Rect(20, 20, 380, 280), stream=img_buf.getvalue())
    out = doc.tobytes()
    doc.close()
    return out


def _build_encrypted_pdf(*, user_pw: str, owner_pw: str) -> bytes:
    import pymupdf

    doc = pymupdf.open()
    page = doc.new_page(width=400, height=300)
    page.insert_text((40, 60), "Unlocked encrypted PDF body")
    out = doc.tobytes(
        encryption=pymupdf.PDF_ENCRYPT_AES_256,
        user_pw=user_pw,
        owner_pw=owner_pw,
    )
    doc.close()
    return out


def _build_high_expansion_xlsx_bytes(*, target_uncompressed_bytes: int = 62 * 1024 * 1024) -> bytes:
    """构造压缩后很小（~100KB）但解压后 >60 MiB 的合法 OOXML .xlsx，模拟真实大业务 Excel。"""
    row_xml = (
        '<row r="1"><c r="A1" t="inlineStr"><is><t>500kV超高压输电线路覆冰监测台账数据行</t></is></c>'
        '<c r="B1"><v>0.6</v></c></row>\n'
    ).encode("utf-8")
    repeat = (target_uncompressed_bytes // len(row_xml)) + 1
    sheet_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>\n'
        + (row_xml * repeat)
        + b"</sheetData></worksheet>"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/></sheets></workbook>',
        )
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
    return buf.getvalue()


@pytest.mark.anyio
async def test_derived_l1_l2_cache_avoids_reparsing_and_detects_same_length_tamper(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证进程内 L1 派生缓存避免重复解析与双倍 S3 GET（S3 L2 已移除），且对同长度覆写篡改 100% 检出。"""
    clear_derived_l1_cache()
    settings = ArtifactStorageSettings()
    docx_bytes = build_docx_bytes("# 架构设计\n缓存复用验证正文")
    key = uuid4().hex
    await write_bytes_blob(key, docx_bytes, settings=settings)
    sha = hashlib.sha256(docx_bytes).hexdigest()

    parse_calls = 0
    original_extract = derived_module.extract_document_async

    async def counted_extract(*args, **kwargs):
        nonlocal parse_calls
        parse_calls += 1
        return await original_extract(*args, **kwargs)

    get_calls = 0
    original_get = fake_s3.get_object

    def counted_get(*args, **kwargs):
        nonlocal get_calls
        get_calls += 1
        return original_get(*args, **kwargs)

    monkeypatch.setattr(derived_module, "extract_document_async", counted_extract)
    monkeypatch.setattr(fake_s3, "get_object", counted_get)

    doc1 = await get_or_extract_document(
        key,
        expected_sha256=sha,
        expected_size=len(docx_bytes),
        media_type=DOCX_MEDIA_TYPE,
        max_bytes=1024 * 1024,
        settings=settings,
    )
    assert "缓存复用验证正文" in doc1.text and parse_calls == 1 and get_calls == 1
    assert not any("/derived/" in k for k in fake_s3.objects(settings.s3_bucket))

    doc2 = await get_or_extract_document(
        key,
        expected_sha256=sha,
        expected_size=len(docx_bytes),
        media_type=DOCX_MEDIA_TYPE,
        max_bytes=1024 * 1024,
        settings=settings,
    )
    assert doc2.text == doc1.text and parse_calls == 1 and get_calls == 1

    clear_derived_l1_cache()
    doc3 = await get_or_extract_document(
        key,
        expected_sha256=sha,
        expected_size=len(docx_bytes),
        media_type=DOCX_MEDIA_TYPE,
        max_bytes=1024 * 1024,
        settings=settings,
    )
    assert doc3.text == doc1.text and parse_calls == 2 and get_calls == 2

    tampered = b"!" * len(docx_bytes)
    fake_s3.overwrite_bytes(settings.s3_bucket, f"{settings.s3_prefix}{key}", tampered)
    with pytest.raises(blob_module.BlobIntegrityError):
        await get_or_extract_document(
            key,
            expected_sha256=sha,
            expected_size=len(docx_bytes),
            media_type=DOCX_MEDIA_TYPE,
            max_bytes=1024 * 1024,
            settings=settings,
        )


@pytest.mark.anyio
async def test_progressive_disclosure_new_formats_vision_resize_and_ocr_hook() -> None:
    """验证 >50 页 PDF 渐进披露、XLSX 提取、新格式上传、高清图动态缩放与 OCR 钩子。"""
    pdf60 = _build_multipage_pdf(60)
    doc_pdf = extract_document(pdf60, "application/pdf", max_bytes=2 * 1024 * 1024)
    assert doc_pdf.metadata["total_pages"] == 60
    assert "Page 60" in doc_pdf.text and len(doc_pdf.sections) == 60

    wb = Workbook()
    ws = wb.active
    ws.title = "财务"
    ws.append(["科目", "金额"])
    ws.append(["营收", 1000])
    buf = io.BytesIO()
    wb.save(buf)
    doc_xlsx = extract_document(buf.getvalue(), XLSX_MEDIA_TYPE, max_bytes=1024 * 1024)
    assert "财务" in doc_xlsx.outline and "营收\t1000" in doc_xlsx.text

    ocr_called = False

    async def fake_ocr(raw: bytes, media_type: str) -> str | None:
        nonlocal ocr_called
        ocr_called = True
        assert media_type == "application/pdf" and raw.startswith(b"%PDF-")
        return "OCR 识别出的合同关键条款"

    register_document_ocr_hook(fake_ocr)
    try:
        ocr_doc = await extract_document_async(_build_blank_pdf(), "application/pdf", max_bytes=1024 * 1024)
        assert ocr_called and "OCR 识别出的合同关键条款" in ocr_doc.text and ocr_doc.metadata["ocr_fallback"] is True
    finally:
        register_document_ocr_hook(None)

    settings = ArtifactStorageSettings()
    csv_art = await save_test_upload(b"a,b\n1,2\n", 1, filename="data.csv", settings=settings)
    json_art = await save_test_upload(b'{"k": 1}', 1, filename="cfg.json", settings=settings)
    yaml_art = await save_test_upload(b"env: prod\n", 1, filename="cfg.yaml", settings=settings)
    assert (csv_art.media_type, json_art.media_type, yaml_art.media_type) == ("text/csv", "application/json", "application/yaml")

    webp_buf = io.BytesIO()
    Image.new("RGB", (3000, 1500), color=(20, 120, 220)).save(webp_buf, format="WEBP")
    webp_art = await save_test_upload(webp_buf.getvalue(), 1, filename="hd.webp", settings=settings)
    assert webp_art.media_type == "image/webp"

    out_media, clean_bytes = normalize_image_for_vision(webp_buf.getvalue(), "image/webp")
    assert out_media == "image/jpeg"
    with Image.open(io.BytesIO(clean_bytes)) as resized:
        assert max(resized.width, resized.height) <= 2048


@pytest.mark.anyio
async def test_scanned_pdf_passthrough_ocr_cache_isolation_encrypted_and_manifest(tmp_path: Path) -> None:
    """验证扫描件 PDF 放行、OCR 缓存隔离、加密/损坏 PDF 精准报错、混合页提示与未内联附件清单。"""
    clear_derived_l1_cache()
    settings = ArtifactStorageSettings()

    scan_bytes = _build_image_only_pdf()
    scan_art = await save_test_upload(scan_bytes, 1, filename="scan.pdf", settings=settings)
    scan_doc = await extract_document_async(scan_bytes, "application/pdf", max_bytes=1024 * 1024)
    assert scan_doc.text == ""
    assert scan_doc.metadata["has_text_layer"] is False
    assert "status" not in scan_doc.metadata
    assert scan_doc.metadata["total_pages"] == 1
    assert scan_doc.metadata["embedded_images"] >= 1

    ctx_bytes = check_context_files([scan_art], {scan_art.id}, supports_vision=False, settings=settings)
    assert ctx_bytes > 0
    chunks, _ = await _build_attachment_chunks([scan_art], settings=settings)
    assert len(chunks) == 1
    parsed_ctx = json.loads(chunks[0][1])
    assert parsed_ctx["status"] == "no_text_layer"
    assert parsed_ctx["sandbox_path"] == "/input/scan.pdf"
    assert parsed_ctx["total_pages"] == 1

    async def fake_ocr(raw: bytes, media_type: str) -> str | None:
        return "后续挂载外部 OCR 识别正文"

    register_document_ocr_hook(fake_ocr)
    try:
        ocr_doc = await get_or_extract_document(
            scan_art.storage_key,
            expected_sha256=scan_art.sha256,
            expected_size=scan_art.byte_size,
            media_type="application/pdf",
            max_bytes=1024 * 1024,
            settings=settings,
        )
        assert ocr_doc.metadata.get("ocr_fallback") is True
        assert "后续挂载外部 OCR 识别正文" in ocr_doc.text
    finally:
        register_document_ocr_hook(None)

    owner_only_pdf = _build_encrypted_pdf(user_pw="", owner_pw="owner-secret")
    unlocked_doc = extract_document(owner_only_pdf, "application/pdf", max_bytes=1024 * 1024)
    assert "Unlocked encrypted PDF body" in unlocked_doc.text

    locked_pdf = _build_encrypted_pdf(user_pw="open-secret", owner_pw="owner-secret")
    locked_art = await save_test_upload(locked_pdf, 1, filename="locked.pdf", settings=settings)
    with pytest.raises(ArtifactValidationError) as locked_exc:
        await _build_attachment_chunks([locked_art], settings=settings)
    assert "打开密码" in str(locked_exc.value)
    assert "20 MiB" not in str(locked_exc.value)

    corrupt_pdf = b"%PDF-1.4\nnot-a-valid-xref-stream\n%%EOF"
    corrupt_art = await save_test_upload(corrupt_pdf, 1, filename="broken.pdf", settings=settings)
    with pytest.raises(ArtifactValidationError) as corrupt_exc:
        await _build_attachment_chunks([corrupt_art], settings=settings)
    assert "损坏" in str(corrupt_exc.value) or "无法解析" in str(corrupt_exc.value)
    assert "20 MiB" not in str(corrupt_exc.value)

    empty_docx_art = await save_test_upload(build_docx_bytes(""), 1, filename="empty.docx", settings=settings)
    with pytest.raises(ArtifactValidationError) as empty_docx_exc:
        await _build_attachment_chunks([empty_docx_art], settings=settings)
    assert "文档没有可提取的文本" in str(empty_docx_exc.value)

    hybrid_doc = extract_document(_build_hybrid_pdf(), "application/pdf", max_bytes=1024 * 1024)
    assert "Hybrid page 1 digital text" in hybrid_doc.text
    assert hybrid_doc.metadata["has_text_layer"] is True
    assert hybrid_doc.metadata["no_text_pages"] == [2]
    assert any("1 页未检测到可提取文字层" in w for w in hybrid_doc.warnings)

    img_buf = io.BytesIO()
    Image.new("RGB", (64, 64), color=(10, 20, 30)).save(img_buf, format="PNG")
    img_art = await save_test_upload(img_buf.getvalue(), 1, filename="pic.png", settings=settings)
    scan_art_dup = await save_test_upload(scan_bytes, 1, filename="scan.pdf", settings=settings)
    csv_art = await save_test_upload(b"k,v\na,1\n", 1, filename="table.csv", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "att-ctx.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=cached_password_hash("P@ss123456"), role=UserRole.USER, status=1))
            for art in (scan_art, img_art, scan_art_dup, csv_art):
                db.add(art)
            await db.flush()
            run = await create_run(db, 1, input_text="分析附件")
            await save_run_attachments(db, run.id, [scan_art, img_art, scan_art_dup, csv_art], {img_art.id, scan_art_dup.id})
        async with sessions() as db:
            loaded = await load_model_attachment_context(db, run.id, 1, settings=settings)
            image_parts = await load_model_image_context(db, run.id, 1, settings=settings)
        assert loaded is not None
        lines = [json.loads(line) for line in loaded.splitlines()]
        assert [entry["filename"] for entry in lines] == ["scan.pdf", "scan.pdf", "table.csv"]
        assert lines[0]["included_in_context"] is False and lines[0]["sandbox_path"] == "/input/scan.pdf"
        assert lines[1]["status"] == "no_text_layer" and lines[1]["sandbox_path"] == "/input/scan_2.pdf"
        assert lines[2]["included_in_context"] is False and lines[2]["sandbox_path"] == "/input/table.csv"
        assert any(isinstance(p, str) and "pic.png" in p for p in image_parts)
        binaries = [p for p in image_parts if isinstance(p, BinaryContent)]
        assert len(binaries) == 1
        assert binaries[0].media_type in {"image/png", "image/jpeg"}
        assert len(binaries[0].data) > 0
        assert not any(isinstance(p, dict) for p in image_parts)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_high_expansion_xlsx_uploads_and_submits_without_host_decompression_or_extraction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """解压超 60 MiB 的合法高压缩比 Excel 可通过上传门禁与发消息控制面预检，零宿主机提取且在沙箱运行走 Pointer-Only。"""
    settings = ArtifactStorageSettings(s3_bucket="y-point")
    raw_xlsx = _build_high_expansion_xlsx_bytes(target_uncompressed_bytes=62 * 1024 * 1024)
    assert len(raw_xlsx) < 2 * 1024 * 1024

    art = await save_test_upload(raw_xlsx, 1, filename="big_grid_report.xlsx", settings=settings)
    assert art.byte_size == len(raw_xlsx)

    async def _forbid_extract(*args, **kwargs):
        raise AssertionError("控制面 check_context_files 不应触发宿主机文档提取")

    monkeypatch.setattr(derived_module, "get_or_extract_document", _forbid_extract)
    checked_bytes = check_context_files([art], {art.id}, supports_vision=False, settings=settings)
    assert checked_bytes == art.byte_size

    engine = create_test_sqlite_engine(tmp_path / "office-decouple.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=cached_password_hash("P@ss123456"), role=UserRole.USER, status=1))
            db.add(art)
            await db.flush()
            run = await create_run(db, 1, input_text="分析这份大表")
            await save_run_attachments(db, run.id, [art], {art.id})
        async with sessions() as db:
            loaded = await load_model_attachment_context(
                db,
                run.id,
                1,
                settings=settings,
                has_file_read_tool=True,
                has_code_sandbox=True,
            )
        assert loaded is not None
        entry = json.loads(loaded)
        assert entry["sandbox_path"] == "/input/big_grid_report.xlsx"
        assert entry["included_in_context"] is False
        assert "content" not in entry
    finally:
        await engine.dispose()


def test_office_zip_structure_gate_still_blocks_macros_traversal_duplicates_and_missing_root(tmp_path: Path) -> None:
    """存储面零解压校验仍严格拦截宏、路径穿越、重复条目、加密条目与缺失必需 OOXML 入口。"""

    def _write_zip(name: str, entries: list[tuple[str, bytes, int]]) -> Path:
        target = tmp_path / name
        with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for entry_name, data, flag_bits in entries:
                info = zipfile.ZipInfo(entry_name)
                info.flag_bits = flag_bits
                zf.writestr(info, data)
        return target

    base = [("[Content_Types].xml", b"<Types/>", 0), ("xl/workbook.xml", b"<workbook/>", 0)]

    macro_path = _write_zip("macro.xlsx", [*base, ("xl/vbaProject.bin", b"macro", 0)])
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(macro_path, "macro.xlsx")

    trav_path = _write_zip("trav.xlsx", [*base, ("../evil.xml", b"x", 0)])
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(trav_path, "trav.xlsx")

    enc_path = _write_zip("enc.xlsx", [*base, ("xl/sheet1.xml", b"x", 0)])
    raw_enc = bytearray(enc_path.read_bytes())
    cd_sig = raw_enc.rfind(b"PK\x01\x02")
    assert cd_sig != -1
    raw_enc[cd_sig + 8] |= 0x01
    enc_path.write_bytes(bytes(raw_enc))
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(enc_path, "enc.xlsx")

    dup_path = _write_zip("dup.xlsx", [*base, ("xl/workbook.xml", b"<workbook/>", 0)])
    with pytest.raises(ArtifactValidationError, match="结构无效"):
        validate_file(dup_path, "dup.xlsx")

    missing_path = _write_zip("missing.xlsx", [("[Content_Types].xml", b"<Types/>", 0)])
    with pytest.raises(ArtifactValidationError, match="结构无效"):
        validate_file(missing_path, "missing.xlsx")


def test_pptx_host_parser_ignores_large_media_and_bounds_single_slide_xml() -> None:
    """PPTX 宿主机解析不被 >32 MiB 嵌入媒体误杀，同时对单个超大幻灯片 XML 施加安全上限。"""
    base_pptx = build_pptx_bytes([{"title": "封面", "bullets": ["核心结论"]}])

    media_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_pptx), "r") as src, zipfile.ZipFile(
        media_buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
    ) as dst:
        for item in src.infolist():
            dst.writestr(item, src.read(item.filename))
        dst.writestr("ppt/media/large_video.bin", b"\x00" * (36 * 1024 * 1024))
    parsed = extract_document(media_buf.getvalue(), PPTX_MEDIA_TYPE, max_bytes=1024 * 1024)
    assert "核心结论" in parsed.text

    bomb_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_pptx), "r") as src, zipfile.ZipFile(
        bomb_buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
    ) as dst:
        for item in src.infolist():
            if item.filename == "ppt/slides/slide1.xml":
                dst.writestr(item.filename, b" " * (_HOST_XML_PART_MAX_BYTES + 1024))
            else:
                dst.writestr(item, src.read(item.filename))
    with pytest.raises(ArtifactValidationError, match="安全限制"):
        extract_document(bomb_buf.getvalue(), PPTX_MEDIA_TYPE, max_bytes=1024 * 1024)


@pytest.mark.anyio
async def test_code_sandbox_routes_all_non_image_attachments_to_pointer_only_for_personal_and_space_runs(
    tmp_path: Path,
) -> None:
    """具备代码沙箱能力时，个人与群聊运行均将非图片附件走 Pointer-Only 清单，不内联正文，且保留完整性校验。"""
    settings = ArtifactStorageSettings(s3_bucket="y-point")
    xlsx_art = await save_test_upload(_build_xlsx_bytes(50), 1, filename="lines.xlsx", settings=settings)
    pdf_art = await save_test_upload(_build_pdf_bytes(), 1, filename="forecast.pdf", settings=settings)
    txt_art = await save_test_upload(("详细说明正文" * 200).encode("utf-8"), 1, filename="notes.txt", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "pointer-mode.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=cached_password_hash("P@ss123456"), role=UserRole.USER, status=1))
            db.add(CollabSpace(id="space-1", owner_id=1, title="覆冰群"))
            db.add(CollabSpaceMember(space_id="space-1", user_id=1, role="owner"))
            for art in (xlsx_art, pdf_art, txt_art):
                db.add(art)
            await db.flush()
            personal_run = await create_run(db, 1, input_text="生成覆冰分析报告")
            await save_run_attachments(
                db,
                personal_run.id,
                [xlsx_art, pdf_art, txt_art],
                {xlsx_art.id, pdf_art.id, txt_art.id},
            )
            space_run = await create_run(db, 1, input_text="群里生成覆冰分析报告", space_id="space-1")
            await save_run_attachments(
                db,
                space_run.id,
                [xlsx_art, pdf_art, txt_art],
                {xlsx_art.id, pdf_art.id, txt_art.id},
            )

        for target_run_id in (personal_run.id, space_run.id):
            async with sessions() as db:
                loaded = await load_model_attachment_context(
                    db,
                    target_run_id,
                    1,
                    settings=settings,
                    has_file_read_tool=True,
                    has_code_sandbox=True,
                )
            assert loaded is not None
            entries = [json.loads(line) for line in loaded.splitlines()]
            assert [e["filename"] for e in entries] == ["lines.xlsx", "forecast.pdf", "notes.txt"]
            assert [e["sandbox_path"] for e in entries] == ["/input/lines.xlsx", "/input/forecast.pdf", "/input/notes.txt"]
            assert all(e["included_in_context"] is False for e in entries)
            assert all("content" not in e for e in entries)
            assert "500kV测试线路" not in loaded
            assert "详细说明正文" not in loaded

        async with sessions.begin() as db:
            tampered = await db.get(type(xlsx_art), xlsx_art.id)
            assert tampered is not None
            tampered.byte_size += 1
        async with sessions() as db:
            with pytest.raises(AttachmentContextUnavailable):
                await load_model_attachment_context(
                    db,
                    personal_run.id,
                    1,
                    settings=settings,
                    has_file_read_tool=True,
                    has_code_sandbox=True,
                )
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_readonly_file_tool_pointers_utf8_text_and_inlines_binary_office(tmp_path: Path) -> None:
    """仅有 read_file 而无代码沙箱时：UTF-8 文本走 Pointer-Only，二进制 Office/PDF 回退有界文本内联。"""
    settings = ArtifactStorageSettings(s3_bucket="y-point")
    csv_art = await save_test_upload(b"col1,col2\nalpha,100\n", 1, filename="data.csv", settings=settings)
    xlsx_art = await save_test_upload(_build_xlsx_bytes(5), 1, filename="small.xlsx", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "readonly-fs.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=cached_password_hash("P@ss123456"), role=UserRole.USER, status=1))
            db.add_all([csv_art, xlsx_art])
            await db.flush()
            run = await create_run(db, 1, input_text="分析表格")
            await save_run_attachments(db, run.id, [csv_art, xlsx_art], {csv_art.id, xlsx_art.id})

        async with sessions() as db:
            loaded = await load_model_attachment_context(
                db,
                run.id,
                1,
                settings=settings,
                has_file_read_tool=True,
                has_code_sandbox=False,
                max_inline_tokens=4_000,
            )
        assert loaded is not None
        entries = [json.loads(line) for line in loaded.splitlines()]
        assert entries[0]["filename"] == "data.csv"
        assert entries[0]["included_in_context"] is False
        assert entries[0]["sandbox_path"] == "/input/data.csv"
        assert "content" not in entries[0]

        assert entries[1]["filename"] == "small.xlsx"
        assert entries[1]["sandbox_path"] == "/input/small.xlsx"
        assert "500kV测试线路-0001" in entries[1]["content"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_pure_chat_fallback_caps_inline_text_and_short_circuits_at_zero_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """无工具回退路径受 max_inline_tokens 约束；预算耗尽后后续附件直接短路为清单，不拉取 S3。"""
    settings = ArtifactStorageSettings(s3_bucket="y-point")
    big_xlsx = await save_test_upload(_build_xlsx_bytes(120), 1, filename="huge.xlsx", settings=settings)
    second_txt = await save_test_upload(b"never-fetched-body", 1, filename="second.txt", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "pure-chat.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=cached_password_hash("P@ss123456"), role=UserRole.USER, status=1))
            db.add_all([big_xlsx, second_txt])
            await db.flush()
            run = await create_run(db, 1, input_text="帮我看下表格")
            await save_run_attachments(db, run.id, [big_xlsx, second_txt], {big_xlsx.id, second_txt.id})

        extracted_keys: list[str] = []
        orig_extract = context_module.get_or_extract_document

        async def _tracking_extract(storage_key: str, *args, **kwargs):
            extracted_keys.append(storage_key)
            return await orig_extract(storage_key, *args, **kwargs)

        monkeypatch.setattr(context_module, "get_or_extract_document", _tracking_extract)

        async with sessions() as db:
            loaded = await load_model_attachment_context(
                db,
                run.id,
                1,
                settings=settings,
                has_file_read_tool=False,
                has_code_sandbox=False,
                max_inline_tokens=150,
            )
        assert loaded is not None
        entries = [json.loads(line) for line in loaded.splitlines()]
        assert len(entries) == 2
        assert entries[0]["filename"] == "huge.xlsx"
        assert entries[0]["sandbox_path"] == "/input/huge.xlsx"
        assert entries[0]["truncated"] is True
        assert "上下文安全预算" in entries[0]["notice"]
        assert len(entries[0]["content"]) < 600

        # 第二个附件因 remaining_tokens == 0 直接短路为非内联清单，未触发 get_or_extract_document
        assert entries[1]["filename"] == "second.txt"
        assert entries[1]["included_in_context"] is False
        assert "content" not in entries[1]
        assert extracted_keys == [big_xlsx.storage_key]
    finally:
        await engine.dispose()


def test_truncate_text_to_token_budget_matches_estimate_tokens_exactly() -> None:
    """单趟扫描截断与 estimate_tokens 规则完全一致（含中英混排、边界与零预算）。"""
    assert _truncate_text_to_token_budget("", 10) == ("", False)
    assert _truncate_text_to_token_budget("abc", 0) == ("", True)
    assert _truncate_text_to_token_budget("abcd", 1) == ("abcd", False)
    assert _truncate_text_to_token_budget("abcdefgh", 1) == ("abcdefg", True)
    assert _truncate_text_to_token_budget("你好世界", 2) == ("你好", True)
    mixed = "ab你cdef世界ghij"
    for budget in range(1, estimate_tokens(mixed) + 2):
        clipped, truncated = _truncate_text_to_token_budget(mixed, budget)
        assert estimate_tokens(clipped) <= budget
        if truncated:
            assert len(clipped) < len(mixed)
            assert estimate_tokens(mixed[: len(clipped) + 1]) > budget
        else:
            assert clipped == mixed
