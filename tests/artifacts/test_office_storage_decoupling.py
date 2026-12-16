# -*- coding: utf-8 -*-
"""验证存储面（零解压 O(1) 结构门禁）、控制面（零同步提取预检）与宿主机解析面彻底解耦。"""

from __future__ import annotations

import io
import json
from pathlib import Path
import zipfile

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.base import Base
from app.services.artifacts.codecs import (
    _HOST_XML_PART_MAX_BYTES,
    ArtifactValidationError,
    parse_pptx_slides,
    validate_file,
)
from app.services.artifacts.context import (
    check_context_files,
    load_model_attachment_context,
    save_run_attachments,
)
import app.services.artifacts.derived as derived_module
from app.services.runs.lifecycle import create_run
from tests.support.artifacts import build_pptx_bytes, save_test_upload
from tests.support.v2 import create_test_sqlite_engine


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
async def test_high_expansion_xlsx_uploads_and_submits_without_host_decompression_or_extraction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """解压超 60 MiB 的合法高压缩比 Excel 可通过上传门禁与发消息控制面预检，零宿主机提取且在沙箱运行走 Pointer-Only。"""
    settings = ArtifactStorageSettings(s3_bucket="y-point")
    raw_xlsx = _build_high_expansion_xlsx_bytes(target_uncompressed_bytes=62 * 1024 * 1024)
    assert len(raw_xlsx) < 2 * 1024 * 1024

    # 1. 存储面上传：零解压校验直接放行
    art = await save_test_upload(raw_xlsx, 1, filename="big_grid_report.xlsx", settings=settings)
    assert art.byte_size == len(raw_xlsx)

    # 2. 控制面发消息预检：严禁触发 S3 读取或宿主机文档提取
    async def _forbid_extract(*args, **kwargs):
        raise AssertionError("控制面 check_context_files 不应触发宿主机文档提取")

    monkeypatch.setattr(derived_module, "get_or_extract_document", _forbid_extract)
    checked_bytes = await check_context_files([art], {art.id}, supports_vision=False, settings=settings)
    assert checked_bytes == art.byte_size

    # 3. 沙箱运行期：Pointer-Only 清单直接指向 /input/big_grid_report.xlsx
    engine = create_test_sqlite_engine(tmp_path / "office-decouple.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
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

    # 含 VBA 宏
    macro_path = _write_zip("macro.xlsx", [*base, ("xl/vbaProject.bin", b"macro", 0)])
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(macro_path, "macro.xlsx")

    # 含路径穿越
    trav_path = _write_zip("trav.xlsx", [*base, ("../evil.xml", b"x", 0)])
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(trav_path, "trav.xlsx")

    # 含加密条目（在写出后的 ZIP 中央目录中将目标条目的 general purpose bit 0 置 1）
    enc_path = _write_zip("enc.xlsx", [*base, ("xl/sheet1.xml", b"x", 0)])
    raw_enc = bytearray(enc_path.read_bytes())
    cd_sig = raw_enc.rfind(b"PK\x01\x02")
    assert cd_sig != -1
    raw_enc[cd_sig + 8] |= 0x01
    enc_path.write_bytes(bytes(raw_enc))
    with pytest.raises(ArtifactValidationError, match="不允许的内容"):
        validate_file(enc_path, "enc.xlsx")

    # 重复条目名
    dup_path = _write_zip("dup.xlsx", [*base, ("xl/workbook.xml", b"<workbook/>", 0)])
    with pytest.raises(ArtifactValidationError, match="结构无效"):
        validate_file(dup_path, "dup.xlsx")

    # 缺失必需入口 xl/workbook.xml
    missing_path = _write_zip("missing.xlsx", [("[Content_Types].xml", b"<Types/>", 0)])
    with pytest.raises(ArtifactValidationError, match="结构无效"):
        validate_file(missing_path, "missing.xlsx")


def test_pptx_host_parser_ignores_large_media_and_bounds_single_slide_xml() -> None:
    """PPTX 宿主机解析不被 >32 MiB 嵌入媒体误杀，同时对单个超大幻灯片 XML 施加安全上限。"""
    base_pptx = build_pptx_bytes([{"title": "封面", "bullets": ["核心结论"]}])

    # 追加 >35 MiB 的高压缩比嵌入媒体文件到 ppt/media/，解析应正常成功
    media_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_pptx), "r") as src, zipfile.ZipFile(
        media_buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
    ) as dst:
        for item in src.infolist():
            dst.writestr(item, src.read(item.filename))
        dst.writestr("ppt/media/large_video.bin", b"\x00" * (36 * 1024 * 1024))
    parsed = parse_pptx_slides(media_buf.getvalue())
    assert "核心结论" in parsed.text

    # 单个幻灯片 XML 超过 _HOST_XML_PART_MAX_BYTES 仍被宿主机解析器拦截
    bomb_buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_pptx), "r") as src, zipfile.ZipFile(
        bomb_buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
    ) as dst:
        for item in src.infolist():
            if item.filename == "ppt/slides/slide1.xml":
                dst.writestr(item.filename, b" " * (_HOST_XML_PART_MAX_BYTES + 1024))
            else:
                dst.writestr(item, src.read(item.filename))
    with pytest.raises(ArtifactValidationError, match="安全读取限制"):
        parse_pptx_slides(bomb_buf.getvalue())
