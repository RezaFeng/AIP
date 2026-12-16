# -*- coding: utf-8 -*-
"""验证附件按工具能力分流为 Pointer-Only 清单（覆盖个人与群聊运行）及无工具回退的有界内联。"""

from __future__ import annotations

import io
import json
from pathlib import Path

from openpyxl import Workbook
import pytest
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.core.settings import ArtifactStorageSettings
from app.models.auth import Admin
from app.models.base import Base
from app.models.space import CollabSpace, CollabSpaceMember
from app.services.artifacts.context import (
    AttachmentContextUnavailable,
    load_model_attachment_context,
    save_run_attachments,
)
from app.services.runs.lifecycle import create_run
from tests.support.artifacts import save_test_upload
from tests.support.v2 import create_test_sqlite_engine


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


def _artifact_settings() -> ArtifactStorageSettings:
    return ArtifactStorageSettings(s3_bucket="y-point")


@pytest.mark.anyio
async def test_code_sandbox_routes_all_non_image_attachments_to_pointer_only_for_personal_and_space_runs(
    tmp_path: Path,
) -> None:
    """具备代码沙箱能力时，个人与群聊运行均将非图片附件走 Pointer-Only 清单，不内联正文，且保留完整性校验。"""
    settings = _artifact_settings()
    xlsx_art = await save_test_upload(_build_xlsx_bytes(50), 1, filename="lines.xlsx", settings=settings)
    pdf_art = await save_test_upload(_build_pdf_bytes(), 1, filename="forecast.pdf", settings=settings)
    txt_art = await save_test_upload(("详细说明正文" * 200).encode("utf-8"), 1, filename="notes.txt", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "pointer-mode.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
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

        # 完整性校验仍生效：若附件元数据被篡改，即便 Pointer-Only 也必须拒绝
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
async def test_readonly_file_tool_pointers_utf8_text_and_inlines_binary_office(
    tmp_path: Path,
) -> None:
    """仅有 read_file 而无代码沙箱时：UTF-8 文本走 Pointer-Only，二进制 Office/PDF 回退有界文本内联。"""
    settings = _artifact_settings()
    csv_art = await save_test_upload(b"col1,col2\nalpha,100\n", 1, filename="data.csv", settings=settings)
    xlsx_art = await save_test_upload(_build_xlsx_bytes(5), 1, filename="small.xlsx", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "readonly-fs.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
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
async def test_pure_chat_fallback_caps_inline_text_within_token_budget(
    tmp_path: Path,
) -> None:
    """无工作区/沙箱工具的纯对话回退路径受 max_inline_tokens 约束，超预算时明确截断并附带 sandbox_path 提示。"""
    settings = _artifact_settings()
    big_xlsx = await save_test_upload(_build_xlsx_bytes(120), 1, filename="huge.xlsx", settings=settings)

    engine = create_test_sqlite_engine(tmp_path / "pure-chat.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
            db.add(big_xlsx)
            await db.flush()
            run = await create_run(db, 1, input_text="帮我看下表格")
            await save_run_attachments(db, run.id, [big_xlsx], {big_xlsx.id})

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
        entry = json.loads(loaded)
        assert entry["filename"] == "huge.xlsx"
        assert entry["sandbox_path"] == "/input/huge.xlsx"
        assert entry["truncated"] is True
        assert "上下文安全预算" in entry["notice"]
        assert len(entry["content"]) < 600
    finally:
        await engine.dispose()
