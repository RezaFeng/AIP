# -*- coding: utf-8 -*-
"""验证办公文档预览、附件上下文抽取、视觉图片上下文与 PPTX 演示文稿全链路。"""

import app.services.artifacts.message_attachments as message_attachments
import app.services.artifacts.preview as preview_service
import app.services.tools.builtin.code_execution as code_execution_tool_module
import app.services.tools.builtin.session_files as session_files
import asyncio
import httpx
import io
import os
import pytest
from PIL import Image
from datetime import timedelta
from docx import Document
from fastapi import UploadFile
from io import BytesIO
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, get_buffer_string
from openpyxl import Workbook
from pathlib import Path
from pptx import Presentation
from pptx.util import Inches
from pypdf import PdfWriter
from reportlab.pdfgen import canvas
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from zipfile import ZipFile
from app.api.v1 import artifacts as artifact_api
from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin, ArtifactPreviewKind, ArtifactState
from app.core.password import hash_password
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRunMessage
from app.services.artifacts.attachment_text import context_max_bytes, extract_context_text
from app.services.artifacts.message_attachments import load_message_artifacts, load_model_attachment_context, load_run_context_artifact_ids
from app.services.artifacts.pptx_extract import PPTX_MEDIA_TYPE
from app.services.artifacts.preview import DOCX_MEDIA_TYPE, XLSX_MEDIA_TYPE, build_artifact_preview
from app.services.artifacts.store import ArtifactValidationError, artifact_root, save_upload, storage_path, validate_file
from app.services.harness.context import summary_messages_without_images
from app.services.harness.engine import execute_text_run
from app.services.harness.graph import build_readonly_checkpoint_graph, open_async_checkpointer
from app.services.runs.lifecycle import claim_run, complete_run, create_run, get_owned_messages
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.worker.dispatcher import dispatch_next_run
from tests.support.ag_ui import environment, read_thread_messages, submit_agent_run
from tests.support.artifacts import StaticCodeSandbox, build_docx_bytes, build_pdf_bytes, build_pptx_bytes, build_xlsx_bytes
from tests.support.models import ScriptedChatModel as ScriptedModel


# ── test_artifact_preview ──

def test_text_preview_formats_and_html_isolation() -> None:
    """文本不被误作 Markdown，HTML 去掉外部资源与事件，表格保留原值。"""
    text = "# 这只是普通文本\n<script>alert(1)</script>"
    result = build_artifact_preview("id", "text.md", "text/plain", text.encode())
    assert result.kind == ArtifactPreviewKind.TEXT and result.content == text
    result = build_artifact_preview("id", "report.md", "text/markdown", "# 标题\n- 正文".encode())
    assert result.kind == ArtifactPreviewKind.MARKDOWN and result.content.startswith("# 标题")
    result = build_artifact_preview("id", "data.json", "application/json", b'{"amount":123}')
    assert result.content == '{\n  "amount": 123\n}'
    content = (
        b'<h1 onclick="alert(1)">Title</h1><img src="https://example.test/track">'
        b'<iframe src="https://example.test"></iframe><a href="javascript:alert(1)">Link</a><script>alert(1)</script>'
    )
    result = build_artifact_preview("id", "report.html", "text/html", content)
    assert "<h1>Title</h1>" in result.content
    assert all(value not in result.content for value in ["<script", "onclick", "<img", "<iframe", "href=", "https://"])
    result = build_artifact_preview("id", "data.csv", "text/csv", '名称,说明\n项目,"含逗号,和\n换行"\n公式,=1+1'.encode())
    assert result.kind == ArtifactPreviewKind.SHEETS
    assert result.sheets[0].rows == [["名称", "说明"], ["项目", "含逗号,和\n换行"], ["公式", "=1+1"]]
    assert not result.truncated


def test_office_and_pdf_preview_preserves_content_order() -> None:
    """用真实 DOCX、PDF、XLSX 验证段落表格顺序、多工作表和不计算公式。"""
    document = Document()
    document.add_heading("差旅报告", level=1)
    document.add_paragraph("正文 <script> 不可执行")
    table = document.add_table(rows=1, cols=2)
    table.cell(0, 0).text = "金额"
    table.cell(0, 1).text = "100"
    document.add_paragraph("结束")
    output = BytesIO()
    document.save(output)
    result = build_artifact_preview("id", "report.docx", DOCX_MEDIA_TYPE, output.getvalue())
    assert "<h1>差旅报告</h1>" in result.content and "&lt;script&gt;" in result.content
    assert result.content.index("正文") < result.content.index("<table>") < result.content.index("结束")
    assert result.notice and not result.truncated
    data = build_pdf_bytes("# PDF preview\nTravel report body")
    result = build_artifact_preview("id", "report.pdf", "application/pdf", data)
    assert "第 1 页" in result.content and "Travel report body" in result.content
    workbook = Workbook()
    workbook.active.title = "统计"
    workbook.active.append(["月份", "金额"])
    workbook.active.append(["十一月", 100])
    workbook.create_sheet("公式").append(["=1+1", "https://example.test/"])
    output = BytesIO()
    workbook.save(output)
    workbook.close()
    result = build_artifact_preview("id", "data.xlsx", XLSX_MEDIA_TYPE, output.getvalue())
    assert [sheet.name for sheet in result.sheets] == ["统计", "公式"]
    assert result.sheets[0].rows == [["月份", "金额"], ["十一月", "100"]]
    assert result.sheets[1].rows[0][0] == "=1+1" and not result.truncated


def test_preview_bounds_and_invalid_containers(monkeypatch) -> None:
    """触发字符、行列、单元格、工作表及页数边界，并拒绝无效容器。"""
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_CHARS", 10)
    result = build_artifact_preview("id", "long.txt", "text/plain", "一".encode() * 11)
    assert result.content == "一" * 10 and result.truncated
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_CHARS", 1000)
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_ROWS", 2)
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_COLUMNS", 2)
    result = build_artifact_preview("id", "long.csv", "text/csv", b"a,b,c\n1,2,3\n4,5,6")
    assert result.truncated and result.sheets[0].rows == [["a", "b"], ["1", "2"]]
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_CELLS", 3)
    result = build_artifact_preview("id", "long.csv", "text/csv", b"a,b\n1,2")
    assert result.truncated and result.sheets[0].rows == [["a", "b"], ["1"]]
    monkeypatch.setattr(preview_service, "MAX_PREVIEW_SHEETS", 1)
    workbook = Workbook()
    workbook.active.append(["a"])
    workbook.create_sheet("second").append(["b"])
    output = BytesIO()
    workbook.save(output)
    workbook.close()
    result = build_artifact_preview("id", "sheets.xlsx", XLSX_MEDIA_TYPE, output.getvalue())
    assert result.truncated and len(result.sheets) == 1
    writer = PdfWriter()
    for _ in range(21):
        writer.add_blank_page(width=100, height=100)
    output = BytesIO()
    writer.write(output)
    result = build_artifact_preview("id", "report.pdf", "application/pdf", output.getvalue())
    assert result.truncated and result.content.count("<h2>") == 20
    writer.encrypt("private-password")
    output = BytesIO()
    writer.write(output)
    with pytest.raises(ValueError, match="加密 PDF"):
        build_artifact_preview("id", "encrypted.pdf", "application/pdf", output.getvalue())
    for filename, media_type, content in [("bad.docx", DOCX_MEDIA_TYPE, b"not-zip"), ("bad.pdf", "application/pdf", b"not-pdf")]:
        with pytest.raises(Exception):
            build_artifact_preview("id", filename, media_type, content)
    with pytest.raises(ValueError):
        build_artifact_preview("id", "image.png", "image/png", b"image")
    output = BytesIO()
    with ZipFile(output, "w") as archive:
        for index in range(1001):
            archive.writestr(str(index), "")
    with pytest.raises(ValueError, match="超过预览限制"):
        build_artifact_preview("id", "many.docx", DOCX_MEDIA_TYPE, output.getvalue())


def test_preview_api_authorization_storage_and_errors(tmp_path: Path, monkeypatch) -> None:
    """正式路由校验所有权、过期和删除状态，兼容私有存储且不泄漏路径。"""

    async def exercise() -> None:
        """在隔离库和临时文件中检查真实预览与下载接口契约。"""
        root = tmp_path / "files"
        root.mkdir()
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'preview.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor_id = 1
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

        async def database():
            """将正式路由绑定到隔离数据库。"""
            async with sessions() as db:
                yield db

        async def actor():
            """只覆盖身份提供器，保留业务文件授权检查。"""
            return Admin(id=actor_id, username="preview-user")

        monkeypatch.setitem(app.dependency_overrides, get_db_session, database)
        monkeypatch.setitem(app.dependency_overrides, get_current_admin, actor)
        monkeypatch.setattr(artifact_api, "artifact_root", lambda: root)
        identifiers = {}
        try:
            async with sessions.begin() as db:
                for label in ["ready", "deleted", "pending", "expired", "missing", "broken", "unsupported"]:
                    identifier = str(uuid4())
                    identifiers[label] = identifier
                    key = uuid4().hex
                    content = b"not-docx" if label == "broken" else "# 真实文档\n预览正文".encode()
                    if label != "missing":
                        (root / key).write_bytes(content)
                    db.add(
                        Artifact(
                            id=identifier,
                            owner_id=1,
                            filename="report.docx" if label == "broken" else "report.md",
                            media_type=DOCX_MEDIA_TYPE if label == "broken" else "image/png" if label == "unsupported" else "text/markdown",
                            byte_size=len(content),
                            sha256="a" * 64,
                            storage_key=key,
                            source=ArtifactOrigin.GENERATED,
                            state=ArtifactState.PENDING if label == "pending" else ArtifactState.READY,
                            is_deleted=1 if label == "deleted" else 0,
                            expires_at=shanghai_now(naive=True) - timedelta(seconds=1) if label == "expired" else None,
                        ),
                    )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                url = f"/api/v1/artifacts/{identifiers['ready']}/preview"
                response = await client.get(url)
                assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
                assert response.headers["x-content-type-options"] == "nosniff"
                data = response.json()["data"]
                assert data["kind"] == "markdown" and "预览正文" in data["content"]
                assert "storage_key" not in data and "owner_id" not in data and str(root) not in response.text
                original = await client.get(f"/api/v1/artifacts/{identifiers['ready']}/download")
                assert original.status_code == 200 and original.content.decode().startswith("# 真实文档")
                actor_id = 2
                assert (await client.get(url)).status_code == 404
                actor_id = 1
                assert (await client.get("/api/v1/artifacts/does-not-exist/preview")).status_code == 404
                for label in ["deleted", "pending", "expired", "missing"]:
                    assert (await client.get(f"/api/v1/artifacts/{identifiers[label]}/preview")).status_code == 404
                assert (await client.get(f"/api/v1/artifacts/{identifiers['unsupported']}/preview")).status_code == 415
                response = await client.get(f"/api/v1/artifacts/{identifiers['broken']}/preview")
                assert response.status_code == 422 and "not-docx" not in response.text

                async def object_content(root_path: Path, key: str, *, max_bytes: int) -> bytes:
                    """模拟私有对象读取，确认预览没有绑定本地路径或公开 URL。"""
                    assert root_path == root and max_bytes == 20 * 1024 * 1024
                    return b"# Private object preview"

                monkeypatch.setattr(artifact_api, "read_blob", object_content)
                assert "Private object preview" in (await client.get(url)).json()["data"]["content"]
                actor_id = 2
                assert (await client.get(url)).status_code == 404
                monkeypatch.delitem(app.dependency_overrides, get_current_admin)
                assert (await client.get(url)).status_code == 401
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_attachment_context_formats ──

def test_office_context_and_generated_artifact_sources(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证办公附件提取文本及生成产物的上下文来源引用。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：验证办公附件提取文本及生成产物的上下文来源引用。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'context.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        root = tmp_path / "private-artifacts"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(message_attachments, "artifact_root", lambda: root)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            sources = [
                ("reference.pdf", build_pdf_bytes("# PDF资料\n\nPDF关键字：赤壁")),
                ("reference.docx", build_docx_bytes("# DOCX资料\n\nDOCX关键字：夷陵" + "正文内容" * 2000)),
                ("reference.xlsx", build_xlsx_bytes([("数据表", [["事件", "年份"], ["夷陵之战", 222]])])),
                ("display.txt", b"display only"),
            ]
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="context-owner", password="unused", role="user", status=1, is_deleted=0))
                await db.flush()
                artifacts = []
                for filename, content in sources:
                    artifact, _ = await save_upload(UploadFile(file=io.BytesIO(content), filename=filename), 1, root)
                    db.add(artifact)
                    artifacts.append(artifact)
                run = await create_run(db, 1, input_text="请总结参考资料")
                message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id))
                db.add_all(
                    [
                        AgentMessageAttachment(
                            message_id=message_id,
                            artifact_id=item.id,
                            position=position,
                            filename=item.filename,
                            media_type=item.media_type,
                            byte_size=item.byte_size,
                            included_in_context=position < 3,
                        )
                        for position, item in enumerate(artifacts)
                    ],
                )
            async with sessions() as db:
                context = await load_model_attachment_context(db, run.id, 1)
                assert context is not None
                for term in ("赤壁", "夷陵", "数据表", "222"):
                    assert term in context
                assert "display only" not in context
                assert await load_run_context_artifact_ids(db, 1, [run.id]) == {
                    run.id: [item.id for item in artifacts[:3]],
                }
            async with sessions.begin() as db:
                claimed = await claim_run(db, run.id)
                await complete_run(db, run.id, claimed.lease_token, final_text="已生成总结")
                db.add(
                    Artifact(
                        id="11111111-1111-4111-8111-111111111111",
                        owner_id=1,
                        run_id=run.id,
                        filename="summary.txt",
                        media_type="text/plain",
                        byte_size=7,
                        sha256="a" * 64,
                        storage_key="a" * 32,
                        source="generated",
                        state="ready",
                        is_deleted=0,
                        status=1,
                    ),
                )
            async with sessions() as db:
                assistant = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "assistant"))
                linked = await load_message_artifacts(db, 1, [assistant])
                assert linked[assistant.id][0]["context_artifact_ids"] == [item.id for item in artifacts[:3]]
                assert await load_run_context_artifact_ids(db, 2, [run.id]) == {}
            async with sessions.begin() as db:
                source = await db.get(Artifact, artifacts[0].id)
                source.state = "deleted"
                source.is_deleted = 1
            async with sessions() as db:
                assert (await load_message_artifacts(db, 1, [assistant]))[assistant.id][0]["context_artifact_ids"] == [item.id for item in artifacts[:3]]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_unreadable_or_oversized_document_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证不可读或超出上下文大小限制的文档被拒绝。"""
    with pytest.raises(ValueError):
        extract_context_text(b"%PDF-1.4\n%%EOF", "application/pdf")
    blank = io.BytesIO()
    page = canvas.Canvas(blank)
    page.showPage()
    page.save()
    with pytest.raises(ValueError, match="文本"):
        extract_context_text(blank.getvalue(), "application/pdf")
    large = build_docx_bytes("x" * 1025)
    with pytest.raises(ValueError, match="上限"):
        extract_context_text(large, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", max_bytes=1024)


def test_attachment_text_accepts_twenty_mib_and_rejects_overflow() -> None:
    """按真实 UTF-8 字节验证 20 MiB 边界，防止只修改提示而没有放开预算。"""
    limit = 20 * 1024 * 1024
    assert context_max_bytes() == limit
    assert extract_context_text(b"x" * limit, "text/plain") == "x" * limit
    with pytest.raises(ValueError, match="20 MiB"):
        extract_context_text(b"x" * (limit + 1), "text/plain")
    with pytest.raises(ValueError, match="20 MiB"):
        extract_context_text(("中" * (limit // 3 + 1)).encode(), "text/plain")


def test_attachment_context_budget_includes_metadata_and_all_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """单文件可读仍须累计 JSON 元信息和其他文件，超限不能静默截断。"""

    async def exercise() -> None:
        """使用真实私有文件验证 worker 与预检查共用的上下文组装逻辑。"""
        monkeypatch.setattr(message_attachments, "artifact_root", lambda *_args, **_kwargs: tmp_path)
        payload = b"x" * (10 * 1024 * 1024)
        first, _ = await save_upload(UploadFile(file=io.BytesIO(payload), filename="first.txt"), 1, tmp_path)
        second, _ = await save_upload(UploadFile(file=io.BytesIO(payload), filename="second.txt"), 1, tmp_path)
        context = await message_attachments.build_attachment_context([first])
        assert context is not None and len(context.encode()) > len(payload)
        with pytest.raises(message_attachments.AttachmentContextUnavailable, match="20 MiB"):
            await message_attachments.build_attachment_context([first, second])

    asyncio.run(exercise())


# ── test_image_context ──

class VisionModel(FakeMessagesListChatModel):
    """允许假模型接入视觉会话的工具绑定接口。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        """兼容 Agent 的工具绑定接口。"""
        return self


def test_image_validation_and_summary_redaction(tmp_path: Path) -> None:
    """拒绝截断图片，摘要历史不包含检查点中的图片正文。"""
    image = BytesIO()
    Image.new("RGB", (16, 16), color="red").save(image, format="PNG")
    path = tmp_path / "image.png"
    path.write_bytes(image.getvalue()[:-12])
    with pytest.raises(ArtifactValidationError):
        validate_file(path, path.name)

    secret = "data:image/png;base64,SECRET_IMAGE_CONTENT"
    history = [
        HumanMessage(
            content=[
                {
                    "type": "text",
                    "text": "Describe the picture",
                },
                {
                    "type": "text",
                    "text": "Reference image.png",
                },
                {
                    "type": "image_url",
                    "image_url": {
                        "url": secret,
                    },
                },
            ],
        ),
    ]
    summary_input = get_buffer_string(summary_messages_without_images(history))
    assert "Describe the picture" in summary_input
    assert "Reference image.png" in summary_input
    assert "SECRET_IMAGE_CONTENT" not in summary_input
    assert secret in str(history[0].content)


@pytest.mark.parametrize(
    "live",
    [
        False,
        pytest.param(True, marks=pytest.mark.skipif(os.environ.get("YPOINT_TEST_OLLAMA_M4_IMAGE") != "1", reason="需显式启用真实图片验收")),
    ],
)
def test_image_context_requires_vision_and_rechecks_file(tmp_path: Path, monkeypatch, live: bool) -> None:
    """图片仅交给已验证视觉模型，文件删除后运行明确失败。"""

    async def exercise() -> None:
        """通过正式 HTTP 接口与隔离 worker 执行图片会话。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'images.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "artifacts"))

        async def test_session():
            """将请求绑定到隔离业务库。"""
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = test_session
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="vision-owner", password=hash_password("StrongPassword123"), role="user", status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            name="vision-provider",
                            name_key="vision-provider",
                            kind="ollama",
                            base_url="http://127.0.0.1:11434/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            provider_id=1,
                            external_id="gemma4:31b-cloud" if live else "vision-test",
                            display_name="Vision test",
                            verified_capabilities=["text"],
                            context_window=8192,
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ],
                )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post(
                    "/api/v1/auth/login",
                    json={
                        "identifier": "vision-owner",
                        "password": "StrongPassword123",
                    },
                )
                headers = {
                    "Authorization": f"Bearer {login.json()['data']['access_token']}",
                }
                agent = await client.post(
                    "/api/v1/agents",
                    headers=headers,
                    json={
                        "name": "Vision",
                        "default_model_id": 1,
                        "max_output_tokens": 256,
                    },
                )
                assert agent.status_code == 201, agent.text
                base = f"/api/v1/agents/{agent.json()['data']['id']}/sessions"
                session = await client.post(
                    base,
                    headers=headers,
                    json={
                        "title": "Vision session",
                    },
                )
                assert session.status_code == 201
                base += f"/{session.json()['data']['id']}"
                image = BytesIO()
                Image.new("RGB", (16, 16), color="red").save(image, format="PNG")
                bad = await client.post(
                    "/api/v1/artifacts/uploads",
                    headers=headers,
                    files={
                        "files": ("fake.png", b"not an image", "image/png"),
                    },
                )
                assert bad.status_code == 400
                uploaded = await client.post(
                    "/api/v1/artifacts/uploads",
                    headers=headers,
                    files={
                        "files": ("red.png", image.getvalue(), "image/png"),
                    },
                )
                assert uploaded.status_code == 201, uploaded.text
                image_id = uploaded.json()["data"][0]["id"]
                body = {
                    "input_text": "What color is this?",
                    "request_key": "vision-one",
                    "artifact_ids": [image_id],
                    "context_artifact_ids": [image_id],
                }
                rejected = await submit_agent_run(client, f"{base}/runs", headers=headers, json=body)
                assert rejected.status_code == 409
                async with sessions.begin() as db:
                    model = await db.get(ModelCatalog, 1)
                    model.verified_capabilities = ["text", "vision"]
                created = await submit_agent_run(client, f"{base}/runs", headers=headers, json=body)
                assert created.status_code == 201, created.text
                run_id = created.json()["data"]["id"]

                async def resolve_model(db, run):
                    """返回可观测的假视觉模型。"""
                    return VisionModel(responses=[AIMessage(content="Red")])

                result = await dispatch_next_run(
                    sessions,
                    tmp_path / "checkpoints.db",
                    **{}
                    if live
                    else {
                        "resolve_model": resolve_model,
                    },
                )
                assert result is not None and result.id == run_id and result.state == "completed"
                async with open_async_checkpointer(tmp_path / "checkpoints.db") as checkpointer:
                    graph = build_readonly_checkpoint_graph(checkpointer)
                    state = await graph.aget_state(
                        {
                            "configurable": {
                                "thread_id": session.json()["data"]["thread_id"],
                            },
                        },
                    )
                assert "messages" in state.values, tuple(state.values)
                image_urls = [
                    block["image_url"]["url"]
                    for message in state.values["messages"]
                    if message.type == "human"
                    for block in message.content
                    if isinstance(message.content, list)
                    if isinstance(block, dict) and block.get("type") == "image_url"
                ]
                assert len(image_urls) == 1
                assert image_urls[0].startswith("data:image/png;base64,")
                messages = (await read_thread_messages(client, f"{base}/messages", headers=headers)).json()["data"]
                assert messages[0]["attachments"][0]["artifact_id"] == image_id
                assert messages[0]["attachments"][0]["included_in_context"] is True
                assert "base64" not in str(messages)
                if live:
                    assert "red" in messages[-1]["content"].lower()
                    return

                deleted = await client.delete(f"/api/v1/artifacts/{image_id}", headers=headers)
                assert deleted.status_code == 200
                next_run = await submit_agent_run(
                    client,
                    f"{base}/runs",
                    headers=headers,
                    json={
                        "input_text": "Describe again",
                        "request_key": "vision-two",
                    },
                )
                assert next_run.status_code == 201
                next_result = await dispatch_next_run(sessions, tmp_path / "checkpoints.db", resolve_model=resolve_model)
                assert next_result is not None and next_result.state == "completed"
                history = (await read_thread_messages(client, f"{base}/messages", headers=headers)).json()["data"]
                assert history[0]["attachments"][0]["available"] is False
                assert (
                    await submit_agent_run(
                        client,
                        f"{base}/runs",
                        headers=headers,
                        json={
                            "input_text": "Use deleted image",
                            "request_key": "vision-three",
                            "artifact_ids": [image_id],
                            "context_artifact_ids": [image_id],
                        },
                    )
                ).status_code == 404
                another = await client.post(
                    "/api/v1/artifacts/uploads",
                    headers=headers,
                    files={
                        "files": ("red-again.png", image.getvalue(), "image/png"),
                    },
                )
                assert another.status_code == 201
                another_id = another.json()["data"][0]["id"]
                queued = await submit_agent_run(
                    client,
                    f"{base}/runs",
                    headers=headers,
                    json={
                        "input_text": "Describe this image",
                        "request_key": "vision-corrupt",
                        "artifact_ids": [another_id],
                        "context_artifact_ids": [another_id],
                    },
                )
                assert queued.status_code == 201
                async with sessions() as db:
                    stored = await db.get(Artifact, another_id)
                    storage_path(artifact_root(), stored.storage_key).write_bytes(b"tampered")
                failed = await dispatch_next_run(sessions, tmp_path / "checkpoints.db", resolve_model=resolve_model)
                assert failed is not None and failed.state == "failed" and failed.failure_code == "attachment_unavailable"
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(exercise())


# ── test_presentation_artifacts ──

def sample_deck() -> bytes:
    """提供含中文、表格和明确备注的真实双页演示文稿。"""
    return build_pptx_bytes(
        [
            {
                "title": "季度经营汇报",
                "content": "公开正文 <script>alert(1)</script>",
                "bullets": ["营收增长", "交付及时"],
                "notes": "仅供演讲者参考：关键结论",
            },
            {
                "title": "数据明细",
                "table": {"headers": ["项目", "金额"], "rows": [["营收", "120万元"], ["成本", "80万元"]]},
            },
        ],
    )


def test_presentation_is_real_editable_office_file(tmp_path: Path) -> None:
    """实际重开 PPTX，验证宽屏页、中文标题、表格、备注及可信媒体类型。"""
    content = sample_deck()
    file = tmp_path / "汇报.pptx"
    file.write_bytes(content)
    assert validate_file(file, file.name) == PPTX_MEDIA_TYPE
    assert validate_file(file, file.name, generated=True) == PPTX_MEDIA_TYPE
    with ZipFile(BytesIO(content)) as archive:
        assert "ppt/presentation.xml" in archive.namelist()
        assert "word/document.xml" not in archive.namelist()
    deck = Presentation(BytesIO(content))
    assert len(deck.slides) == 2 and deck.slide_width / deck.slide_height == pytest.approx(16 / 9, abs=0.01)
    assert deck.slides[0].shapes.title.text == "季度经营汇报"
    assert "仅供演讲者参考" in deck.slides[0].notes_slide.notes_text_frame.text
    table = next(shape.table for shape in deck.slides[1].shapes if shape.has_table)
    assert table.cell(1, 1).text == "120万元"
    extracted = extract_context_text(content, PPTX_MEDIA_TYPE)
    assert "第 1 页 · 季度经营汇报" in extracted and "第 2 页 · 数据明细" in extracted
    assert "演讲者备注" in extracted and "120万元" in extracted
    assert extracted.index("公开正文") < extracted.index("仅供演讲者参考") < extracted.index("数据明细")
    preview = build_artifact_preview("id", file.name, PPTX_MEDIA_TYPE, content)
    assert preview.kind == "html" and not preview.truncated
    assert preview.content.count('class="presentation-slide"') == 2
    assert "&lt;script&gt;" in preview.content and "<script>" not in preview.content
    assert "演讲者备注" in preview.content and "120万元" in preview.content
    assert "原始版式" in preview.notice


def test_presentation_excludes_hidden_content_and_external_links() -> None:
    """隐藏页和对象不进模型或预览，包内外链不被访问。"""
    deck = Presentation(BytesIO(sample_deck()))
    deck.slides[1]._element.set("show", "0")
    hidden = deck.slides[0].shapes.add_textbox(Inches(1), Inches(1), Inches(2), Inches(1))
    hidden.text = "隐藏对象机密"
    hidden._element.nvSpPr.cNvPr.set("hidden", "1")
    run = deck.slides[0].shapes.title.text_frame.paragraphs[0].runs[0]
    run.hyperlink.address = "https://example.invalid/never-fetch"
    output = BytesIO()
    deck.save(output)
    text = extract_context_text(output.getvalue(), PPTX_MEDIA_TYPE)
    preview = build_artifact_preview("id", "hidden.pptx", PPTX_MEDIA_TYPE, output.getvalue())
    for value in [text, preview.content]:
        assert "隐藏对象机密" not in value and "120万元" not in value and "never-fetch" not in value
        assert "季度经营汇报" in value
    assert "隐藏幻灯片已排除" in text


def test_presentation_bounds_and_invalid_input(tmp_path: Path, monkeypatch) -> None:
    """非法包体、预览截断及文本预算上限均有明确结果，不伪造成功文件。"""
    import app.services.artifacts.preview as artifact_preview
    import app.services.artifacts.attachment_text as attachment_text

    file = tmp_path / "fake.pptx"
    file.write_bytes(b"not-office")
    with pytest.raises(ArtifactValidationError):
        validate_file(file, file.name)
    with pytest.raises(ValueError):
        extract_context_text(b"not-office", PPTX_MEDIA_TYPE)
    monkeypatch.setattr(artifact_preview, "MAX_PREVIEW_PAGES", 1)
    preview = build_artifact_preview("id", "deck.pptx", PPTX_MEDIA_TYPE, sample_deck())
    assert preview.truncated and "数据明细" not in preview.content
    monkeypatch.setattr(attachment_text, "context_max_bytes", lambda: 32)
    with pytest.raises(ValueError, match="超过"):
        extract_context_text(sample_deck(), PPTX_MEDIA_TYPE)


@pytest.mark.parametrize("initial_refusal", [False, True])
def test_ag_ui_upload_pptx_reaches_model_and_generates_previewable_pptx(tmp_path: Path, monkeypatch, initial_refusal: bool) -> None:
    """通过真实上传、AG-UI 提交、Harness 和文件工具贯通上下文到可下载产物。"""

    async def exercise() -> None:
        """仅替换上游模型，保留真实鉴权、附件预检、数据库事务和工具执行。"""
        root = tmp_path / "files"
        root.mkdir(mode=0o700)
        for module in [artifact_api, code_execution_tool_module, message_attachments, session_files]:
            monkeypatch.setattr(module, "artifact_root", lambda: root)
        async with environment(tmp_path) as (sessions, client, headers):
            content = sample_deck()
            upload = await client.post(
                "/api/v1/artifacts/uploads",
                headers=headers,
                files={
                    "files": ("参考资料.pptx", content, PPTX_MEDIA_TYPE),
                },
            )
            assert upload.status_code == 201, upload.text
            uploaded = upload.json()["data"][0]
            assert uploaded["media_type"] == PPTX_MEDIA_TYPE
            props = {
                "artifact_ids": [uploaded["id"]],
                "context_artifact_ids": [uploaded["id"]],
            }
            checked = await client.post("/api/v1/agents/1/sessions/session/attachments/check", headers=headers, json=props)
            assert checked.status_code == 200, checked.text
            accepted = await submit_agent_run(
                client,
                "/api/v1/agents/1/sessions/session/runs",
                headers=headers,
                json={
                    "input_text": "根据附件生成 PPTX 演示文稿",
                    "request_key": "pptx-run",
                    **props,
                },
            )
            assert accepted.status_code == 201, accepted.text
            run_id = accepted.json()["data"]["id"]
            observed = []

            class ReadingModel(ScriptedModel):
                """记录模型真正接收的系统提示和附件上下文，不使用真实供应商。"""

                def _generate(self, messages, stop=None, run_manager=None, **kwargs):
                    """在实际模型调用位置记录输入，然后按脚本返回工具调用。"""
                    observed.extend(messages)
                    return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)

            model = ReadingModel(
                responses=[
                    *([AIMessage(content="暂不支持直接生成 PPTX，只能用 DOCX 替代。")] if initial_refusal else []),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "execute_python",
                                "args": {
                                    "code": "open('/output/季度汇报.pptx', 'wb').write(b'pptx')",
                                },
                                "id": "pptx-call",
                            }
                        ],
                    ),
                    AIMessage(content="已生成真实的 PowerPoint 演示文稿。"),
                ],
            )
            generated_pptx = build_pptx_bytes(
                [
                    {
                        "title": "季度汇报",
                        "bullets": ["营收120万元"],
                        "notes": "来自附件数据明细",
                    },
                ],
            )
            sandbox = StaticCodeSandbox([{"季度汇报.pptx": generated_pptx}])
            completed = await execute_text_run(
                sessions,
                run_id,
                model,
                tmp_path / "checkpoint.db",
                resolve_tools=make_worker_tool_resolver(sessions, sandbox_manager=sandbox.manager()),
            )
            assert completed.state == "completed" and completed.tool_call_count == 1
            model_input = "\n".join(str(message.content) for message in observed)
            assert "120万元" in model_input and "演讲者备注" in model_input
            if initial_refusal:
                assert "上一轮尚未交付满足本轮要求的文件" in model_input
            assert "execute_python" in model_input
            async with sessions() as db:
                artifact = await db.scalar(select(Artifact).where(Artifact.run_id == run_id))
                assert artifact.state == "ready" and artifact.filename == "季度汇报.pptx"
                messages = await get_owned_messages(db, run_id, 1)
                assert messages[-1].role == "assistant"
                assert "不支持" not in messages[-1].content and "DOCX" not in messages[-1].content
            response = await client.get(f"/api/v1/artifacts/{artifact.id}/preview", headers=headers)
            assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
            assert "季度汇报" in response.json()["data"]["content"]
            download = await client.get(f"/api/v1/artifacts/{artifact.id}/download", headers=headers)
            assert download.status_code == 200 and download.headers["content-type"] == PPTX_MEDIA_TYPE
            assert Presentation(BytesIO(download.content)).slides[0].shapes.title.text == "季度汇报"
            # 后续轮次按同一会话读取产物，继续使用公开文本提取与既有来源审计。
            next_run = await submit_agent_run(
                client,
                "/api/v1/agents/1/sessions/session/runs",
                headers=headers,
                json={
                    "input_text": "读取上次生成的文件",
                    "request_key": "pptx-read",
                },
            )
            from app.models.run import AgentRun
            from app.services.runs.lifecycle import claim_run

            async with sessions.begin() as db:
                run = await claim_run(db, next_run.json()["data"]["id"])
            async with sessions() as db:
                run = await db.get(AgentRun, run.id)
                resolved = await make_worker_tool_resolver(sessions)(db, run)
            read_tool = next(tool for tool in resolved.tools if tool.name == "read_session_file")
            result = await read_tool.ainvoke(
                {
                    "artifact_id": artifact.id,
                }
            )
            assert "120万元" in result

    asyncio.run(exercise())


def test_docx_cannot_satisfy_pptx_delivery(tmp_path: Path, monkeypatch) -> None:
    """模型只交付 DOCX 时不得宣告 PPTX 成功，也不发布替代文件。"""

    async def exercise() -> None:
        """沿真实 AG-UI 和执行器流程验证格式校验与失败暂存状态。"""
        root = tmp_path / "files"
        root.mkdir(mode=0o700)
        monkeypatch.setattr(code_execution_tool_module, "artifact_root", lambda: root)
        async with environment(tmp_path) as (sessions, client, headers):
            accepted = await submit_agent_run(
                client,
                "/api/v1/agents/1/sessions/session/runs",
                headers=headers,
                json={
                    "input_text": "生成 .pptx 演示文稿",
                    "request_key": "no-docx-substitute",
                },
            )
            model = ScriptedModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "execute_python",
                                "args": {
                                    "code": "open('/output/替代.docx', 'wb').write(b'docx')",
                                },
                                "id": "docx-substitute",
                            }
                        ],
                    ),
                    AIMessage(content="请把 Word 复制到 PowerPoint。"),
                    AIMessage(content="仅提供 Word 文件。"),
                ],
            )
            run_id = accepted.json()["data"]["id"]
            sandbox = StaticCodeSandbox([{"替代.docx": build_docx_bytes("# 幻灯片大纲\n用 DOCX 代替")}])
            result = await execute_text_run(
                sessions,
                run_id,
                model,
                tmp_path / "checkpoint.db",
                resolve_tools=make_worker_tool_resolver(sessions, sandbox_manager=sandbox.manager()),
            )
            assert result.state == "failed" and result.failure_code == "artifact_required"
            async with sessions() as db:
                artifacts = (await db.scalars(select(Artifact).where(Artifact.run_id == run_id))).all()
                assert artifacts and all(item.state == "pending" for item in artifacts)
                assert all(message.role != "assistant" for message in await get_owned_messages(db, run_id, 1))

    asyncio.run(exercise())
