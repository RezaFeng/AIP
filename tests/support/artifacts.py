# -*- coding: utf-8 -*-
"""测试辅助 Office/PDF 字节生成器、静态代码沙箱与产物测试辅助函数。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
import hashlib
from io import BytesIO
from pathlib import Path
import tempfile
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from docx import Document
from openpyxl import Workbook
from pptx import Presentation
from pptx.util import Inches
from reportlab.lib.pagesizes import A4
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.cidfonts import UnicodeCIDFont
from reportlab.pdfgen import canvas

from tests.support.sandbox import InMemorySandboxFiles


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


@dataclass(frozen=True)
class RecordedInput:
    filename: str
    content: bytes


class _StaticSandboxInstance(InMemorySandboxFiles):
    def __init__(self, provider: "StaticCodeSandbox", sandbox_id: str) -> None:
        super().__init__()
        self._provider = provider
        self.sandbox_id = sandbox_id
        self.context_id: str | None = f"ctx-{sandbox_id}"

    async def exec_python(self, code: str, *, timeout_seconds: int):
        from app.services.sandbox.contract import SandboxExecResult

        input_files = [
            RecordedInput(filename=name, content=raw)
            for name, raw in sorted(self.inputs.items())
        ]
        self._provider.calls.append((code, input_files))
        item = self._provider._responses.pop(0) if len(self._provider._responses) > 1 else self._provider._responses[0]
        if callable(item):
            item = item(code, input_files)
        if isinstance(item, SandboxExecResult):
            return item
        if isinstance(item, dict):
            for rel_path, raw in item.items():
                self.files[rel_path] = raw
        return SandboxExecResult(
            exit_code=0,
            stdout="ok\n",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=10,
        )

    async def exec_bash(self, command: str, *, cwd: str = "/workspace", timeout_seconds: int, env=None):
        from app.services.sandbox.contract import SandboxExecResult

        return SandboxExecResult(
            exit_code=0,
            stdout="",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=5,
        )

    async def grep_files(self, query):
        from app.services.sandbox.grep_kernel import grep_bytes_map

        target = self.inputs if query.root == "input" else self.skills if query.root == "skills" else self.files
        return grep_bytes_map(target, query)

    async def export_workspace_tar(self) -> bytes:
        return b""

    async def import_workspace_tar(self, archive: bytes) -> None:
        return None

    async def renew(self, ttl_seconds: int) -> None:
        return None

    async def destroy(self) -> None:
        self._provider._instances.pop(self.sandbox_id, None)


class StaticCodeSandbox:
    backend_name = "static-test"
    supports_background_commands = True

    @property
    def capabilities(self):
        from app.services.sandbox.contract import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    def __init__(self, responses: Sequence[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, list[Any]]] = []
        self._instances: dict[str, _StaticSandboxInstance] = {}
        self._counter = 0

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts: Sequence[Any] = (),
        resource_spec: Any = None,
        lease_id: int | None = None,
        workspace_readonly: bool = False,
        workspace_source_scope_key: str | None = None,
        mount_plan: Any = None,
        **_extra: Any,
    ) -> _StaticSandboxInstance:
        del scope_key, ttl_seconds, skill_mounts, resource_spec, lease_id, workspace_readonly, workspace_source_scope_key, mount_plan, _extra
        self._counter += 1
        inst = _StaticSandboxInstance(self, f"static-{self._counter}")
        self._instances[inst.sandbox_id] = inst
        return inst

    async def connect_session_sandbox(self, sandbox_id: str) -> _StaticSandboxInstance | None:
        return self._instances.get(sandbox_id)

    async def aclose(self) -> None:
        self._instances.clear()

    def manager(self, settings=None):
        from app.services.sandbox.sessions import SandboxSessionManager

        return SandboxSessionManager(backend=self, settings=settings)


def parse_presigned_s3_url(upload_url: str) -> tuple[str, str]:
    """从预签名 path-style URL 解析 (bucket, key)。"""
    parsed = urlsplit(upload_url)
    path = unquote(parsed.path).lstrip("/")
    bucket, sep, key = path.partition("/")
    if not sep or not bucket or not key:
        raise ValueError(f"无法从预签名 URL 解析 bucket/key：{upload_url}")
    return bucket, key


def put_presigned_upload(
    upload_url: str,
    content: bytes,
    *,
    s3_client: Any | None = None,
    content_type: str | None = None,
) -> tuple[str, str]:
    """模拟浏览器直传 S3：解析预签名 URL 并将字节写入当前内存 S3 客户端。"""
    import app.services.artifacts.blob as _blob_module

    bucket, key = parse_presigned_s3_url(upload_url)
    client = s3_client if s3_client is not None else _blob_module._get_s3_client()
    extra = {"ContentType": content_type} if content_type else {}
    client.put_object(Bucket=bucket, Key=key, Body=bytes(content), **extra)
    return bucket, key


async def presigned_upload_file(
    client: Any,
    headers: dict[str, str],
    filename: str,
    content: bytes,
    *,
    content_type: str | None = None,
    s3_client: Any | None = None,
) -> dict[str, Any]:
    """通过真实两阶段 HTTP 接口（init -> S3 PUT -> complete）上传单个私有文件并返回 Artifact JSON。"""
    payload: dict[str, Any] = {"filename": filename, "byte_size": len(content)}
    if content_type is not None:
        payload["content_type"] = content_type
    init_resp = await client.post("/api/v2/artifacts/uploads/init", headers=headers, json=payload)
    assert init_resp.status_code == 201, init_resp.text
    init_body = init_resp.json()
    put_presigned_upload(
        init_body["upload_url"],
        content,
        s3_client=s3_client,
        content_type=init_body.get("headers", {}).get("Content-Type"),
    )
    complete_resp = await client.post(
        f"/api/v2/artifacts/uploads/{init_body['artifact_id']}/complete",
        headers=headers,
    )
    assert complete_resp.status_code == 200, complete_resp.text
    return complete_resp.json()


async def save_test_upload(upload_or_data, owner_id: int, *, filename: str | None = None, settings=None):
    """纯单测辅助上传：离线校验文件、写入内存 S3 并构造 READY Artifact（不依赖已删除的 multipart 入口）。"""
    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.settings import ArtifactStorageSettings
    from app.models.artifact import Artifact
    from app.models.base import shanghai_now
    from app.services.artifacts.blob import write_bytes_blob
    from app.services.artifacts.codecs import (
        ArtifactTooLargeError,
        ArtifactValidationError,
        image_upload_max_bytes,
        upload_limit_for_filename,
        validate_file,
        validate_upload_filename,
    )

    active = settings if settings is not None else ArtifactStorageSettings()
    if active.retention_days < 1:
        raise ArtifactValidationError("文件保留天数必须大于零")
    if isinstance(upload_or_data, (bytes, bytearray)):
        raw = bytes(upload_or_data)
        name = filename or "upload.txt"
    else:
        raw = await upload_or_data.read()
        await upload_or_data.close()
        name = filename if filename is not None else (upload_or_data.filename or "")

    cleaned_name, _expected = validate_upload_filename(name)
    if not raw:
        raise ArtifactValidationError("文件不能为空")
    limit = upload_limit_for_filename(cleaned_name, active)
    if len(raw) > limit:
        raise ArtifactTooLargeError(f"单个文件超过 {limit / (1024 * 1024):g} MiB")

    with tempfile.NamedTemporaryFile(mode="wb", suffix=Path(cleaned_name).suffix, delete=False) as tmp:
        tmp.write(raw)
        tmp_path = Path(tmp.name)
    try:
        media_type = validate_file(tmp_path, cleaned_name, max_image_bytes=image_upload_max_bytes(active))
    finally:
        tmp_path.unlink(missing_ok=True)

    storage_key = uuid4().hex
    await write_bytes_blob(storage_key, raw, settings=active)
    return Artifact(
        id=str(uuid4()),
        owner_id=owner_id,
        filename=cleaned_name,
        media_type=media_type,
        byte_size=len(raw),
        sha256=hashlib.sha256(raw).hexdigest(),
        storage_key=storage_key,
        source=ArtifactOrigin.UPLOAD,
        state=ArtifactState.READY,
        expires_at=shanghai_now(naive=True) + timedelta(days=active.retention_days),
        is_deleted=0,
        status=1,
    )


async def seed_ready_generated_artifact(
    sessions,
    run_id: str,
    publication_key: str,
    filename: str,
    content: bytes,
    *,
    settings=None,
):
    """测试辅助：为已完成 Run 写入一条 READY 生成产物与 S3 正文。"""
    import hashlib
    from uuid import uuid4

    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.enums.run import RunEventType, RunState
    from app.models.artifact import Artifact
    from app.models.base import shanghai_now
    from app.models.run import AgentRun, AgentRunEvent
    from app.services.artifacts.blob import write_bytes_blob
    from app.services.artifacts.codecs import GENERATED_MEDIA_TYPES
    from app.services.runs.lifecycle import allocate_event_sequences

    key = uuid4().hex
    await write_bytes_blob(key, content, settings=settings)
    suffix = Path(filename).suffix.lower()
    media_type = GENERATED_MEDIA_TYPES.get(suffix, "text/plain")
    async with sessions.begin() as db:
        run = await db.get(AgentRun, run_id)
        assert run is not None
        artifact = Artifact(
            id=str(uuid4()),
            owner_id=run.owner_id,
            run_id=run_id,
            publication_key=publication_key,
            filename=filename,
            media_type=media_type,
            byte_size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            storage_key=key,
            source=ArtifactOrigin.GENERATED,
            state=ArtifactState.READY,
            expires_at=shanghai_now(naive=True) + timedelta(days=30),
            is_deleted=0,
            status=1,
        )
        db.add(artifact)
        await db.flush()
        seq = await allocate_event_sequences(db, run_id, 1)
        db.add(
            AgentRunEvent(
                run_id=run_id,
                sequence=seq,
                protocol_version=1,
                event_type=RunEventType.ARTIFACT_PUBLISHED,
                state=RunState.COMPLETED,
                artifact_id=artifact.id,
            )
        )
    return artifact
