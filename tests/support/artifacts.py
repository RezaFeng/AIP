# -*- coding: utf-8 -*-
"""测试辅助 Office/PDF 字节生成器、静态代码沙箱与内存 S3 后端。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError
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


@dataclass(frozen=True)
class RecordedInput:
    filename: str
    content: bytes


class _StaticSandboxInstance:
    def __init__(self, provider: "StaticCodeSandbox", sandbox_id: str) -> None:
        self._provider = provider
        self.sandbox_id = sandbox_id
        self.context_id: str | None = f"ctx-{sandbox_id}"
        self.files: dict[str, bytes] = {}
        self.inputs: dict[str, bytes] = {}
        self.skills: dict[str, bytes] = {}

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

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        if append and rel_path in self.files:
            self.files[rel_path] = self.files[rel_path] + data
        else:
            self.files[rel_path] = data
        return len(self.files[rel_path])

    async def read_file(self, rel_path: str) -> bytes:
        if rel_path not in self.files:
            raise FileNotFoundError(rel_path)
        return self.files[rel_path]

    async def list_files(self):
        from app.services.sandbox.contract import SandboxFileEntry

        return [
            SandboxFileEntry(path=p, byte_size=len(raw))
            for p, raw in sorted(self.files.items())
        ]

    async def grep_files(self, query):
        from app.services.sandbox.grep_kernel import grep_bytes_map

        target = self.inputs if query.root == "input" else self.skills if query.root == "skills" else self.files
        return grep_bytes_map(target, query)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        self.inputs[filename] = data
        return len(data)

    async def read_input_file(self, filename: str) -> bytes:
        if filename not in self.inputs:
            raise FileNotFoundError(filename)
        return self.inputs[filename]

    async def delete_input_file(self, filename: str) -> None:
        self.inputs.pop(filename, None)

    async def list_input_files(self):
        from app.services.sandbox.contract import SandboxFileEntry

        return [
            SandboxFileEntry(path=name, byte_size=len(raw))
            for name, raw in sorted(self.inputs.items())
        ]

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.skills[rel_path] = data
        return len(data)

    async def read_skill_file(self, rel_path: str) -> bytes:
        if rel_path not in self.skills:
            raise FileNotFoundError(rel_path)
        return self.skills[rel_path]

    async def delete_skill_file(self, rel_path: str) -> None:
        self.skills.pop(rel_path, None)

    async def list_skill_files(self):
        from app.services.sandbox.contract import SandboxFileEntry

        return [
            SandboxFileEntry(path=p, byte_size=len(raw))
            for p, raw in sorted(self.skills.items())
        ]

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

    def __init__(self, responses: Sequence[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, list[Any]]] = []
        self._instances: dict[str, _StaticSandboxInstance] = {}
        self._counter = 0

    async def create_session_sandbox(self, *, scope_key: str, ttl_seconds: int) -> _StaticSandboxInstance:
        self._counter += 1
        inst = _StaticSandboxInstance(self, f"static-{self._counter}")
        self._instances[inst.sandbox_id] = inst
        return inst

    async def connect_session_sandbox(self, sandbox_id: str, *, context_id: str | None) -> _StaticSandboxInstance | None:
        return self._instances.get(sandbox_id)

    async def run_ephemeral_command(self, **kwargs):
        return 0, b"{}", b""

    async def aclose(self) -> None:
        self._instances.clear()

    def manager(self, settings=None):
        from app.services.sandbox.sessions import SandboxSessionManager

        return SandboxSessionManager(backend=self, settings=settings)


class MemoryS3:
    """实现私有文件流程（含命名空间隔离、HeadObject ETag 与 Range 区间读）的内存 S3 兼容桩。"""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.encryption: list[str] = []
        self.list_calls: list[dict] = []
        self.head_calls: list[str] = []
        self.get_calls: list[str] = []

    def _etag(self, data: bytes) -> str:
        import hashlib

        return f'"{hashlib.md5(data).hexdigest()}"'

    def upload_file(self, path: str, bucket: str, key: str, *, ExtraArgs: dict) -> None:
        assert bucket == "private-test" and key.startswith("y-point/artifacts/")
        self.encryption.append(ExtraArgs["ServerSideEncryption"])
        self.objects[key] = Path(path).read_bytes()

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ServerSideEncryption: str = "AES256") -> dict:
        assert Bucket == "private-test" and Key.startswith("y-point/artifacts/")
        self.objects[Key] = bytes(Body)
        return {"ETag": self._etag(self.objects[Key])}

    def head_object(self, *, Bucket: str, Key: str) -> dict:
        assert Bucket == "private-test"
        self.head_calls.append(Key)
        if Key not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": "missing"}},
                "HeadObject",
            )
        data = self.objects[Key]
        return {"ContentLength": len(data), "ETag": self._etag(data)}

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None) -> dict:
        assert Bucket == "private-test"
        self.get_calls.append(Key)
        if Key not in self.objects:
            raise ClientError(
                {
                    "Error": {
                        "Code": "NoSuchKey",
                        "Message": "missing",
                    },
                },
                "GetObject",
            )
        data = self.objects[Key]
        if Range and Range.startswith("bytes="):
            start_s, end_s = Range[6:].split("-", 1)
            start = int(start_s)
            end = int(end_s) if end_s else len(data) - 1
            sliced = data[start : end + 1]
            return {"Body": BytesIO(sliced), "ContentLength": len(sliced), "ETag": self._etag(data)}
        return {
            "Body": BytesIO(data),
            "ContentLength": len(data),
            "ETag": self._etag(data),
        }

    def delete_object(self, *, Bucket: str, Key: str) -> None:
        assert Bucket == "private-test"
        self.objects.pop(Key, None)

    def list_objects_v2(self, *, Bucket: str, Prefix: str, MaxKeys: int, ContinuationToken: str | None = None) -> dict:
        assert Bucket == "private-test"
        assert Prefix.startswith("y-point/artifacts/")
        self.list_calls.append(
            {
                "Prefix": Prefix,
                "MaxKeys": MaxKeys,
                "ContinuationToken": ContinuationToken,
            },
        )
        old = datetime.now(timezone.utc) - timedelta(hours=2)
        keys = sorted(key for key in self.objects if key.startswith(Prefix))
        start = 0 if ContinuationToken is None else next((index for index, key in enumerate(keys) if key > ContinuationToken), len(keys))
        page = keys[start : start + MaxKeys]
        return {
            "Contents": [
                {
                    "Key": key,
                    "LastModified": old,
                }
                for key in page
            ],
            "IsTruncated": start + MaxKeys < len(keys),
            "NextContinuationToken": page[-1] if start + MaxKeys < len(keys) else None,
        }


async def save_test_upload(upload_or_data, owner_id: int, root: Path, *, filename: str | None = None, **kwargs):
    """测试辅助上传：兼容 UploadFile 或裸字节，委托给 UploadPayload + save_upload_payload。"""
    from app.services.artifacts.store import UploadPayload, save_upload_payload

    if isinstance(upload_or_data, (bytes, bytearray)):
        raw = bytes(upload_or_data)
        name = filename or "upload.txt"
    else:
        raw = await upload_or_data.read()
        await upload_or_data.close()
        name = filename if filename is not None else (upload_or_data.filename or "")

    async def _chunks():
        if raw:
            yield raw

    return await save_upload_payload(UploadPayload(filename=name, chunks=_chunks(), content_length=len(raw)), owner_id, root, **kwargs)


async def seed_ready_generated_artifact(
    sessions,
    run_id: str,
    publication_key: str,
    filename: str,
    content: bytes,
    root: Path,
    *,
    settings=None,
):
    """测试辅助：为已完成 Run 写入一条 READY 生成产物与物理正文。"""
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
    await write_bytes_blob(root, key, content, settings=settings)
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
