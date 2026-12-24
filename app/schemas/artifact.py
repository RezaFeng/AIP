# -*- coding: utf-8 -*-
"""私有文件上传与授权查询接口契约（v2）。"""

from collections.abc import Mapping, Sequence
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.http import UtcDatetime

ArtifactId = Annotated[str, StringConstraints(min_length=36, max_length=36)]
_EX_ID = "550e8400-e29b-41d4-a716-446655440000"


class ArtifactUploadInitIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    filename: str = Field(min_length=1, max_length=255, description="待上传文件的原始文件名", examples=["季度报告.pdf"])
    byte_size: int = Field(gt=0, description="待上传文件的声明字节数", examples=[1048576])
    content_type: str | None = Field(
        default=None, max_length=128, description="客户端声明的媒体类型（可选，服务端以扩展名与实际文件内容核验为准）", examples=["application/pdf", None]
    )


class ArtifactUploadInitOut(BaseModel):
    artifact_id: str = Field(description="预分配的文件 ID，直传完成后用于调用确认接口", examples=[_EX_ID])
    upload_url: str = Field(
        description="S3 SigV4 预签名直传 PUT 地址",
        examples=["https://s3.example.com/loom/loom/artifacts/0123456789abcdef0123456789abcdef?X-Amz-Signature=demo"],
    )
    method: Literal["PUT"] = Field(default="PUT", description="直传使用的 HTTP 方法", examples=["PUT"])
    headers: dict[str, str] = Field(description="直传 PUT 请求必须原样携带的请求头", examples=[{"Content-Type": "application/pdf"}])
    expires_at: UtcDatetime = Field(description="预签名上传会话过期时间（UTC）", examples=["2026-10-23T07:15:00Z"])
    max_bytes: int = Field(gt=0, description="当前文件类型允许的最大字节上限", examples=[104857600])


class ArtifactOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="文件 ID", examples=[_EX_ID])
    filename: str = Field(description="原始文件名", examples=["报告.docx"])
    media_type: str = Field(description="服务端核验后的媒体类型", examples=["application/pdf"])
    byte_size: int = Field(description="文件字节数", examples=[2048])
    sha256: str = Field(description="文件 SHA-256 摘要", examples=["a" * 64])
    source: ArtifactOrigin = Field(description="文件来源", examples=["upload"])
    visibility: ArtifactVisibility = Field(
        default=ArtifactVisibility.DELIVERABLE, description="产物可见范围（deliverable 正式交付或 internal 内部交接）", examples=["deliverable"]
    )
    state: ArtifactState = Field(description="文件状态", examples=["ready"])
    run_id: str | None = Field(default=None, description="关联的运行 ID", examples=[_EX_ID])
    producer_name: str | None = Field(default=None, description="实际产出该文件的子代理名称（主运行直接产出为空）", examples=["产品经理", None])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099", None])
    context_artifact_ids: list[str] = Field(default_factory=list, description="本轮提供给模型的参考文件 ID", examples=[[_EX_ID]])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-23T07:00:00Z"])


class ArtifactPageOut(BaseModel):
    items: list[ArtifactOut] = Field(description="当前页私有文件列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的文件总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ArtifactReferenceOut(BaseModel):
    artifact_id: str = Field(description="私有文件 ID", examples=[_EX_ID])
    filename: str = Field(description="提交时文件名", examples=["notes.txt"])
    media_type: str = Field(description="提交时文件类型", examples=["text/plain"])
    byte_size: int = Field(description="提交时文件大小", examples=[1024])
    available: bool = Field(description="文件元数据当前是否有效", examples=[True])
    included_in_context: bool = Field(default=False, description="提交时是否将可提取内容送入本轮模型上下文", examples=[False])


class GeneratedArtifactReferenceOut(BaseModel):
    sha256: str | None = Field(default=None, description="结果快照摘要，用于固定分页内容", examples=[None])
    artifact_id: str = Field(description="生成产物 ID", examples=[_EX_ID])
    filename: str = Field(description="产物文件名", examples=["报告.docx"])
    media_type: str = Field(description="服务端核验后的文件类型", examples=["application/vnd.openxmlformats-officedocument.wordprocessingml.document"])
    byte_size: int = Field(description="文件字节数", examples=[2048])
    visibility: ArtifactVisibility = Field(
        default=ArtifactVisibility.DELIVERABLE, description="产物可见范围（deliverable 正式交付或 internal 内部交接）", examples=["deliverable"]
    )
    producer_run_id: str | None = Field(default=None, description="实际产出该文件的运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    producer_name: str | None = Field(default=None, description="实际产出该文件的子代理名称（主控本人产出为空）", examples=["产品经理", None])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099", None])
    available: bool = Field(description="产物当前是否有效", examples=[True])
    context_artifact_ids: list[str] = Field(default_factory=list, description="本轮提供给模型的参考文件 ID", examples=[[]])


ArtifactAnnotationKind = Literal["text_selection", "page", "slide", "spreadsheet_range"]


class ArtifactAnnotationLocator(BaseModel):
    model_config = ConfigDict(extra="forbid")

    page: int | None = Field(default=None, ge=1, description="PDF 或 Word 文档页码（从 1 开始）", examples=[3, None])
    slide: int | None = Field(default=None, ge=1, description="PPTX 幻灯片页码（从 1 开始）", examples=[2, None])
    start_line: int | None = Field(default=None, ge=1, description="纯文本或代码起始行号（从 1 开始）", examples=[12, None])
    end_line: int | None = Field(default=None, ge=1, description="纯文本或代码结束行号（从 1 开始）", examples=[18, None])
    sheet_id: int | None = Field(default=None, ge=0, description="电子表格工作表索引（从 0 开始）", examples=[0, None])
    sheet_name: str | None = Field(default=None, max_length=128, description="电子表格工作表名称", examples=["Sheet1", None])
    cell_range: str | None = Field(default=None, max_length=64, description="电子表格 A1 单元格区域标识", examples=["B3:E8", None])
    start_row: int | None = Field(default=None, ge=0, description="电子表格起始行索引（从 0 开始）", examples=[2, None])
    start_col: int | None = Field(default=None, ge=0, description="电子表格起始列索引（从 0 开始）", examples=[1, None])
    end_row: int | None = Field(default=None, ge=0, description="电子表格结束行索引（从 0 开始）", examples=[7, None])
    end_col: int | None = Field(default=None, ge=0, description="电子表格结束列索引（从 0 开始）", examples=[4, None])

    @model_validator(mode="after")
    def _validate_ranges(self) -> "ArtifactAnnotationLocator":
        if self.start_line is not None and self.end_line is not None and self.end_line < self.start_line:
            raise ValueError("结束行号不能小于起始行号")
        if self.start_row is not None and self.end_row is not None and self.end_row < self.start_row:
            raise ValueError("表格结束行不能小于起始行")
        if self.start_col is not None and self.end_col is not None and self.end_col < self.start_col:
            raise ValueError("表格结束列不能小于起始列")
        return self


class ArtifactAnnotationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    artifact_id: ArtifactId = Field(description="被批注的交付物或参考文件 ID", examples=[_EX_ID])
    kind: ArtifactAnnotationKind = Field(description="批注定位类型：划词选区、整页、整张幻灯片或表格区域", examples=["text_selection"])
    locator: ArtifactAnnotationLocator = Field(
        default_factory=ArtifactAnnotationLocator,
        description="结构化文件定位锚点（页码、幻灯片、行号或表格区域）",
        examples=[{"page": 3}],
    )
    quote: str = Field(default="", max_length=4000, description="框选摘录原文（text_selection 时必填非空）", examples=["第三季度营收同比增长 18%。"])
    prefix: str = Field(default="", max_length=160, description="选区前序上下文锚点文本", examples=["财报摘要："])
    suffix: str = Field(default="", max_length=160, description="选区后续上下文锚点文本", examples=["主要受华东市场驱动。"])
    comment: str = Field(min_length=1, max_length=2000, description="用户填写的修改意见或批注内容", examples=["请核对口径并补充环比数据"])

    @field_validator("comment")
    @classmethod
    def _strip_comment(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("批注内容不能为空白")
        return cleaned

    @model_validator(mode="after")
    def _validate_quote(self) -> "ArtifactAnnotationIn":
        if self.kind == "text_selection" and not self.quote.strip():
            raise ValueError("划词批注必须包含非空的原文摘录")
        return self


class ArtifactAnnotationOut(ArtifactAnnotationIn):
    model_config = ConfigDict(from_attributes=True)

    filename: str = Field(description="批注提交时快照的文件名", examples=["季度报告.pdf"])
    media_type: str = Field(description="批注提交时快照的媒体类型", examples=["application/pdf"])


def format_annotation_locator(locator: Mapping[str, Any] | ArtifactAnnotationLocator | None) -> str:
    """将结构化批注定位信息格式化为简洁可读的中文位置标签。"""
    if locator is None:
        return ""
    loc = locator.model_dump() if isinstance(locator, ArtifactAnnotationLocator) else dict(locator)
    parts: list[str] = []
    if (page := loc.get("page")) is not None:
        parts.append(f"第 {page} 页")
    if (slide := loc.get("slide")) is not None:
        parts.append(f"幻灯片 {slide}")
    sheet_name = str(loc.get("sheet_name") or "").strip()
    cell_range = str(loc.get("cell_range") or "").strip()
    sheet_id = loc.get("sheet_id")
    if sheet_name and cell_range:
        parts.append(f"{sheet_name}!{cell_range}")
    elif cell_range:
        parts.append(cell_range)
    elif sheet_name:
        parts.append(f"工作表 {sheet_name}")
    elif sheet_id is not None:
        parts.append(f"工作表 {int(sheet_id) + 1}")
    elif (start_row := loc.get("start_row")) is not None and (start_col := loc.get("start_col")) is not None:
        end_row = start_row if loc.get("end_row") is None else loc["end_row"]
        end_col = start_col if loc.get("end_col") is None else loc["end_col"]
        parts.append(f"R{int(start_row) + 1}C{int(start_col) + 1}:R{int(end_row) + 1}C{int(end_col) + 1}")
    start_line, end_line = loc.get("start_line"), loc.get("end_line")
    if start_line is not None and end_line is not None and end_line != start_line:
        parts.append(f"L{start_line}-L{end_line}")
    elif start_line is not None:
        parts.append(f"L{start_line}")
    elif end_line is not None:
        parts.append(f"L{end_line}")
    return " · ".join(parts)


def summarize_artifact_annotations(annotations: Sequence[Mapping[str, Any] | ArtifactAnnotationOut | ArtifactAnnotationIn]) -> str:
    """在用户仅提交批注而未填写正文时生成简洁的标题/预览摘要。"""
    if not annotations:
        return ""
    first = annotations[0]
    raw_name = first.get("filename") if isinstance(first, Mapping) else getattr(first, "filename", None)
    raw_comment = first.get("comment") if isinstance(first, Mapping) else getattr(first, "comment", "")
    filename = " ".join(str(raw_name or "交付物").split())[:48] or "交付物"
    comment_preview = " ".join(str(raw_comment or "").split())[:40]
    if len(annotations) == 1:
        return f"批注《{filename}》1 处修改意见：{comment_preview}"
    return f"批注《{filename}》等 {len(annotations)} 处修改意见：{comment_preview}"


def normalize_annotation_inputs(raw_annotations: Sequence[Mapping[str, Any] | ArtifactAnnotationIn] | None) -> list[dict[str, Any]]:
    """规范化批注输入切片（剥离输出快照字段），用于幂等重试等价性比对。"""
    out: list[dict[str, Any]] = []
    allowed = ArtifactAnnotationIn.model_fields
    for item in raw_annotations or ():
        if isinstance(item, ArtifactAnnotationIn):
            out.append(item.model_dump(mode="json"))
        elif isinstance(item, Mapping):
            out.append(ArtifactAnnotationIn.model_validate({k: v for k, v in item.items() if k in allowed}).model_dump(mode="json"))
    return out


def normalize_annotations_for_storage(annotations: Sequence[ArtifactAnnotationIn], artifacts_by_id: Mapping[str, Any]) -> list[dict[str, Any]]:
    """将校验后的批注与文件元数据快照合成为可持久化的 ArtifactAnnotationOut 字典列表。"""
    result: list[dict[str, Any]] = []
    for item in annotations:
        art = artifacts_by_id[item.artifact_id]
        result.append(
            ArtifactAnnotationOut(
                **item.model_dump(),
                filename=str(art.filename),
                media_type=str(art.media_type),
            ).model_dump(mode="json")
        )
    return result
