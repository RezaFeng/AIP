# -*- coding: utf-8 -*-
"""私有文件上传、授权查询、预览与通用文本切片接口契约（v2）。"""

from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from app.core.enums.artifact import ArtifactOrigin, ArtifactPreviewKind, ArtifactState, ArtifactVisibility
from app.core.http import UtcDatetime

ArtifactId = Annotated[str, StringConstraints(min_length=36, max_length=36)]


class ArtifactOut(BaseModel):
    """不暴露私有存储键的文件元数据。"""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="文件 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="原始文件名", examples=["报告.docx"])
    media_type: str = Field(description="服务端核验后的媒体类型", examples=["application/pdf"])
    byte_size: int = Field(description="文件字节数", examples=[2048])
    sha256: str = Field(description="文件 SHA-256 摘要", examples=["a" * 64])
    source: ArtifactOrigin = Field(description="文件来源", examples=["upload"])
    visibility: ArtifactVisibility = Field(
        default=ArtifactVisibility.DELIVERABLE,
        description="产物可见范围（deliverable 正式交付或 internal 内部交接）",
        examples=["deliverable"],
    )
    state: ArtifactState = Field(description="文件状态", examples=["ready"])
    run_id: str | None = Field(default=None, description="关联的运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    producer_name: str | None = Field(default=None, description="实际产出该文件的子代理名称（主运行直接产出为空）", examples=["产品经理", None])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099", None])
    context_artifact_ids: list[str] = Field(
        default_factory=list,
        description="本轮提供给模型的参考文件 ID",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    read_source_artifact_ids: list[str] = Field(
        default_factory=list,
        description="生成前成功读取的旧产物 ID",
        examples=[["550e8400-e29b-41d4-a716-446655440001"]],
    )
    tool_result: dict[str, Any] | None = Field(default=None, description="工具结果的保存范围、调用来源与完整性说明", examples=[None])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-23T07:00:00Z"])


class ArtifactPageOut(BaseModel):
    items: list[ArtifactOut] = Field(description="当前页私有文件列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的文件总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ArtifactReferenceOut(BaseModel):
    artifact_id: str = Field(description="私有文件 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="提交时文件名", examples=["notes.txt"])
    media_type: str = Field(description="提交时文件类型", examples=["text/plain"])
    byte_size: int = Field(description="提交时文件大小", examples=[1024])
    available: bool = Field(description="文件元数据当前是否有效", examples=[True])
    included_in_context: bool = Field(default=False, description="提交时是否将可提取内容送入本轮模型上下文", examples=[False])


class GeneratedArtifactReferenceOut(BaseModel):
    sha256: str | None = Field(default=None, description="结果快照摘要，用于固定分页内容", examples=[None])
    tool_result: dict[str, Any] | None = Field(default=None, description="工具结果的保存范围与来源说明", examples=[None])
    artifact_id: str = Field(description="生成产物 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="产物文件名", examples=["报告.docx"])
    media_type: str = Field(description="服务端核验后的文件类型", examples=["application/vnd.openxmlformats-officedocument.wordprocessingml.document"])
    byte_size: int = Field(description="文件字节数", examples=[2048])
    visibility: ArtifactVisibility = Field(
        default=ArtifactVisibility.DELIVERABLE,
        description="产物可见范围（deliverable 正式交付或 internal 内部交接）",
        examples=["deliverable"],
    )
    producer_run_id: str | None = Field(default=None, description="实际产出该文件的运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    producer_name: str | None = Field(default=None, description="实际产出该文件的子代理名称（主控本人产出为空）", examples=["产品经理", None])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099", None])
    available: bool = Field(description="产物当前是否有效", examples=[True])
    context_artifact_ids: list[str] = Field(default_factory=list, description="本轮提供给模型的参考文件 ID", examples=[[]])
    read_source_artifact_ids: list[str] = Field(default_factory=list, description="生成前成功读取的旧产物 ID", examples=[[]])


class ArtifactPreviewSheet(BaseModel):
    name: str = Field(description="工作表名称", examples=["销售统计"])
    rows: list[list[str]] = Field(description="按行排列的展示文本", examples=[[["月份", "金额"], ["十一月", "100"]]])


class ArtifactPreviewOut(BaseModel):
    artifact_id: str = Field(description="文件 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="服务端记录的文件名", examples=["差旅报告.docx"])
    media_type: str = Field(description="服务端核验的原文件类型", examples=["application/pdf"])
    kind: ArtifactPreviewKind = Field(description="内容展示方式", examples=["html"])
    content: str = Field(default="", description="文本、Markdown 或已清洗的静态 HTML", examples=["差旅报告正文"])
    sheets: list[ArtifactPreviewSheet] = Field(default_factory=list, description="CSV 或 XLSX 的有界表格内容", examples=[[]])
    truncated: bool = Field(default=False, description="是否因预览限额只显示了部分内容", examples=[False])
    notice: str | None = Field(default=None, description="格式与版式的预览限制说明", examples=["内容预览不保留原文件的完整排版"])


class ArtifactSliceOut(BaseModel):
    artifact_id: str = Field(description="文件 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    sha256: str = Field(description="校验通过的文件 SHA-256 摘要", examples=["a" * 64])
    offset: int = Field(ge=0, description="本次起始 Unicode 字符偏移", examples=[0])
    end_offset: int = Field(ge=0, description="本次结束 Unicode 字符偏移", examples=[4096])
    next_offset: int | None = Field(default=None, description="下一页偏移，已到末尾时为空", examples=[4096, None])
    total_characters: int = Field(ge=0, description="文件总字符数", examples=[8192])
    saved_bytes: int = Field(ge=0, description="文件总字节数", examples=[10240])
    text_fragment: str = Field(description="本页文本片段", examples=["{\"ok\": true}"])
    fragment_format: str = Field(default="text", description="片段格式（json 或 text）", examples=["json"])
    complete: bool = Field(description="当前片段是否已覆盖到末尾", examples=[False])
    notice: str = Field(default="", description="完整性或截断提示说明", examples=[""])
    source: dict[str, Any] | None = Field(default=None, description="可选的工具结果来源元数据", examples=[None])
