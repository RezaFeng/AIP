# -*- coding: utf-8 -*-
"""单人项目工作区（Projects）及工作区共享参考文件接口契约（v2）。"""

from typing import Annotated, Any

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, StringConstraints

from app.core.enums.artifact import ArtifactOrigin, WorkspaceFileSource
from app.core.http import UtcDatetime
from app.core.settings import MAX_UPLOAD_FILES
from app.schemas.agent_session import PositiveId
from app.schemas.artifact import ArtifactId


def _normalize_optional_text(value: Any) -> Any:
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned or None
    return value


ProjectName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
OptionalProjectDescription = Annotated[
    Annotated[str, StringConstraints(max_length=512)] | None,
    BeforeValidator(_normalize_optional_text),
]
OptionalProjectIcon = Annotated[
    Annotated[str, StringConstraints(max_length=64)] | None,
    BeforeValidator(_normalize_optional_text),
]
OptionalProjectNote = Annotated[
    Annotated[str, StringConstraints(max_length=255)] | None,
    BeforeValidator(_normalize_optional_text),
]
ProjectInstructions = Annotated[str, Field(max_length=16384)]


class ProjectCreateIn(BaseModel):
    """创建单人项目工作区请求体。"""

    model_config = ConfigDict(extra="forbid")

    name: ProjectName = Field(description="工作区名称", examples=["年度电力负荷预测专项"])
    description: OptionalProjectDescription = Field(
        default=None,
        description="工作区简要描述",
        examples=["整理华东区域历史负荷数据与预测模型说明", None],
    )
    icon: OptionalProjectIcon = Field(default=None, description="工作区图标标识", examples=["folder-kanban", None])
    instructions: ProjectInstructions = Field(
        default="",
        description="项目工作区规范指令（Markdown），提交运行时自动冻结并注入系统提示词",
        examples=["回答需使用中文，所有数据引用注明来源文件。"],
    )
    default_agent_id: PositiveId | None = Field(
        default=None,
        description="工作区可选默认首选智能体 ID",
        examples=[1, None],
    )
    default_model_id: PositiveId | None = Field(
        default=None,
        description="工作区可选默认首选模型 ID",
        examples=[2, None],
    )
    pinned: bool = Field(default=False, description="是否在侧栏置顶展示", examples=[False])


class ProjectUpdateIn(BaseModel):
    """局部更新单人项目工作区请求体。"""

    model_config = ConfigDict(extra="forbid")

    name: ProjectName | None = Field(default=None, description="更新工作区名称", examples=["华东负荷预测 2026"])
    description: OptionalProjectDescription = Field(
        default=None,
        description="更新工作区简要描述；显式传 null 清除",
        examples=["更新后的项目说明", None],
    )
    icon: OptionalProjectIcon = Field(
        default=None,
        description="更新工作区图标标识；显式传 null 清除",
        examples=["sparkles", None],
    )
    instructions: ProjectInstructions | None = Field(
        default=None,
        description="更新项目工作区规范指令（Markdown）",
        examples=["优先引用共享参考目录中的最新报表。"],
    )
    default_agent_id: PositiveId | None = Field(
        default=None,
        description="更新默认首选智能体 ID；显式传 null 清除",
        examples=[1, None],
    )
    default_model_id: PositiveId | None = Field(
        default=None,
        description="更新默认首选模型 ID；显式传 null 清除",
        examples=[2, None],
    )
    pinned: bool | None = Field(default=None, description="是否置顶展示", examples=[True])
    archived: bool | None = Field(default=None, description="是否归档该工作区", examples=[False])


class ProjectDeleteIn(BaseModel):
    """删除单人项目工作区选项。"""

    model_config = ConfigDict(extra="forbid")

    delete_sessions: bool = Field(
        default=False,
        strict=True,
        description="是否同时逻辑删除工作区下所有会话；为 false 时将会话移回默认工作区",
        examples=[False],
    )


class ProjectOut(BaseModel):
    """单人项目工作区详情与汇总计数响应。"""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    name: str = Field(description="工作区名称", examples=["年度电力负荷预测专项"])
    description: str | None = Field(default=None, description="工作区简要描述", examples=["整理华东区域历史负荷数据与预测模型说明", None])
    icon: str | None = Field(default=None, description="工作区图标标识", examples=["folder-kanban", None])
    instructions: str = Field(description="项目工作区规范指令（Markdown）", examples=["回答需使用中文，所有数据引用注明来源文件。"])
    default_agent_id: int | None = Field(default=None, description="工作区默认首选智能体 ID", examples=[1, None])
    default_agent_name: str | None = Field(default=None, description="工作区默认首选智能体名称", examples=["数据分析助手", None])
    default_model_id: int | None = Field(default=None, description="工作区默认首选模型 ID", examples=[2, None])
    default_model_name: str | None = Field(default=None, description="工作区默认首选模型名称", examples=["gpt-4.1", None])
    pinned: bool = Field(description="是否在侧栏置顶", examples=[False])
    archived: bool = Field(description="是否已归档", examples=[False])
    session_count: int = Field(default=0, ge=0, description="工作区内未删除会话数量", examples=[3])
    file_count: int = Field(default=0, ge=0, description="工作区已挂载共享参考文件数量", examples=[2])
    active_automation_count: int = Field(default=0, ge=0, description="工作区绑定且处于激活状态的自动化规则数量", examples=[1])
    version: int = Field(ge=1, description="并发乐观锁版本号", examples=[1])
    last_activity_at: UtcDatetime = Field(description="工作区最近活跃时间（UTC）", examples=["2026-12-13T08:00:00Z"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-13T07:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-13T08:00:00Z"])


class ProjectPageOut(BaseModel):
    """单人项目工作区分页列表响应。"""

    items: list[ProjectOut] = Field(description="当前页项目工作区列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的工作区总数", examples=[5])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ProjectFileBindIn(BaseModel):
    """向项目工作区批量挂载共享参考文件请求体。"""

    model_config = ConfigDict(extra="forbid")

    artifact_ids: list[ArtifactId] = Field(
        min_length=1,
        max_length=MAX_UPLOAD_FILES,
        description=f"待挂载的正式产物或上传附件 ID 列表（单次 1 至 {MAX_UPLOAD_FILES} 个）",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    note: OptionalProjectNote = Field(
        default=None,
        description="文件用途简注",
        examples=["2025 年华东片区负荷基准表", None],
    )


class ProjectFileOut(BaseModel):
    """项目工作区共享参考文件与版本演化展示信息。"""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="项目文件记录 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    project_id: str = Field(description="所属项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    artifact_id: str = Field(description="关联正式产物或上传附件 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="原始文件名", examples=["负荷基准表.xlsx"])
    media_type: str = Field(
        description="服务端核验后的媒体类型",
        examples=["application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"],
    )
    byte_size: int = Field(ge=0, description="文件字节数", examples=[4096])
    source: ArtifactOrigin = Field(description="底层产物来源类型", examples=["upload"])
    version_no: int = Field(default=1, ge=1, description="同名文件当前版本号（1 起单调递增）", examples=[2])
    version_count: int = Field(default=1, ge=1, description="同名文件累计有效版本数", examples=[2])
    source_type: WorkspaceFileSource = Field(
        default=WorkspaceFileSource.USER_UPLOAD,
        description="工作区文件来源类型",
        examples=["user_upload", "agent_generated", "automation_generated"],
    )
    producer_agent_id: int | None = Field(
        default=None,
        description="产出该文件的智能体 ID；空值表示用户上传或系统默认主控",
        examples=[1, None],
    )
    producer_name: str = Field(default="用户", description="产出者展示名称", examples=["数据分析助手", "张工"])
    run_id: str | None = Field(
        default=None,
        description="产出该文件的运行 ID",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    change_summary: str | None = Field(
        default=None,
        description="本版本变更摘要",
        examples=["更新 12 月华东区负荷明细", None],
    )
    note: str | None = Field(default=None, description="文件用途简注", examples=["2025 年华东片区负荷基准表", None])
    position: int = Field(default=0, ge=0, description="工作区内展示与挂载排序序号", examples=[0])
    sandbox_path: str = Field(description="沙箱运行期挂载只读路径", examples=["/input/负荷基准表.xlsx"])
    created_at: UtcDatetime = Field(description="挂载或归档时间（UTC）", examples=["2026-12-13T07:30:00Z"])
