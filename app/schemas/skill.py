# -*- coding: utf-8 -*-
"""Skill 不可变包仓库、版本子资源与元数据治理接口契约（v2）。"""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.core.enums.common import Visibility
from app.core.enums.governance import AssetOwnerScope, AssetPublishStatus
from app.core.enums.skill import SkillFileKind
from app.core.http import UtcDatetime


class SkillUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: str | None = Field(
        default=None, max_length=128, description="Skill 自定义显示名称（支持中英文；传空字符串清除并回退 name）", examples=["合同风险审查"]
    )
    category: str | None = Field(default=None, max_length=64, description="Skill 分组名称（传空字符串可清除）", examples=["合同审查"])
    enabled: bool | None = Field(default=None, strict=True, description="是否启用该 Skill", examples=[True])
    current_version: int | None = Field(default=None, ge=1, description="切换或回滚到的已发布不可变版本号", examples=[1])

    @field_validator("display_name", mode="before")
    @classmethod
    def normalize_display_name(cls, value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, str):
            return value.strip() or None
        return value

    @field_validator("category")
    @classmethod
    def normalize_category(cls, value: str | None) -> str | None:
        return value.strip() or None if value is not None else None


class SkillFileOut(BaseModel):
    path: str = Field(description="包内相对逻辑路径", examples=["SKILL.md"])
    bytes: int = Field(ge=0, description="文件字节数", examples=[1024])
    sha256: str = Field(description="文件内容 SHA-256", examples=["a" * 64])
    media_type: str = Field(description="媒体类型", examples=["text/markdown"])
    is_text: bool = Field(default=True, description="是否为文本文件", examples=[True])
    kind: SkillFileKind = Field(description="文件分类", examples=[SkillFileKind.INSTRUCTION])
    lines: int | None = Field(default=None, description="文本行数", examples=[42])


class SkillVersionSummaryOut(BaseModel):
    version: int = Field(ge=1, description="不可变版本号", examples=[1])
    description: str = Field(default="", description="该版本 SKILL.md 简介", examples=["标准合同风险核查规范"])
    content_hash: str = Field(description="内容寻址 SHA-256", examples=["a" * 64])
    file_count: int = Field(ge=0, description="包内文件总数", examples=[4])
    total_bytes: int = Field(ge=0, description="解压后总字节数", examples=[8192])
    has_scripts: bool = Field(default=False, description="是否包含可执行脚本", examples=[False])
    allowed_tools: list[str] = Field(default_factory=list, description="声明的允许工具列表", examples=[[]])
    frontmatter_meta: dict[str, Any] = Field(default_factory=dict, description="扩展 frontmatter 元数据", examples=[{}])
    created_at: UtcDatetime | None = Field(default=None, description="版本发布时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class SkillVersionDetailOut(SkillVersionSummaryOut):
    manifest: list[SkillFileOut] = Field(default_factory=list, description="该版本完整包内文件清单", examples=[[]])


class SkillOut(BaseModel):
    id: int = Field(description="Skill ID", examples=[1])
    owner_id: int = Field(description="所有者用户 ID", examples=[1])
    name: str = Field(description="Skill 唯一名称", examples=["contract-review"])
    display_name: str | None = Field(default=None, description="Skill 自定义显示名称；空值时回退 name", examples=["合同风险审查"])
    description: str = Field(description="Skill 简介", examples=["企业合同条款风险核查技能"])
    category: str | None = Field(default=None, description="分组名称", examples=["法务"])
    visibility: Visibility = Field(description="可见性范围", examples=["private"])
    share_scope: str = Field(default="private", description="共享授权范围（private/scoped/tenant/platform）", examples=["private", "scoped", "tenant"])
    enabled: bool = Field(description="是否启用", examples=[True])
    owner_scope: AssetOwnerScope = Field(default=AssetOwnerScope.TENANT, description="资产归属作用域：tenant 租户级，platform 平台级统发", examples=["tenant"])
    publish_status: AssetPublishStatus = Field(
        default=AssetPublishStatus.DRAFT, description="资产发布状态：draft/pending_approval/published/published_with_draft", examples=["draft"]
    )
    published_version: int | None = Field(default=None, ge=1, description="当前已发布对外生效的不可变版本号", examples=[1, None])
    has_unpublished_changes: bool = Field(default=False, description="是否存在尚未对外发布的新版本或草稿改动", examples=[False])
    pending_ticket_id: str | None = Field(default=None, description="当前待审批的发布工单 ID", examples=[None])
    can_edit: bool = Field(default=False, description="当前用户是否可编辑该 Skill", examples=[True])
    can_publish: bool = Field(default=False, description="当前用户是否可发起发布或变更共享范围", examples=[True])
    can_grant: bool = Field(default=False, description="当前用户是否拥有该 Skill 的管理员授权权限", examples=[False])
    current_version: int = Field(ge=1, description="当前生效不可变版本号", examples=[1])
    version: int = Field(default=1, ge=1, description="元数据并发乐观锁版本号", examples=[1])
    readonly: bool = Field(default=False, description="当前用户对该 Skill 是否只读", examples=[False])
    current_version_summary: SkillVersionSummaryOut | None = Field(default=None, description="当前生效版本摘要", examples=[None])
    warnings: list[str] = Field(default_factory=list, description="导入或发布时产生的非阻断告警", examples=[[]])
    created_at: UtcDatetime | None = Field(default=None, description="创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    updated_at: UtcDatetime | None = Field(default=None, description="更新时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class SkillImportFailureOut(BaseModel):
    filename: str = Field(description="上传的原始文件名", examples=["broken.zip"])
    status: int = Field(ge=400, le=599, description="对应 HTTP 错误状态码", examples=[409])
    code: str = Field(description="机器可读错误码", examples=["CONFLICT"])
    detail: str = Field(description="具体失败原因", examples=["已存在同名 Skill，如需更新请上传新版本"])


class SkillBatchImportOut(BaseModel):
    items: list[SkillOut] = Field(default_factory=list, description="本次成功导入并发布 v1 的 Skill 列表", examples=[[]])
    failed: list[SkillImportFailureOut] = Field(default_factory=list, description="导入失败的文件及原因明细", examples=[[]])


class SkillPageOut(BaseModel):
    items: list[SkillOut] = Field(description="当前页 Skill 列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的 Skill 总数", examples=[5])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class SkillVersionPageOut(BaseModel):
    items: list[SkillVersionSummaryOut] = Field(description="当前页历史版本摘要列表", examples=[[]])
    total: int = Field(ge=0, description="历史版本总数", examples=[3])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])
