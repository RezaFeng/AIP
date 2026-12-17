# -*- coding: utf-8 -*-
"""企业治理统一资产授权（ResourceGrant）与多级审批工单（ApprovalTicket）接口契约。"""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    GrantAccessLevel,
    GranteeType,
    ResourceType,
)
from app.core.http import UtcDatetime


class ResourceGrantUpsertIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource_type: ResourceType = Field(description="被授权资产类型", examples=["skill"])
    resource_id: int = Field(ge=1, description="被授权资产主键 ID", examples=[101])
    grantee_type: GranteeType = Field(description="授权接收方主体类型", examples=["org_subtree"])
    grantee_id: str = Field(min_length=1, max_length=36, description="授权接收方主体标识", examples=["14"])
    access_level: GrantAccessLevel = Field(
        default=GrantAccessLevel.USE,
        description="授权访问级别（use 使用 / manage 管理）",
        examples=["use"],
    )
    policy_payload: dict[str, Any] = Field(
        default_factory=dict,
        description="资产细粒度授权策略载荷（如 MCP 工具白名单、Skill 版本锚定等）",
        examples=[{"max_approved_version": 2}],
    )
    expires_at: datetime | None = Field(
        default=None,
        description="授权过期时间（为空表示永不过期）",
        examples=["2027-01-01T00:00:00Z"],
    )


class ResourceGrantOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="授权记录主键 ID", examples=[1])
    tenant_id: int | None = Field(description="资源所属租户 ID（平台统发公共资产为空）", examples=[1])
    resource_type: ResourceType = Field(description="被授权资产类型", examples=["skill"])
    resource_id: int = Field(description="被授权资产主键 ID", examples=[101])
    grantee_type: GranteeType = Field(description="授权接收方主体类型", examples=["org_subtree"])
    grantee_id: str = Field(description="授权接收方主体标识", examples=["14"])
    grantee_name: str | None = Field(default=None, description="授权接收方展示名称（批量反查填充）", examples=["研发平台部"])
    grantee_detail: str | None = Field(default=None, description="授权接收方补充标识信息（如编码、用户名或租户 Slug）", examples=["rd-platform"])
    access_level: GrantAccessLevel = Field(description="授权访问级别", examples=["use"])
    policy_payload: dict[str, Any] = Field(
        default_factory=dict,
        description="资产细粒度授权策略载荷",
        examples=[{"max_approved_version": 2}],
    )
    granted_by_user_id: int = Field(description="授权操作人用户 ID", examples=[1])
    source_ticket_id: str | None = Field(
        default=None,
        description="来源审批工单 UUID（直授时为空）",
        examples=["550e8400-e29b-41d4-a716-446655440000"],
    )
    expires_at: UtcDatetime | None = Field(
        default=None,
        description="授权过期时间（UTC，为空表示永不过期）",
        examples=["2027-01-01T00:00:00Z"],
    )
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(
        validation_alias="create_time",
        description="授权创建时间（UTC）",
        examples=["2026-12-14T08:00:00Z"],
    )


class ApprovalChainStepOut(BaseModel):
    org_unit_id: int = Field(description="审批节点对应的组织单元 ID", examples=[14])
    org_code: str = Field(description="审批节点组织编码", examples=["rd-platform"])
    org_name: str = Field(description="审批节点组织名称", examples=["研发平台部"])
    status: str = Field(
        description="节点状态：pending 待审 / approved 已通过 / rejected 已驳回 / skipped_self 反自审跳过",
        examples=["pending"],
    )
    approver_user_ids: list[int] = Field(
        default_factory=list,
        description="该节点具备审批资格的候选用户 ID 列表",
        examples=[[2, 3]],
    )
    escalated_from_org_id: int | None = Field(
        default=None,
        description="因空心组织或反自审上浮前的原组织单元 ID",
        examples=[None],
    )
    skipped_user_id: int | None = Field(
        default=None,
        description="因职责分离被跳过的申请人用户 ID",
        examples=[None],
    )
    decided_by_user_id: int | None = Field(
        default=None,
        description="实际作出审批决定的用户 ID",
        examples=[2],
    )
    decided_at: str | None = Field(
        default=None,
        description="该节点审批时间（ISO 字符串）",
        examples=["2026-12-14T08:10:00"],
    )
    comment: str = Field(default="", description="审批意见或系统备注", examples=["同意发布"])


class ApprovalTicketCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ticket_kind: ApprovalTicketKind = Field(description="审批工单类型", examples=["skill_publish"])
    resource_type: ResourceType = Field(description="目标资产类型", examples=["skill"])
    resource_id: int = Field(ge=1, description="目标资产主键 ID", examples=[101])
    resource_version: int | None = Field(
        default=None,
        ge=1,
        description="目标资产锁定版本号（如 Skill 审批版本锚定）",
        examples=[2],
    )
    target_org_id: int | None = Field(
        default=None,
        ge=1,
        description="目标接收方或资产归属组织 ID（入站访问申请时可选指定）",
        examples=[14],
    )
    requested_grant_payload: dict[str, Any] = Field(
        description="申请终审通过后自动落盘的授权载荷（含 grantee_type/grantee_id/access_level/policy_payload）",
        examples=[{"grantee_type": "tenant", "grantee_id": "1", "access_level": "use", "policy_payload": {}}],
    )
    reason: str = Field(default="", max_length=1024, description="申请说明或业务理由", examples=["申请将技能发布至全租户使用"])
    external_oa_ref: str | None = Field(
        default=None,
        max_length=128,
        description="关联外部 OA 审批单号",
        examples=["OA-2026-0001"],
    )


class ApprovalTicketDecisionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    comment: str = Field(default="", max_length=1024, description="审批意见", examples=["审核通过，符合安全规范"])


class ApprovalTicketOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="审批工单主键 UUID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    tenant_id: int = Field(description="所属租户 ID", examples=[1])
    ticket_kind: ApprovalTicketKind = Field(description="审批工单类型", examples=["skill_publish"])
    requester_user_id: int = Field(description="申请人用户 ID", examples=[5])
    requester_name: str | None = Field(default=None, description="申请人展示名称（批量反查填充）", examples=["爱丽丝"])
    requester_org_id: int = Field(description="申请人主归属组织 ID", examples=[89])
    target_org_id: int | None = Field(default=None, description="目标组织 ID", examples=[1])
    resource_type: ResourceType = Field(description="目标资产类型", examples=["skill"])
    resource_id: int = Field(description="目标资产主键 ID", examples=[101])
    resource_name: str | None = Field(default=None, description="目标资产名称（批量反查填充）", examples=["代码审查技能"])
    resource_version: int | None = Field(default=None, description="目标资产锁定版本号", examples=[2])
    requested_grant_payload: dict[str, Any] = Field(
        default_factory=dict,
        description="申请落地的授权载荷",
        examples=[{"grantee_type": "tenant", "grantee_id": "1", "access_level": "use"}],
    )
    reason: str = Field(default="", description="申请说明或业务理由", examples=["申请发布至全租户"])
    state: ApprovalTicketState = Field(description="工单状态", examples=["pending"])
    approval_chain: list[ApprovalChainStepOut] = Field(
        default_factory=list,
        description="组织冒泡多级审批链与节点决策记录",
        examples=[[]],
    )
    current_step_index: int = Field(description="当前待审节点在审批链中的索引", examples=[0])
    current_approver_org_id: int | None = Field(default=None, description="当前待审节点对应的组织 ID", examples=[14])
    external_oa_ref: str | None = Field(default=None, description="外部 OA 系统关联单号", examples=["OA-2026-0001"])
    decided_at: UtcDatetime | None = Field(
        default=None,
        description="终审完结时间（UTC）",
        examples=["2026-12-14T08:20:00Z"],
    )
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(
        validation_alias="create_time",
        description="工单创建时间（UTC）",
        examples=["2026-12-14T08:00:00Z"],
    )


class ApprovalTicketPageOut(BaseModel):
    items: list[ApprovalTicketOut] = Field(description="当前页审批工单列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的工单总数", examples=[3])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class PublicationGrantItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    grantee_type: GranteeType = Field(description="发布授权接收方主体类型", examples=["org_subtree"])
    grantee_id: str = Field(min_length=1, max_length=36, description="发布授权接收方主体标识", examples=["14"])
    access_level: GrantAccessLevel = Field(
        default=GrantAccessLevel.USE,
        description="授权访问级别（use 使用 / manage 管理）",
        examples=["use"],
    )
    policy_payload: dict[str, Any] = Field(
        default_factory=dict,
        description="资产细粒度授权策略载荷（如 MCP 工具子集白名单、Skill 版本锁等）",
        examples=[{}],
    )
    expires_at: datetime | None = Field(
        default=None,
        description="授权过期时间（为空表示永不过期）",
        examples=["2027-01-01T00:00:00Z"],
    )


class PublicationPreviewIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource_type: ResourceType = Field(description="待发布资产类型", examples=["skill"])
    resource_id: int = Field(ge=1, description="待发布资产主键 ID", examples=[101])
    publish_layer: Literal["platform", "tenant"] = Field(
        default="tenant",
        description="发布层级：platform 平台统发层 / tenant 租户发布或二次分发层",
        examples=["tenant"],
    )
    grants: list[PublicationGrantItemIn] = Field(
        default_factory=list,
        description="目标授权接收方列表",
        examples=[[{"grantee_type": "tenant", "grantee_id": "1", "access_level": "use", "policy_payload": {}}]],
    )
    keep_existing_grants: bool = Field(
        default=False,
        description="是否保留当前层已有活跃授权对象（用于仅发布新版本并沿用存量范围）",
        examples=[False],
    )


class PublicationDependencyWarningOut(BaseModel):
    resource_type: str = Field(description="依赖资产类型", examples=["skill"])
    resource_id: int = Field(description="依赖资产主键 ID", examples=[201])
    name: str = Field(description="依赖资产名称", examples=["财务审计技能"])
    code: str = Field(description="依赖风险告警编码", examples=["DEPENDENCY_SCOPE_NARROWER"])
    message: str = Field(description="依赖风险说明信息", examples=["所依赖技能的授权范围窄于本次发布目标范围"])


class PublicationPreviewOut(BaseModel):
    mode: Literal["direct", "approval_required"] = Field(
        description="本次发布的生效模式：direct 免审直发 / approval_required 需走多级审批",
        examples=["approval_required"],
    )
    reason: str = Field(description="发布模式判定原因说明", examples=["当前租户治理策略要求普通成员发布资产须先通过审批"])
    approval_chain: list[ApprovalChainStepOut] = Field(
        default_factory=list,
        description="需审批时的预演组织冒泡审批链（直发模式为空列表）",
        examples=[[]],
    )
    dependency_warnings: list[PublicationDependencyWarningOut] = Field(
        default_factory=list,
        description="发布前依赖资产授权范围与可用性检查告警列表",
        examples=[[]],
    )


class PublicationSubmitIn(PublicationPreviewIn):
    model_config = ConfigDict(extra="forbid")

    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="可选的资产乐观锁版本号校验值",
        examples=[2],
    )
    reason: str = Field(default="", max_length=1024, description="发布说明或审批申请理由", examples=["发布 V2 版本供研发中心使用"])
    external_oa_ref: str | None = Field(
        default=None,
        max_length=128,
        description="可选的外部 OA 审批关联单号",
        examples=["OA-2026-0099"],
    )


class PublicationSubmitOut(BaseModel):
    status: Literal["published", "pending_approval"] = Field(
        description="提交结果状态：published 已直接发布生效 / pending_approval 已生成待审工单",
        examples=["published"],
    )
    published_version: int | None = Field(
        default=None,
        description="直发成功后的生效版本号（审批中为空）",
        examples=[2],
    )
    grants: list[ResourceGrantOut] = Field(
        default_factory=list,
        description="直发成功后该层当前生效的授权记录列表",
        examples=[[]],
    )
    ticket: ApprovalTicketOut | None = Field(
        default=None,
        description="需审批模式下创建的审批工单详情（直发模式为空）",
        examples=[None],
    )


class UnpublishIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource_type: ResourceType = Field(description="待下架资产类型", examples=["skill"])
    resource_id: int = Field(ge=1, description="待下架资产主键 ID", examples=[101])
    publish_layer: Literal["platform", "tenant"] = Field(
        default="tenant",
        description="下架层级：platform 平台统发层 / tenant 租户发布或二次分发层",
        examples=["tenant"],
    )


class UnpublishOut(BaseModel):
    revoked_grants: int = Field(ge=0, description="本次下架撤销的活跃授权记录数量", examples=[2])
    cancelled_tickets: int = Field(ge=0, description="本次下架自动撤回的待审发布工单数量", examples=[1])
    cleared_publication: bool = Field(description="是否已清空资产对外发布态快照与版本号", examples=[True])
