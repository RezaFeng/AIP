# -*- coding: utf-8 -*-
"""企业治理统一资产授权（ResourceGrant）与多级审批工单（ApprovalTicket）接口契约。"""

from datetime import datetime
from typing import Any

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
    requester_org_id: int = Field(description="申请人主归属组织 ID", examples=[89])
    target_org_id: int | None = Field(default=None, description="目标组织 ID", examples=[1])
    resource_type: ResourceType = Field(description="目标资产类型", examples=["skill"])
    resource_id: int = Field(description="目标资产主键 ID", examples=[101])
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
