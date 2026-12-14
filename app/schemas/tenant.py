# -*- coding: utf-8 -*-
"""多租户、组织架构、租户成员与 RBAC 角色管理接口契约。"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.governance import (
    OrgSyncMode,
    OrgUnitKind,
    PermissionCode,
    RoleSubjectType,
    TenantKind,
    TenantMemberStatus,
)
from app.core.http import UtcDatetime


class TenantCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str = Field(
        pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$",
        description="租户唯一标识（小写字母、数字、连字符或下划线）",
        examples=["acme-corp"],
    )
    name: str = Field(min_length=1, max_length=128, description="租户显示名称", examples=["星辰科技"])
    kind: TenantKind = Field(default=TenantKind.ENTERPRISE, description="租户类型", examples=["enterprise"])
    org_sync_mode: OrgSyncMode = Field(
        default=OrgSyncMode.LOCAL,
        description="组织架构同步模式",
        examples=["local"],
    )
    idp_config: dict[str, Any] = Field(default_factory=dict, description="身份提供商公开配置", examples=[{}])
    quota_policy: dict[str, Any] = Field(default_factory=dict, description="租户配额策略", examples=[{}])
    governance_policy: dict[str, Any] = Field(default_factory=dict, description="租户治理策略", examples=[{}])
    root_org_code: str = Field(
        default="root",
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$",
        description="默认根组织编码",
        examples=["root"],
    )
    root_org_name: str = Field(default="总部", min_length=1, max_length=128, description="默认根组织名称", examples=["总部"])


class TenantUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=128, description="租户显示名称", examples=["星辰集团"])
    org_sync_mode: OrgSyncMode | None = Field(default=None, description="组织架构同步模式", examples=["local"])
    idp_config: dict[str, Any] | None = Field(default=None, description="身份提供商公开配置", examples=[{}])
    quota_policy: dict[str, Any] | None = Field(default=None, description="租户配额策略", examples=[{}])
    governance_policy: dict[str, Any] | None = Field(default=None, description="租户治理策略", examples=[{}])
    status: Literal[0, 1] | None = Field(default=None, description="租户状态：1 启用，0 停用", examples=[1])


class TenantOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="租户 ID", examples=[1])
    slug: str = Field(description="租户唯一标识", examples=["default"])
    name: str = Field(description="租户显示名称", examples=["默认租户"])
    kind: TenantKind = Field(description="租户类型", examples=["enterprise"])
    org_sync_mode: OrgSyncMode = Field(description="组织架构同步模式", examples=["local"])
    idp_config: dict[str, Any] = Field(default_factory=dict, description="身份提供商公开配置", examples=[{}])
    quota_policy: dict[str, Any] = Field(default_factory=dict, description="租户配额策略", examples=[{}])
    governance_policy: dict[str, Any] = Field(default_factory=dict, description="租户治理策略", examples=[{}])
    status: int | None = Field(description="租户状态：1 启用，0 停用", examples=[1])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-21T08:46:46Z"])


class TenantPageOut(BaseModel):
    items: list[TenantOut] = Field(description="当前页租户列表", examples=[[]])
    total: int = Field(ge=0, description="租户总数", examples=[2])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class UserTenantMembershipOut(BaseModel):
    tenant_id: int = Field(description="租户 ID", examples=[1])
    tenant_slug: str = Field(description="租户唯一标识", examples=["default"])
    tenant_name: str = Field(description="租户名称", examples=["默认租户"])
    tenant_kind: TenantKind = Field(description="租户类型", examples=["enterprise"])
    employee_no: str | None = Field(default=None, description="租户内工号", examples=["E10001"])
    member_status: TenantMemberStatus = Field(description="成员状态", examples=["active"])
    is_active: bool = Field(default=False, description="是否为当前会话的活动租户", examples=[True])


class SwitchTenantIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_id: int = Field(ge=1, description="目标切换的租户 ID", examples=[2])


class SwitchTenantOut(BaseModel):
    access_token: str = Field(description="切换租户后重新签发的访问令牌", examples=["eyJhbGciOi...access"])
    session_id: str = Field(description="当前会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    tenant_id: int = Field(description="切换后的活动租户 ID", examples=[2])
    tenant_slug: str = Field(description="切换后的活动租户唯一标识", examples=["acme-corp"])
    token_type: str = Field(default="bearer", description="令牌类型", examples=["bearer"])
    expires_in: int = Field(description="访问令牌有效期（秒）", examples=[604800])


class OrgUnitCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    parent_id: int | None = Field(default=None, ge=1, description="上级组织单元 ID（为空时挂在根组织或创建根组织）", examples=[1])
    code: str = Field(
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$",
        description="租户内唯一组织编码",
        examples=["rd-platform"],
    )
    name: str = Field(min_length=1, max_length=128, description="组织单元名称", examples=["研发平台部"])
    unit_kind: OrgUnitKind = Field(default=OrgUnitKind.DEPARTMENT, description="组织单元类型", examples=["department"])
    sort_order: int = Field(default=0, description="同级排序序号", examples=[10])
    leader_user_id: int | None = Field(default=None, ge=1, description="组织负责人用户 ID", examples=[1])
    external_id: str | None = Field(default=None, max_length=128, description="外部目录系统映射 ID", examples=["ext-dept-01"])


class OrgUnitUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=128, description="组织单元名称", examples=["基础研发部"])
    unit_kind: OrgUnitKind | None = Field(default=None, description="组织单元类型", examples=["department"])
    sort_order: int | None = Field(default=None, description="同级排序序号", examples=[20])
    leader_user_id: int | None = Field(default=None, ge=1, description="组织负责人用户 ID", examples=[2])
    external_id: str | None = Field(default=None, max_length=128, description="外部目录系统映射 ID", examples=["ext-dept-02"])


class OrgUnitMoveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    new_parent_id: int = Field(ge=1, description="目标新上级组织单元 ID", examples=[2])


class OrgUnitOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="组织单元 ID", examples=[1])
    tenant_id: int = Field(description="所属租户 ID", examples=[1])
    parent_id: int | None = Field(description="上级组织单元 ID", examples=[None])
    code: str = Field(description="组织编码", examples=["root"])
    name: str = Field(description="组织名称", examples=["总部"])
    unit_kind: OrgUnitKind = Field(description="组织单元类型", examples=["company"])
    path: str = Field(description="物化路径", examples=["/1/"])
    depth: int = Field(description="层级深度（根为 1）", examples=[1])
    sort_order: int = Field(description="同级排序序号", examples=[0])
    leader_user_id: int | None = Field(default=None, description="组织负责人用户 ID", examples=[1])
    external_id: str | None = Field(default=None, description="外部目录系统映射 ID", examples=[None])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-21T08:46:46Z"])


class MemberOrgAffiliationItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    org_unit_id: int = Field(ge=1, description="归属组织单元 ID", examples=[1])
    is_primary: bool = Field(default=False, description="是否为主归属组织", examples=[True])
    position_title: str | None = Field(default=None, max_length=64, description="岗位或职务名称", examples=["高级工程师"])


class MemberOrgAffiliationsSetIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    affiliations: list[MemberOrgAffiliationItemIn] = Field(
        min_length=1,
        description="成员在当前租户内的完整组织归属列表（有且仅有一个主归属组织）",
        examples=[[{"org_unit_id": 1, "is_primary": True, "position_title": "工程师"}]],
    )


class MemberOrgAffiliationOut(BaseModel):
    id: int = Field(description="归属关系 ID", examples=[1])
    org_unit_id: int = Field(description="归属组织单元 ID", examples=[1])
    org_code: str = Field(description="归属组织编码", examples=["root"])
    org_name: str = Field(description="归属组织名称", examples=["总部"])
    org_path: str = Field(description="归属组织物化路径", examples=["/1/"])
    is_primary: bool = Field(description="是否为主归属组织", examples=[True])
    position_title: str | None = Field(default=None, description="岗位或职务名称", examples=["工程师"])


class TenantMemberAddIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: int = Field(ge=1, description="待加入租户的用户 ID", examples=[2])
    employee_no: str | None = Field(default=None, max_length=64, description="租户内工号", examples=["E10002"])
    primary_org_unit_id: int | None = Field(default=None, ge=1, description="主归属组织单元 ID（为空默认根组织）", examples=[1])
    position_title: str | None = Field(default=None, max_length=64, description="主组织岗位名称", examples=["研发工程师"])
    role_ids: list[int] = Field(default_factory=list, description="初始绑定的角色 ID 列表", examples=[[5, 6]])


class TenantMemberUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    employee_no: str | None = Field(default=None, max_length=64, description="租户内工号", examples=["E10002"])
    member_status: TenantMemberStatus | None = Field(default=None, description="成员状态", examples=["active"])


class TenantMemberOut(BaseModel):
    id: int = Field(description="租户成员记录 ID", examples=[1])
    tenant_id: int = Field(description="所属租户 ID", examples=[1])
    user_id: int = Field(description="用户 ID", examples=[2])
    username: str | None = Field(description="用户名", examples=["alice"])
    nickname: str | None = Field(description="昵称", examples=["爱丽丝"])
    mail: str | None = Field(description="邮箱地址", examples=["alice@example.com"])
    employee_no: str | None = Field(default=None, description="租户内工号", examples=["E10002"])
    member_status: TenantMemberStatus = Field(description="成员状态", examples=["active"])
    joined_at: UtcDatetime = Field(description="加入租户时间（UTC）", examples=["2026-10-21T08:46:46Z"])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    affiliations: list[MemberOrgAffiliationOut] = Field(default_factory=list, description="成员组织归属列表", examples=[[]])


class TenantMemberPageOut(BaseModel):
    items: list[TenantMemberOut] = Field(description="当前页租户成员列表", examples=[[]])
    total: int = Field(ge=0, description="成员总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class RoleCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str = Field(
        pattern=r"^[a-z][a-z0-9_-]{1,63}$",
        description="租户内唯一角色编码",
        examples=["dept_manager"],
    )
    name: str = Field(min_length=1, max_length=64, description="角色名称", examples=["部门管理员"])
    description: str | None = Field(default=None, max_length=255, description="角色描述", examples=["负责部门组织与成员维护"])
    permissions: list[PermissionCode] = Field(
        default_factory=list,
        description="角色拥有的权限编码列表",
        examples=[["org:read", "member:read"]],
    )


class RoleUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=64, description="角色名称", examples=["高级部门管理员"])
    description: str | None = Field(default=None, max_length=255, description="角色描述", examples=["可审批并管理部门资产"])
    permissions: list[PermissionCode] | None = Field(
        default=None,
        description="角色权限编码列表",
        examples=[["org:read", "approval:review"]],
    )


class RoleOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="角色 ID", examples=[1])
    tenant_id: int | None = Field(description="所属租户 ID（内置角色为空）", examples=[None])
    code: str = Field(description="角色编码", examples=["tenant_admin"])
    name: str = Field(description="角色名称", examples=["租户管理员"])
    description: str | None = Field(default=None, description="角色描述", examples=["拥有租户全部治理权限"])
    permissions: list[str] = Field(default_factory=list, description="权限编码列表", examples=[["tenant:read", "org:manage"]])
    is_builtin: bool = Field(description="是否为平台内置角色", examples=[True])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-21T08:46:46Z"])


class RoleBindingCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role_id: int = Field(ge=1, description="角色 ID", examples=[1])
    subject_type: RoleSubjectType = Field(description="绑定主体类型", examples=["user"])
    subject_id: int = Field(ge=1, description="绑定主体 ID（用户 ID 或组织单元 ID）", examples=[2])
    scope_org_unit_id: int = Field(
        default=0,
        ge=0,
        description="权限生效组织范围 ID（0 表示全租户生效）",
        examples=[0],
    )


class RoleBindingOut(BaseModel):
    id: int = Field(description="角色绑定 ID", examples=[1])
    tenant_id: int = Field(description="所属租户 ID", examples=[1])
    role_id: int = Field(description="角色 ID", examples=[1])
    role_code: str = Field(description="角色编码", examples=["tenant_admin"])
    role_name: str = Field(description="角色名称", examples=["租户管理员"])
    subject_type: RoleSubjectType = Field(description="绑定主体类型", examples=["user"])
    subject_id: int = Field(description="绑定主体 ID", examples=[2])
    scope_org_unit_id: int = Field(description="权限生效组织范围 ID（0 表示全租户）", examples=[0])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-10-21T08:46:46Z"])


class ExternalOrgSyncUnitIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    external_id: str = Field(min_length=1, max_length=128, description="外部目录组织唯一标识", examples=["ext-dept-01"])
    parent_external_id: str | None = Field(
        default=None,
        max_length=128,
        description="上级组织的外部目录唯一标识（根组织为空）",
        examples=["ext-root", None],
    )
    code: str = Field(
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$",
        description="租户内唯一组织编码",
        examples=["rd-platform"],
    )
    name: str = Field(min_length=1, max_length=128, description="组织单元名称", examples=["研发平台部"])
    unit_kind: OrgUnitKind = Field(default=OrgUnitKind.DEPARTMENT, description="组织单元类型", examples=["department"])
    sort_order: int = Field(default=0, description="同级排序序号", examples=[10])


class ExternalOrgSyncMemberIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: int | None = Field(default=None, ge=1, description="平台用户 ID（与 username/employee_no 至少提供一个）", examples=[2])
    username: str | None = Field(default=None, max_length=255, description="平台用户名或邮箱（用于匹配已有账号）", examples=["alice"])
    employee_no: str | None = Field(default=None, max_length=64, description="租户内工号或人员编号", examples=["E10002"])
    member_status: TenantMemberStatus = Field(
        default=TenantMemberStatus.ACTIVE,
        description="成员状态：active 正常，suspended 已停用",
        examples=["active"],
    )
    primary_org_external_id: str | None = Field(
        default=None,
        max_length=128,
        description="主归属组织的外部目录 ID",
        examples=["ext-dept-01"],
    )
    secondary_org_external_ids: list[str] = Field(
        default_factory=list,
        description="兼职或副归属组织的外部目录 ID 列表",
        examples=[["ext-dept-02"]],
    )
    position_title: str | None = Field(default=None, max_length=64, description="主组织岗位或职务名称", examples=["架构师"])


class ExternalOrgSyncIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    org_units: list[ExternalOrgSyncUnitIn] = Field(
        default_factory=list,
        description="外部目录全量或增量组织单元列表（按外部 ID 拓扑同步）",
        examples=[[{"external_id": "ext-root", "parent_external_id": None, "code": "root", "name": "总部", "unit_kind": "company", "sort_order": 0}]],
    )
    members: list[ExternalOrgSyncMemberIn] = Field(
        default_factory=list,
        description="外部目录成员状态与组织归属列表",
        examples=[[{"user_id": 2, "employee_no": "E10002", "member_status": "active", "primary_org_external_id": "ext-root"}]],
    )
    prune_missing_orgs: bool = Field(
        default=True,
        description="是否安全软删除本次快照中已移除且无活跃子组织与成员的外部组织节点",
        examples=[True],
    )


class ExternalOrgSyncOut(BaseModel):
    tenant_id: int = Field(description="执行同步的目标租户 ID", examples=[2])
    orgs_created: int = Field(default=0, ge=0, description="本次新建的组织单元数量", examples=[3])
    orgs_updated: int = Field(default=0, ge=0, description="本次更新的组织单元数量", examples=[2])
    orgs_deleted: int = Field(default=0, ge=0, description="本次安全软删除的外部组织单元数量", examples=[1])
    members_synced: int = Field(default=0, ge=0, description="本次同步处理的租户成员数量", examples=[5])
    members_deactivated: int = Field(default=0, ge=0, description="本次触发停用级联的成员数量", examples=[1])
    members_org_changed: int = Field(default=0, ge=0, description="本次触发组织变更级联的成员数量", examples=[2])
