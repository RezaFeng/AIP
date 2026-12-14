# -*- coding: utf-8 -*-
"""多租户管理、组织架构树、租户成员与 RBAC 角色绑定薄路由（纯 GET/POST）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.governance import PermissionCode, RoleSubjectType, TenantMemberStatus
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, require_permission, require_platform_admin
from app.db.session import get_db_session
from app.schemas.auth import SsoIdpConfigIn, SsoIdpConfigOut
from app.schemas.tenant import (
    ExternalOrgSyncIn,
    ExternalOrgSyncOut,
    MemberOrgAffiliationsSetIn,
    OrgUnitCreateIn,
    OrgUnitMoveIn,
    OrgUnitOut,
    OrgUnitUpdateIn,
    RoleBindingCreateIn,
    RoleBindingOut,
    RoleCreateIn,
    RoleOut,
    RoleUpdateIn,
    TenantCreateIn,
    TenantMemberAddIn,
    TenantMemberOut,
    TenantMemberPageOut,
    TenantMemberUpdateIn,
    TenantOut,
    TenantPageOut,
    TenantUpdateIn,
)
from app.services.auth.rbac import (
    create_role,
    create_role_binding,
    delete_role,
    delete_role_binding,
    list_role_bindings,
    list_roles,
    update_role,
)
from app.services.auth.sso import update_tenant_idp_config
from app.services.auth.tenants import (
    add_tenant_member,
    create_org_unit,
    create_tenant,
    delete_org_unit,
    get_tenant,
    list_org_units,
    list_tenant_members,
    list_tenants,
    move_org_unit,
    remove_tenant_member,
    set_member_org_affiliations,
    sync_external_org_tree,
    update_org_unit,
    update_tenant,
    update_tenant_member,
)

router = APIRouter(prefix="/tenants", tags=["tenants"])


# ---------------------------------------------------------------------------
# 当前租户只读概况、组织架构树、成员与 RBAC 路由（优先于 /{tenant_id} 挂载）
# ---------------------------------------------------------------------------


@router.get("/current", response_model=TenantOut, summary="获取当前活动租户信息")
async def read_current_tenant(
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.TENANT_READ)),
    db: AsyncSession = Depends(get_db_session),
) -> TenantOut:
    out = await get_tenant(db, actor.tenant_id)
    set_etag(response, out.version)
    return out


@router.get("/current/orgs", response_model=list[OrgUnitOut], summary="获取当前租户组织架构树列表")
async def get_current_tenant_orgs(
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ORG_READ)),
    db: AsyncSession = Depends(get_db_session),
) -> list[OrgUnitOut]:
    return await list_org_units(db, tenant_id=actor.tenant_id)


@router.post("/current/orgs", response_model=OrgUnitOut, status_code=201, summary="在当前租户创建组织单元")
async def create_current_tenant_org(
    body: OrgUnitCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ORG_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> OrgUnitOut:
    out = await create_org_unit(db, tenant_id=actor.tenant_id, actor_id=actor.user_id, body=body)
    set_etag(response, out.version)
    return out


@router.post("/current/orgs/{org_unit_id}/update", response_model=OrgUnitOut, summary="更新当前租户组织单元")
async def update_current_tenant_org(
    org_unit_id: int,
    body: OrgUnitUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ORG_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> OrgUnitOut:
    out = await update_org_unit(
        db,
        tenant_id=actor.tenant_id,
        org_unit_id=org_unit_id,
        actor_id=actor.user_id,
        body=body,
        expected_version=expected_version,
    )
    set_etag(response, out.version)
    return out


@router.post("/current/orgs/{org_unit_id}/move", response_model=OrgUnitOut, summary="移动组织单元及其子树")
async def move_current_tenant_org(
    org_unit_id: int,
    body: OrgUnitMoveIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ORG_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> OrgUnitOut:
    out = await move_org_unit(
        db,
        tenant_id=actor.tenant_id,
        org_unit_id=org_unit_id,
        actor_id=actor.user_id,
        new_parent_id=body.new_parent_id,
        expected_version=expected_version,
    )
    set_etag(response, out.version)
    return out


@router.post("/current/orgs/{org_unit_id}/delete", status_code=204, response_class=Response, summary="软删除当前租户组织单元")
async def delete_current_tenant_org(
    org_unit_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ORG_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_org_unit(
        db,
        tenant_id=actor.tenant_id,
        org_unit_id=org_unit_id,
        actor_id=actor.user_id,
        expected_version=expected_version,
    )
    return Response(status_code=204)


@router.get("/current/members", response_model=TenantMemberPageOut, summary="分页查询当前租户成员列表")
async def get_current_tenant_members(
    q: str | None = Query(default=None, max_length=64, description="按用户名、昵称、邮箱或工号检索"),
    org_unit_id: int | None = Query(default=None, ge=1, description="按组织单元（含下级子树）筛选"),
    member_status: TenantMemberStatus | None = Query(default=None, description="按成员状态筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.MEMBER_READ)),
    db: AsyncSession = Depends(get_db_session),
) -> TenantMemberPageOut:
    return await list_tenant_members(
        db,
        tenant_id=actor.tenant_id,
        q=q,
        org_unit_id=org_unit_id,
        member_status=member_status,
        page=page,
        page_size=page_size,
    )


@router.post("/current/members", response_model=TenantMemberOut, status_code=201, summary="添加成员到当前租户")
async def create_current_tenant_member(
    body: TenantMemberAddIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.MEMBER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> TenantMemberOut:
    out = await add_tenant_member(db, tenant_id=actor.tenant_id, actor_id=actor.user_id, body=body)
    set_etag(response, out.version)
    return out


@router.post("/current/members/{user_id}/update", response_model=TenantMemberOut, summary="更新当前租户成员工号或启停状态")
async def update_current_tenant_member(
    user_id: int,
    body: TenantMemberUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.MEMBER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> TenantMemberOut:
    out = await update_tenant_member(
        db,
        tenant_id=actor.tenant_id,
        user_id=user_id,
        actor_id=actor.user_id,
        body=body,
        expected_version=expected_version,
    )
    set_etag(response, out.version)
    return out


@router.post("/current/members/{user_id}/remove", status_code=204, response_class=Response, summary="将成员移出当前租户")
async def delete_current_tenant_member(
    user_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.MEMBER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await remove_tenant_member(
        db,
        tenant_id=actor.tenant_id,
        user_id=user_id,
        actor_id=actor.user_id,
        expected_version=expected_version,
    )
    return Response(status_code=204)


@router.post("/current/members/{user_id}/orgs", response_model=TenantMemberOut, summary="设置成员在当前租户的组织归属关系")
async def update_current_tenant_member_orgs(
    user_id: int,
    body: MemberOrgAffiliationsSetIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.MEMBER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> TenantMemberOut:
    out = await set_member_org_affiliations(
        db,
        tenant_id=actor.tenant_id,
        user_id=user_id,
        actor_id=actor.user_id,
        body=body,
    )
    set_etag(response, out.version)
    return out


@router.get("/current/roles", response_model=list[RoleOut], summary="获取当前租户可用角色列表")
async def get_current_tenant_roles(
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_READ)),
    db: AsyncSession = Depends(get_db_session),
) -> list[RoleOut]:
    return await list_roles(db, tenant_id=actor.tenant_id)


@router.post("/current/roles", response_model=RoleOut, status_code=201, summary="在当前租户创建自定义角色")
async def create_current_tenant_role(
    body: RoleCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> RoleOut:
    out = await create_role(db, tenant_id=actor.tenant_id, actor_id=actor.user_id, body=body)
    set_etag(response, out.version)
    return out


@router.post("/current/roles/{role_id}/update", response_model=RoleOut, summary="更新当前租户自定义角色")
async def update_current_tenant_role(
    role_id: int,
    body: RoleUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> RoleOut:
    out = await update_role(
        db,
        tenant_id=actor.tenant_id,
        role_id=role_id,
        actor_id=actor.user_id,
        body=body,
        expected_version=expected_version,
    )
    set_etag(response, out.version)
    return out


@router.post("/current/roles/{role_id}/delete", status_code=204, response_class=Response, summary="软删除当前租户自定义角色")
async def delete_current_tenant_role(
    role_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_role(
        db,
        tenant_id=actor.tenant_id,
        role_id=role_id,
        actor_id=actor.user_id,
        expected_version=expected_version,
    )
    return Response(status_code=204)


@router.get("/current/role-bindings", response_model=list[RoleBindingOut], summary="查询当前租户角色绑定列表")
async def get_current_tenant_role_bindings(
    role_id: int | None = Query(default=None, ge=1, description="按角色 ID 筛选"),
    subject_type: RoleSubjectType | None = Query(default=None, description="按绑定主体类型筛选"),
    subject_id: int | None = Query(default=None, ge=1, description="按绑定主体 ID 筛选"),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_READ)),
    db: AsyncSession = Depends(get_db_session),
) -> list[RoleBindingOut]:
    return await list_role_bindings(
        db,
        tenant_id=actor.tenant_id,
        role_id=role_id,
        subject_type=subject_type,
        subject_id=subject_id,
    )


@router.post("/current/role-bindings", response_model=RoleBindingOut, status_code=201, summary="在当前租户创建角色绑定")
async def create_current_tenant_role_binding(
    body: RoleBindingCreateIn,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> RoleBindingOut:
    return await create_role_binding(db, tenant_id=actor.tenant_id, actor_id=actor.user_id, body=body)


@router.post("/current/role-bindings/{binding_id}/delete", status_code=204, response_class=Response, summary="软删除当前租户角色绑定")
async def delete_current_tenant_role_binding(
    binding_id: int,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.ROLE_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_role_binding(db, tenant_id=actor.tenant_id, binding_id=binding_id, actor_id=actor.user_id)
    return Response(status_code=204)


# ---------------------------------------------------------------------------
# 平台级租户管理路由（仅平台管理员）
# ---------------------------------------------------------------------------


@router.get("", response_model=TenantPageOut, summary="平台管理员分页查询租户列表")
async def get_tenants(
    q: str | None = Query(default=None, max_length=64, description="按租户标识或名称检索"),
    status: int | None = Query(default=None, ge=0, le=1, description="按状态筛选（1 启用 / 0 停用）"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    _: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> TenantPageOut:
    return await list_tenants(db, q=q, status=status, page=page, page_size=page_size)


@router.post("", response_model=TenantOut, status_code=201, summary="平台管理员创建租户")
async def create_platform_tenant(
    body: TenantCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> TenantOut:
    out = await create_tenant(db, actor_id=actor.user_id, body=body)
    set_etag(response, out.version)
    return out


@router.get("/{tenant_id}", response_model=TenantOut, summary="平台管理员查看租户详情")
async def read_platform_tenant(
    tenant_id: int,
    response: Response,
    _: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> TenantOut:
    out = await get_tenant(db, tenant_id)
    set_etag(response, out.version)
    return out


@router.post("/{tenant_id}/update", response_model=TenantOut, summary="平台管理员更新租户配置")
async def update_platform_tenant(
    tenant_id: int,
    body: TenantUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> TenantOut:
    out = await update_tenant(
        db,
        tenant_id=tenant_id,
        actor_id=actor.user_id,
        body=body,
        expected_version=expected_version,
    )
    set_etag(response, out.version)
    return out


@router.post("/{tenant_id}/org-sync", response_model=ExternalOrgSyncOut, summary="批量同步外部目录组织树与成员归属状态")
async def sync_tenant_external_orgs(
    tenant_id: int,
    body: ExternalOrgSyncIn,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> ExternalOrgSyncOut:
    return await sync_external_org_tree(db, tenant_id=tenant_id, actor=actor, body=body)


@router.post("/{tenant_id}/idp", response_model=SsoIdpConfigOut, summary="平台管理员配置租户私有 OIDC IdP")
async def configure_tenant_idp(
    tenant_id: int,
    body: SsoIdpConfigIn,
    actor: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> SsoIdpConfigOut:
    return await update_tenant_idp_config(db, tenant_id=tenant_id, actor_id=actor.user_id, body=body)
