import { ifMatch, request } from './client';
import type { components } from './schema.generated';

type Schemas = components['schemas'];

export type Tenant = Schemas['TenantOut'];
export type TenantPage = Schemas['TenantPageOut'];
export type TenantCreateInput = Schemas['TenantCreateIn'];
export type TenantUpdateInput = Schemas['TenantUpdateIn'];
export type TenantKind = Schemas['TenantKind'];
export type OrgSyncMode = Schemas['OrgSyncMode'];

export type OrgUnit = Schemas['OrgUnitOut'];
export type OrgUnitCreateInput = Schemas['OrgUnitCreateIn'];
export type OrgUnitUpdateInput = Schemas['OrgUnitUpdateIn'];
export type OrgUnitKind = Schemas['OrgUnitKind'];

export type TenantMember = Schemas['TenantMemberOut'];
export type TenantMemberPage = Schemas['TenantMemberPageOut'];
export type TenantMemberAddInput = Schemas['TenantMemberAddIn'];
export type TenantMemberUpdateInput = Schemas['TenantMemberUpdateIn'];
export type TenantMemberStatus = Schemas['TenantMemberStatus'];
export type MemberOrgAffiliation = Schemas['MemberOrgAffiliationOut'];
export type MemberOrgAffiliationInput = Schemas['MemberOrgAffiliationItemIn'];

export type TenantRole = Schemas['RoleOut'];
export type RoleCreateInput = Schemas['RoleCreateIn'];
export type RoleUpdateInput = Schemas['RoleUpdateIn'];
export type RoleBinding = Schemas['RoleBindingOut'];
export type RoleBindingCreateInput = Schemas['RoleBindingCreateIn'];
export type RoleSubjectType = Schemas['RoleSubjectType'];
export type PermissionCode = Schemas['PermissionCode'];

export interface TenantListParams {
  q?: string;
  status?: 0 | 1;
  page?: number;
  page_size?: number;
}

export interface MemberListParams {
  q?: string;
  org_unit_id?: number;
  member_status?: TenantMemberStatus;
  page?: number;
  page_size?: number;
}

export interface RoleBindingListParams {
  role_id?: number;
  subject_type?: RoleSubjectType;
  subject_id?: number;
}

function buildQuery(entries: Record<string, string | number | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  return qs ? `?${qs}` : '';
}

const CURRENT = '/tenants/current';

export const tenantApi = {
  getCurrent: () => request<Tenant>(CURRENT),

  listOrgs: () => request<OrgUnit[]>(`${CURRENT}/orgs`),

  createOrg: (body: OrgUnitCreateInput) =>
    request<OrgUnit>(`${CURRENT}/orgs`, { method: 'POST', json: body }),

  updateOrg: (target: Pick<OrgUnit, 'id' | 'version'>, body: OrgUnitUpdateInput) =>
    request<OrgUnit>(`${CURRENT}/orgs/${target.id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  moveOrg: (target: Pick<OrgUnit, 'id' | 'version'>, newParentId: number) =>
    request<OrgUnit>(`${CURRENT}/orgs/${target.id}/move`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: { new_parent_id: newParentId },
    }),

  deleteOrg: (target: Pick<OrgUnit, 'id' | 'version'>) =>
    request<void>(`${CURRENT}/orgs/${target.id}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  listMembers: (params: MemberListParams = {}) =>
    request<TenantMemberPage>(
      `${CURRENT}/members${buildQuery({
        q: params.q?.trim() || undefined,
        org_unit_id: params.org_unit_id,
        member_status: params.member_status,
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  addMember: (body: TenantMemberAddInput) =>
    request<TenantMember>(`${CURRENT}/members`, { method: 'POST', json: body }),

  updateMember: (
    target: Pick<TenantMember, 'user_id' | 'version'>,
    body: TenantMemberUpdateInput,
  ) =>
    request<TenantMember>(`${CURRENT}/members/${target.user_id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  setMemberOrgs: (userId: number, affiliations: MemberOrgAffiliationInput[]) =>
    request<TenantMember>(`${CURRENT}/members/${userId}/orgs`, {
      method: 'POST',
      json: { affiliations },
    }),

  removeMember: (target: Pick<TenantMember, 'user_id' | 'version'>) =>
    request<void>(`${CURRENT}/members/${target.user_id}/remove`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  listRoles: () => request<TenantRole[]>(`${CURRENT}/roles`),

  createRole: (body: RoleCreateInput) =>
    request<TenantRole>(`${CURRENT}/roles`, { method: 'POST', json: body }),

  updateRole: (target: Pick<TenantRole, 'id' | 'version'>, body: RoleUpdateInput) =>
    request<TenantRole>(`${CURRENT}/roles/${target.id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  deleteRole: (target: Pick<TenantRole, 'id' | 'version'>) =>
    request<void>(`${CURRENT}/roles/${target.id}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  listRoleBindings: (params: RoleBindingListParams = {}) =>
    request<RoleBinding[]>(
      `${CURRENT}/role-bindings${buildQuery({
        role_id: params.role_id,
        subject_type: params.subject_type,
        subject_id: params.subject_id,
      })}`,
    ),

  createRoleBinding: (body: RoleBindingCreateInput) =>
    request<RoleBinding>(`${CURRENT}/role-bindings`, { method: 'POST', json: body }),

  deleteRoleBinding: (bindingId: number) =>
    request<void>(`${CURRENT}/role-bindings/${bindingId}/delete`, { method: 'POST' }),

  listTenants: (params: TenantListParams = {}) =>
    request<TenantPage>(
      `/tenants${buildQuery({
        q: params.q?.trim() || undefined,
        status: params.status,
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  getTenant: (tenantId: number) => request<Tenant>(`/tenants/${tenantId}`),

  createTenant: (body: TenantCreateInput) =>
    request<Tenant>('/tenants', { method: 'POST', json: body }),

  updateTenant: (target: Pick<Tenant, 'id' | 'version'>, body: TenantUpdateInput) =>
    request<Tenant>(`/tenants/${target.id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),
};
