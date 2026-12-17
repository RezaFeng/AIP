import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import {
  tenantApi,
  type MemberListParams,
  type RoleBindingListParams,
  type TenantListParams,
} from '@/api/tenants';
import { userApi, type UserListParams } from '@/api/users';
import { isPlatformAdminUser } from '@/features/auth/permissions';
import {
  CURRENT_USER_KEY,
  MY_TENANTS_KEY,
  useCurrentUser,
  useMyTenants,
} from '@/features/auth/useCurrentUser';
import {
  buildOrgTree,
  computeEffectivePermissions,
  NO_PERMISSIONS,
  type EffectivePermissions,
} from './constants';

const PENDING_KEY = ['user-admin', 'pending'] as const;

export const userAdminKeys = {
  all: ['user-admin'] as const,
  accounts: () => [...userAdminKeys.all, 'accounts'] as const,
  accountList: (params: UserListParams) => [...userAdminKeys.accounts(), params] as const,
  platformTenants: (params: TenantListParams) =>
    [...userAdminKeys.all, 'platform-tenants', params] as const,
  tenant: (tenantId: number) => [...userAdminKeys.all, 'tenant', tenantId] as const,
  tenantInfo: (tenantId: number) => [...userAdminKeys.tenant(tenantId), 'info'] as const,
  orgs: (tenantId: number) => [...userAdminKeys.tenant(tenantId), 'orgs'] as const,
  members: (tenantId: number, params: MemberListParams) =>
    [...userAdminKeys.tenant(tenantId), 'members', params] as const,
  roles: (tenantId: number) => [...userAdminKeys.tenant(tenantId), 'roles'] as const,
  bindings: (tenantId: number, params: RoleBindingListParams) =>
    [...userAdminKeys.tenant(tenantId), 'bindings', params] as const,
};

/** 当前活动单位 ID；单位列表加载完成前为 undefined，租户域查询据此延后发起。 */
export function useActiveTenantId(): number | undefined {
  const { data: tenants } = useMyTenants();
  return (tenants?.find((tenant) => tenant.is_active) ?? tenants?.[0])?.tenant_id;
}

export function useCurrentTenant() {
  const tenantId = useActiveTenantId();
  return useQuery({
    queryKey: tenantId === undefined ? PENDING_KEY : userAdminKeys.tenantInfo(tenantId),
    queryFn: tenantApi.getCurrent,
    enabled: tenantId !== undefined,
    retry: false,
  });
}

export function useTenantOrgs() {
  const tenantId = useActiveTenantId();
  return useQuery({
    queryKey: tenantId === undefined ? PENDING_KEY : userAdminKeys.orgs(tenantId),
    queryFn: tenantApi.listOrgs,
    enabled: tenantId !== undefined,
  });
}

export function useOrgTree() {
  const { data, isPending, isError } = useTenantOrgs();
  const orgs = useMemo(() => data ?? [], [data]);
  const tree = useMemo(() => buildOrgTree(orgs), [orgs]);
  return { orgs, tree, isPending, isError };
}

export function useTenantMembers(params: MemberListParams, enabled = true) {
  const tenantId = useActiveTenantId();
  return useQuery({
    queryKey: tenantId === undefined ? PENDING_KEY : userAdminKeys.members(tenantId, params),
    queryFn: () => tenantApi.listMembers(params),
    enabled: enabled && tenantId !== undefined,
    placeholderData: keepPreviousData,
  });
}

export function useTenantRoles(enabled = true) {
  const tenantId = useActiveTenantId();
  return useQuery({
    queryKey: tenantId === undefined ? PENDING_KEY : userAdminKeys.roles(tenantId),
    queryFn: tenantApi.listRoles,
    enabled: enabled && tenantId !== undefined,
  });
}

export function useTenantRoleBindings(params: RoleBindingListParams = {}, enabled = true) {
  const tenantId = useActiveTenantId();
  return useQuery({
    queryKey: tenantId === undefined ? PENDING_KEY : userAdminKeys.bindings(tenantId, params),
    queryFn: () => tenantApi.listRoleBindings(params),
    enabled: enabled && tenantId !== undefined,
  });
}

export function usePlatformTenants(params: TenantListParams, enabled = true) {
  return useQuery({
    queryKey: userAdminKeys.platformTenants(params),
    queryFn: () => tenantApi.listTenants(params),
    enabled,
    placeholderData: keepPreviousData,
  });
}

export function useManagedUsers(params: UserListParams, enabled = true) {
  return useQuery({
    queryKey: userAdminKeys.accountList(params),
    queryFn: () => userApi.list(params),
    enabled,
    placeholderData: keepPreviousData,
  });
}

/**
 * 当前登录账号在当前单位的生效治理权限（仅用于界面提示，后端始终是最终裁决）。
 * 平台管理员直接放行；其他账号按角色与授权绑定推算，推算所需数据无权读取时按只读处理。
 */
export function useActorPermissions(): EffectivePermissions & { isPlatformAdmin: boolean } {
  const { data: user } = useCurrentUser();
  const isPlatformAdmin = isPlatformAdminUser(user);
  const needsLookup = Boolean(user) && !isPlatformAdmin;
  const { orgs } = useOrgTree();
  const roles = useTenantRoles(needsLookup);
  const bindings = useTenantRoleBindings({}, needsLookup);
  const self = useTenantMembers({ q: user?.username ?? undefined, page_size: 100 }, needsLookup);

  const permissions = useMemo(() => {
    if (!user) return NO_PERMISSIONS;
    return computeEffectivePermissions({
      isPlatformAdmin,
      member: self.data?.items.find((item) => item.user_id === user.id),
      roles: roles.data ?? [],
      bindings: bindings.data ?? [],
      orgById: new Map(orgs.map((org) => [org.id, org])),
    });
  }, [user, isPlatformAdmin, self.data, roles.data, bindings.data, orgs]);

  return { ...permissions, isPlatformAdmin };
}

/** 刷新用户管理模块全部数据；`includeSelf` 时同步刷新当前登录用户资料。 */
export function useRefreshUserAdmin() {
  const queryClient = useQueryClient();
  return useCallback(
    (includeSelf = false) =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: userAdminKeys.all }),
        queryClient.invalidateQueries({ queryKey: MY_TENANTS_KEY }),
        ...(includeSelf ? [queryClient.invalidateQueries({ queryKey: CURRENT_USER_KEY })] : []),
      ]),
    [queryClient],
  );
}
