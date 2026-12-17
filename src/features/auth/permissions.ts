import type { CurrentUser } from '@/api/auth';
import type { PermissionCode } from '@/api/tenants';
import { useCurrentUser } from './useCurrentUser';

const USER_ADMIN_PERMISSIONS: readonly PermissionCode[] = [
  'tenant:read',
  'tenant:manage',
  'org:read',
  'org:manage',
  'member:read',
  'member:manage',
  'role:read',
  'role:manage',
];

const MODEL_ADMIN_PERMISSIONS: readonly PermissionCode[] = ['provider:manage', 'model:grant'];

const ASSET_WORKFLOW_PERMISSIONS: readonly PermissionCode[] = [
  'approval:review',
  'agent:create',
  'agent:grant',
  'skill:create',
  'skill:grant',
  'mcp:create',
  'mcp:grant',
  'provider:manage',
  'model:grant',
];

export function isPlatformAdminUser(
  user?: Pick<CurrentUser, 'is_platform_admin' | 'role'> | null,
): boolean {
  return Boolean(user?.is_platform_admin || user?.role === 'admin');
}

export function hasPermission(
  user: Pick<CurrentUser, 'is_platform_admin' | 'role' | 'permissions'> | null | undefined,
  code: PermissionCode,
): boolean {
  if (!user) return false;
  if (isPlatformAdminUser(user)) return true;
  return Boolean(user.permissions?.includes(code));
}

export function hasAnyPermission(
  user: Pick<CurrentUser, 'is_platform_admin' | 'role' | 'permissions'> | null | undefined,
  codes: readonly PermissionCode[],
): boolean {
  if (!user) return false;
  if (isPlatformAdminUser(user)) return true;
  const granted = user.permissions;
  if (!granted || granted.length === 0) return false;
  return codes.some((code) => granted.includes(code));
}

export function canAccessModelAdmin(user?: CurrentUser | null): boolean {
  return hasAnyPermission(user, MODEL_ADMIN_PERMISSIONS);
}

export function canAccessUserAdmin(user?: CurrentUser | null): boolean {
  return hasAnyPermission(user, USER_ADMIN_PERMISSIONS);
}

export function canReviewApproval(user?: CurrentUser | null): boolean {
  return hasPermission(user, 'approval:review');
}

export function canAccessApprovalCenter(user?: CurrentUser | null): boolean {
  return hasAnyPermission(user, ASSET_WORKFLOW_PERMISSIONS);
}

export function canAccessAdminConsole(user?: CurrentUser | null): boolean {
  return canAccessModelAdmin(user) || canAccessUserAdmin(user) || canReviewApproval(user);
}

export function usePermissions() {
  const { data: user } = useCurrentUser();
  const isPlatformAdmin = isPlatformAdminUser(user);

  return {
    user,
    isPlatformAdmin,
    hasPermission: (code: PermissionCode) => hasPermission(user, code),
    hasAnyPermission: (codes: readonly PermissionCode[]) => hasAnyPermission(user, codes),
    canAccessModelAdmin: canAccessModelAdmin(user),
    canManageProvider: hasPermission(user, 'provider:manage'),
    canGrantModel: hasPermission(user, 'model:grant'),
    canAccessUserAdmin: canAccessUserAdmin(user),
    canReviewApproval: canReviewApproval(user),
    canAccessApprovalCenter: canAccessApprovalCenter(user),
    canAccessAdminConsole: canAccessAdminConsole(user),
    canCreateAgent: hasPermission(user, 'agent:create'),
    canCreateSkill: hasPermission(user, 'skill:create'),
    canCreateMcp: hasPermission(user, 'mcp:create'),
    canConfigureMcpIdentityPassthrough: hasPermission(user, 'mcp:configure_identity_passthrough'),
    canConfigureMcp4aPassthrough: hasPermission(user, 'mcp:configure_4a_token_passthrough'),
  };
}
