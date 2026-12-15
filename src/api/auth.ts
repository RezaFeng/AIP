import {
  clearAndBroadcastSession,
  refreshSession,
  request,
  setActiveTenantSession,
  setLocalSession,
} from './client';
import type { components } from './schema.generated';

export type UserRole = components['schemas']['UserRole'];
export type CurrentUser = components['schemas']['UserOut'];
export type BrowserSession = components['schemas']['BrowserSessionOut'];
export type SetupStatus = components['schemas']['SetupStatusOut'];
export type SetupAdminInput = components['schemas']['SetupAdminIn'];
export type UserTenantMembership = components['schemas']['UserTenantMembershipOut'];
export type SwitchTenantResult = components['schemas']['SwitchTenantOut'];

export const fetchSetupStatus = () => request<SetupStatus>('/auth/setup', {}, false);

export const setupFirstAdmin = (input: SetupAdminInput) =>
  request<CurrentUser>('/auth/setup', { method: 'POST', json: input }, false);

export async function login(identifier: string, password: string): Promise<BrowserSession> {
  const session = await request<BrowserSession>(
    '/auth/sessions',
    { method: 'POST', json: { identifier, password } },
    false,
  );
  setLocalSession(session.access_token, session.session_id);
  return session;
}

export async function logout(): Promise<void> {
  try {
    await request<void>('/auth/sessions/current/logout', { method: 'POST' }, false);
  } finally {
    clearAndBroadcastSession();
  }
}

export const bootstrapSession = () => refreshSession();

export const fetchCurrentUser = () => request<CurrentUser>('/users/me');

export const fetchMyTenants = () => request<UserTenantMembership[]>('/auth/tenants');

export async function switchActiveTenant(tenantId: number): Promise<SwitchTenantResult> {
  const result = await request<SwitchTenantResult>('/auth/switch-tenant', {
    method: 'POST',
    json: { tenant_id: tenantId },
  });
  setActiveTenantSession(result.access_token, result.session_id);
  return result;
}
