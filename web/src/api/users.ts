import { ifMatch, request } from './client';
import type { components } from './schema.generated';

export type UserRole = components['schemas']['UserRole'];
export type ManagedUser = components['schemas']['UserOut'];
export type UserCreateInput = components['schemas']['UserCreateIn'];
export type UserUpdateInput = components['schemas']['UserUpdateIn'];
export type UserPage = components['schemas']['UserPage'];

export interface UserListParams {
  q?: string;
  role?: UserRole;
  status?: 0 | 1;
  page?: number;
  page_size?: number;
}

function buildQuery(entries: Record<string, string | number | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  return qs ? `?${qs}` : '';
}

export const userApi = {
  list: (params: UserListParams = {}) =>
    request<UserPage>(
      `/users${buildQuery({
        q: params.q?.trim() || undefined,
        role: params.role,
        status: params.status,
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  get: (userId: number) => request<ManagedUser>(`/users/${userId}`),

  create: (body: UserCreateInput) => request<ManagedUser>('/users', { method: 'POST', json: body }),

  update: (target: Pick<ManagedUser, 'id' | 'version'>, body: UserUpdateInput) =>
    request<ManagedUser>(`/users/${target.id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  remove: (target: Pick<ManagedUser, 'id' | 'version'>) =>
    request<void>(`/users/${target.id}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  resetPassword: (userId: number, newPassword: string) =>
    request<void>(`/users/${userId}/password-reset`, {
      method: 'POST',
      json: { new_password: newPassword },
    }),

  revokeSessions: (userId: number) =>
    request<void>(`/users/${userId}/sessions/revoke`, { method: 'POST' }),
};
