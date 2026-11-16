import { request, type Tokens } from './client';

export type UserRole = 'admin' | 'user';

export interface CurrentUser {
  id: number;
  username: string;
  mail: string | null;
  nickname: string | null;
  role: UserRole;
}

export const login = (identifier: string, password: string) =>
  request<Tokens>('/auth/login', { method: 'POST', json: { identifier, password } });

export const logout = () => request<void>('/auth/logout', { method: 'POST' });

export const fetchCurrentUser = () => request<CurrentUser>('/auth/me');
