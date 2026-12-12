import { clearAndBroadcastSession, refreshSession, request, setLocalSession } from './client';
import type { components } from './schema.generated';

export type UserRole = components['schemas']['UserRole'];
export type CurrentUser = components['schemas']['UserOut'];
export type BrowserSession = components['schemas']['BrowserSessionOut'];
export type SetupStatus = components['schemas']['SetupStatusOut'];
export type SetupAdminInput = components['schemas']['SetupAdminIn'];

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
