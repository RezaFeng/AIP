import { create } from 'zustand';

export type AuthStatus = 'checking' | 'authenticated' | 'anonymous';

interface AuthState {
  status: AuthStatus;
  accessToken: string | null;
  sessionId: string | null;
  setSession: (accessToken: string, sessionId: string) => void;
  signOut: () => void;
}

export const useAuthStore = create<AuthState>()((set) => ({
  status: 'checking',
  accessToken: null,
  sessionId: null,
  setSession: (accessToken, sessionId) => set({ status: 'authenticated', accessToken, sessionId }),
  signOut: () => set({ status: 'anonymous', accessToken: null, sessionId: null }),
}));
