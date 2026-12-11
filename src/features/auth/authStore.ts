import { create } from 'zustand';

// 清理旧版 localStorage 持久化令牌（v2 改为 HttpOnly Cookie + 内存态短期访问令牌）
try {
  localStorage.removeItem('nashu.auth');
} catch {
  // 忽略隐私模式或存储禁用错误
}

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
