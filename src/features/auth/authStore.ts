import { create } from 'zustand';
import { persist } from 'zustand/middleware';
import type { Tokens } from '@/api/client';

interface AuthState {
  tokens: Tokens | null;
  setTokens: (tokens: Tokens) => void;
  signOut: () => void;
}

export const useAuthStore = create<AuthState>()(
  persist(
    (set) => ({
      tokens: null,
      setTokens: (tokens) => set({ tokens }),
      signOut: () => set({ tokens: null }),
    }),
    { name: 'nashu.auth' },
  ),
);
