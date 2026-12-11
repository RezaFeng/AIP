import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { bootstrapSession, fetchCurrentUser, logout } from '@/api/auth';
import { useAuthStore } from './authStore';

/** 首次加载时静默尝试用 HttpOnly Refresh Cookie 恢复内存态访问令牌。 */
export function useAuthBootstrap() {
  const status = useAuthStore((s) => s.status);
  useEffect(() => {
    if (status === 'checking') {
      void bootstrapSession();
    }
  }, [status]);
  return status;
}

export function useCurrentUser() {
  const status = useAuthStore((s) => s.status);
  return useQuery({
    queryKey: ['current-user'],
    queryFn: fetchCurrentUser,
    enabled: status === 'authenticated',
    staleTime: Infinity,
  });
}

export function useSignOut() {
  const queryClient = useQueryClient();
  return async () => {
    await logout().catch(() => undefined);
    queryClient.clear();
  };
}

export const displayName = (user: {
  id?: number;
  nickname: string | null;
  username: string | null;
}) => user.nickname || user.username || (user.id !== undefined ? String(user.id) : '');
