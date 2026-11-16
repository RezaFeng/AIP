import { useQuery, useQueryClient } from '@tanstack/react-query';
import { fetchCurrentUser, logout } from '@/api/auth';
import { useAuthStore } from './authStore';

export function useCurrentUser() {
  const signedIn = useAuthStore((s) => s.tokens !== null);
  return useQuery({
    queryKey: ['current-user'],
    queryFn: fetchCurrentUser,
    enabled: signedIn,
    staleTime: Infinity,
  });
}

export function useSignOut() {
  const queryClient = useQueryClient();
  return async () => {
    await logout().catch(() => undefined);
    useAuthStore.getState().signOut();
    queryClient.clear();
  };
}

export const displayName = (user: { nickname: string | null; username: string }) =>
  user.nickname || user.username;
