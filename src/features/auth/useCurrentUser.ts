import { useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useEffect, useRef } from 'react';
import { matchPath, useLocation, useNavigate } from 'react-router';
import { toast } from 'sonner';
import {
  bootstrapSession,
  fetchCurrentUser,
  fetchMyTenants,
  logout,
  switchActiveTenant,
} from '@/api/auth';
import { onTenantContextChanged } from '@/api/client';
import { useAuthStore } from './authStore';

export const CURRENT_USER_KEY = ['current-user'] as const;
export const MY_TENANTS_KEY = ['my-tenants'] as const;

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
    queryKey: CURRENT_USER_KEY,
    queryFn: fetchCurrentUser,
    enabled: status === 'authenticated',
    staleTime: Infinity,
  });
}

/** 当前账号在平台内全部有效单位（含活动单位标记）。 */
export function useMyTenants() {
  const status = useAuthStore((s) => s.status);
  return useQuery({
    queryKey: MY_TENANTS_KEY,
    queryFn: fetchMyTenants,
    enabled: status === 'authenticated',
    staleTime: 60_000,
  });
}

/** 单位资源详情页在换单位后必然不存在，回退到对应列表页。 */
const TENANT_SCOPED_FALLBACKS: { pattern: string; fallback: string }[] = [
  { pattern: '/chat/spaces/:spaceId', fallback: '/chat/spaces' },
  { pattern: '/automation/:automationId', fallback: '/automation' },
];

function fallbackPath(pathname: string): string | null {
  for (const { pattern, fallback } of TENANT_SCOPED_FALLBACKS) {
    if (matchPath(pattern, pathname)) return fallback;
  }
  if (matchPath('/chat/spaces', pathname)) return null;
  if (matchPath('/chat/:sessionId', pathname) || matchPath('/chat/:agentId/:sessionId', pathname)) {
    return '/chat';
  }
  return null;
}

function invalidateTenantScopedQueries(queryClient: QueryClient) {
  return queryClient.invalidateQueries({
    predicate: (query) => query.queryKey[0] !== CURRENT_USER_KEY[0],
  });
}

/** 活动单位变化（本标签页、其他标签页或令牌被动换发）后刷新单位相关数据，并离开旧单位的资源详情页。 */
export function useTenantContextSync() {
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const { pathname } = useLocation();
  const pathnameRef = useRef(pathname);

  useEffect(() => {
    pathnameRef.current = pathname;
  }, [pathname]);

  useEffect(
    () =>
      onTenantContextChanged(() => {
        void invalidateTenantScopedQueries(queryClient);
        const fallback = fallbackPath(pathnameRef.current);
        if (fallback) navigate(fallback, { replace: true });
      }),
    [queryClient, navigate],
  );
}

export function useSwitchTenant() {
  return useMutation({
    mutationFn: ({ tenantId }: { tenantId: number; tenantName: string }) =>
      switchActiveTenant(tenantId),
    onSuccess: (_, { tenantName }) => {
      toast.success(`已切换至「${tenantName}」`);
    },
    onError: (error) => {
      toast.error(error.message);
    },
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
