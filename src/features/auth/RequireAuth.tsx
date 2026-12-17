import type { ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router';
import type { PermissionCode } from '@/api/tenants';
import { hasAnyPermission, isPlatformAdminUser } from './permissions';
import { useAuthBootstrap, useCurrentUser } from './useCurrentUser';

interface Props {
  adminOnly?: boolean;
  /** 具备任一权限（或平台管理员）即可放行。 */
  anyPermissions?: readonly PermissionCode[];
  children: ReactNode;
}

export function RequireAuth({ adminOnly = false, anyPermissions, children }: Props) {
  const location = useLocation();
  const status = useAuthBootstrap();
  const { data: user, error } = useCurrentUser();

  if (status === 'checking') return null;
  if (status === 'anonymous') return <Navigate to="/login" replace state={{ from: location }} />;
  // 401 已在请求层登出并跳转；其余错误交给路由错误页，避免永久空白
  if (error) throw error;
  // 当前用户信息通常在百毫秒内返回，保持空白比全屏加载圈闪一下更安静
  if (!user) return null;
  if (adminOnly && !isPlatformAdminUser(user)) return <Navigate to="/" replace />;
  if (anyPermissions && !hasAnyPermission(user, anyPermissions)) {
    return <Navigate to="/" replace />;
  }
  return children;
}
