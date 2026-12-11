import type { ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router';
import { useAuthBootstrap, useCurrentUser } from './useCurrentUser';

interface Props {
  adminOnly?: boolean;
  children: ReactNode;
}

export function RequireAuth({ adminOnly = false, children }: Props) {
  const location = useLocation();
  const status = useAuthBootstrap();
  const { data: user, error } = useCurrentUser();

  if (status === 'checking') return null;
  if (status === 'anonymous') return <Navigate to="/login" replace state={{ from: location }} />;
  // 401 已在请求层登出并跳转；其余错误交给路由错误页，避免永久空白
  if (error) throw error;
  // 当前用户信息通常在百毫秒内返回，保持空白比全屏加载圈闪一下更安静
  if (!user) return null;
  if (adminOnly && user.role !== 'admin') return <Navigate to="/" replace />;
  return children;
}
