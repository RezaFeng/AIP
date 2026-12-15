import { useMemo } from 'react';
import { Navigate } from 'react-router';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { adminNav } from './navigation';
import { Shell } from './Shell';

/** 平台模型管理仅平台管理员可用；单位管理员只看到用户管理。 */
const PLATFORM_ONLY_PATHS = new Set(['/admin/models']);

export function AdminLayout() {
  const { data: user } = useCurrentUser();
  const items = useMemo(
    () =>
      user?.role === 'admin' ? adminNav : adminNav.filter((i) => !PLATFORM_ONLY_PATHS.has(i.path)),
    [user?.role],
  );
  return <Shell items={items} navWidth={208} switchTo={{ label: '返回工作台', path: '/' }} />;
}

export function AdminIndexRedirect() {
  const { data: user } = useCurrentUser();
  if (!user) return null;
  return <Navigate to={user.role === 'admin' ? '/admin/models' : '/admin/users'} replace />;
}
