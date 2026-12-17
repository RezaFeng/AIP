import { useMemo } from 'react';
import { Navigate } from 'react-router';
import { canAccessModelAdmin, canAccessUserAdmin } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { adminNav } from './navigation';
import { Shell } from './Shell';

export function AdminLayout() {
  const { data: user } = useCurrentUser();
  const items = useMemo(
    () =>
      adminNav.filter((item) => {
        if (item.path === '/admin/models') return canAccessModelAdmin(user);
        if (item.path === '/admin/users') return canAccessUserAdmin(user);
        return true;
      }),
    [user],
  );
  return <Shell items={items} navWidth={208} switchTo={{ label: '返回工作台', path: '/' }} />;
}

export function AdminIndexRedirect() {
  const { data: user } = useCurrentUser();
  if (!user) return null;
  if (canAccessModelAdmin(user)) return <Navigate to="/admin/models" replace />;
  if (canAccessUserAdmin(user)) return <Navigate to="/admin/users" replace />;
  return <Navigate to="/" replace />;
}
