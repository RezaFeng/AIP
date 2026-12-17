import { useMemo } from 'react';
import { canAccessAdminConsole, canAccessApprovalCenter } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useGlobalSpaceNotifications } from '@/features/chat/collab/useGlobalSpaceNotifications';
import { appNav } from './navigation';
import { Shell } from './Shell';

export function AppLayout() {
  const { data: user } = useCurrentUser();
  useGlobalSpaceNotifications();

  const items = useMemo(
    () => (canAccessApprovalCenter(user) ? appNav : appNav.filter((item) => !item.isApprovals)),
    [user],
  );

  const switchTo = canAccessAdminConsole(user)
    ? { label: '管理控制台', path: '/admin' }
    : undefined;

  return <Shell items={items} navWidth={176} switchTo={switchTo} />;
}
