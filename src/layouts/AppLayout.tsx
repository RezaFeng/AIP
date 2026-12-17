import { canAccessAdminConsole } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useGlobalSpaceNotifications } from '@/features/chat/collab/useGlobalSpaceNotifications';
import { appNav } from './navigation';
import { Shell } from './Shell';

export function AppLayout() {
  const { data: user } = useCurrentUser();
  useGlobalSpaceNotifications();

  const switchTo = canAccessAdminConsole(user)
    ? { label: '管理控制台', path: '/admin' }
    : undefined;

  return <Shell items={appNav} navWidth={176} switchTo={switchTo} />;
}
