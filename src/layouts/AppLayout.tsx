import { canAccessAdminConsole } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useGlobalSpaceNotifications } from '@/features/chat/collab/useGlobalSpaceNotifications';
import { appNav } from './navigation';
import { Shell } from './Shell';

function GlobalSpaceNotifier() {
  useGlobalSpaceNotifications();
  return null;
}

export function AppLayout() {
  const { data: user } = useCurrentUser();

  const switchTo = canAccessAdminConsole(user)
    ? { label: '管理控制台', path: '/admin' }
    : undefined;

  return (
    <>
      <GlobalSpaceNotifier />
      <Shell items={appNav} navWidth={176} switchTo={switchTo} />
    </>
  );
}
