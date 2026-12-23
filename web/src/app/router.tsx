import { createBrowserRouter, Navigate, Outlet } from 'react-router';
import { USER_ADMIN_PERMISSIONS } from '@/features/auth/permissions';
import { RequireAuth } from '@/features/auth/RequireAuth';
import { PendingPage } from '@/layouts/PendingPage';
import { RouteError } from '@/layouts/RouteError';

const EmptyFallback = () => null;

export const router = createBrowserRouter([
  {
    path: '/login',
    HydrateFallback: EmptyFallback,
    lazy: async () => ({ Component: (await import('@/features/auth/LoginPage')).LoginPage }),
    errorElement: <RouteError />,
  },
  {
    path: '/',
    HydrateFallback: EmptyFallback,
    lazy: async () => {
      const { AppLayout } = await import('@/layouts/AppLayout');
      return {
        Component: () => (
          <RequireAuth>
            <AppLayout />
          </RequireAuth>
        ),
      };
    },
    errorElement: <RouteError />,
    children: [
      { index: true, element: <Navigate to="/workbench" replace /> },
      { path: 'workbench', element: <PendingPage title="工作台" /> },
      {
        path: 'chat',
        lazy: async () => ({ Component: (await import('@/features/chat/ChatPage')).ChatPage }),
        children: [
          { index: true, element: null },
          { path: 'spaces', element: null },
          { path: 'spaces/:spaceId', element: null },
          { path: ':sessionId', element: null },
          { path: ':agentId/:sessionId', element: null },
        ],
      },
      {
        path: 'automation',
        lazy: async () => ({
          Component: (await import('@/features/automations/AutomationsPage')).AutomationsPage,
        }),
        children: [
          { index: true, element: null },
          { path: ':automationId', element: null },
        ],
      },
      { path: 'automations', element: <Navigate to="/automation" replace /> },
      {
        path: 'extensions/:tab?',
        lazy: async () => ({
          Component: (await import('@/features/extensions/ExtensionsPage')).ExtensionsPage,
        }),
      },
      {
        path: 'messages',
        lazy: async () => ({
          Component: (await import('@/features/messages/MessageCenterPage')).MessageCenterPage,
        }),
      },
      { path: 'knowledge', element: <PendingPage title="知识空间" /> },
    ],
  },
  {
    path: '/admin',
    HydrateFallback: EmptyFallback,
    lazy: async () => {
      const { AdminLayout } = await import('@/layouts/AdminLayout');
      return {
        Component: () => (
          <RequireAuth>
            <AdminLayout />
          </RequireAuth>
        ),
      };
    },
    errorElement: <RouteError />,
    children: [
      {
        index: true,
        lazy: async () => ({
          Component: (await import('@/layouts/AdminLayout')).AdminIndexRedirect,
        }),
      },
      {
        path: 'models',
        element: (
          <RequireAuth anyPermissions={['provider:manage', 'model:grant']}>
            <Outlet />
          </RequireAuth>
        ),
        children: [
          {
            index: true,
            lazy: async () => ({
              Component: (await import('@/features/model-admin/ModelManagementPage'))
                .ModelManagementPage,
            }),
          },
        ],
      },
      {
        path: 'users',
        element: (
          <RequireAuth anyPermissions={USER_ADMIN_PERMISSIONS}>
            <Outlet />
          </RequireAuth>
        ),
        children: [
          {
            index: true,
            lazy: async () => ({
              Component: (await import('@/features/user-admin/UserManagementPage'))
                .UserManagementPage,
            }),
          },
        ],
      },
    ],
  },
  { path: '*', element: <Navigate to="/" replace /> },
]);
