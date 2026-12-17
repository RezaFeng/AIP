import { createBrowserRouter, Navigate, Outlet } from 'react-router';
import { RequireAuth } from '@/features/auth/RequireAuth';
import { AdminIndexRedirect, AdminLayout } from '@/layouts/AdminLayout';
import { AppLayout } from '@/layouts/AppLayout';
import { PendingPage } from '@/pages/PendingPage';
import { RouteError } from '@/pages/RouteError';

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
    element: (
      <RequireAuth>
        <AppLayout />
      </RequireAuth>
    ),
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
      {
        path: 'extensions/:tab?',
        lazy: async () => ({
          Component: (await import('@/features/extensions/ExtensionsPage')).ExtensionsPage,
        }),
      },
      { path: 'knowledge', element: <PendingPage title="知识空间" /> },
      {
        path: 'approvals',
        lazy: async () => ({
          Component: (await import('@/features/governance/ApprovalsPage')).ApprovalsPage,
        }),
      },
    ],
  },
  {
    path: '/admin',
    HydrateFallback: EmptyFallback,
    element: (
      <RequireAuth>
        <AdminLayout />
      </RequireAuth>
    ),
    errorElement: <RouteError />,
    children: [
      { index: true, element: <AdminIndexRedirect /> },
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
        lazy: async () => ({
          Component: (await import('@/features/user-admin/UserManagementPage')).UserManagementPage,
        }),
      },
      {
        path: 'approvals',
        element: (
          <RequireAuth anyPermissions={['approval:review']}>
            <Outlet />
          </RequireAuth>
        ),
        children: [
          {
            index: true,
            lazy: async () => ({
              Component: (await import('@/features/governance/ApprovalsPage')).ApprovalsPage,
            }),
          },
        ],
      },
    ],
  },
  { path: '*', element: <Navigate to="/" replace /> },
]);
