import { createBrowserRouter, Navigate } from 'react-router';
import { RequireAuth } from '@/features/auth/RequireAuth';
import { AdminLayout } from '@/layouts/AdminLayout';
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
          {
            index: true,
            lazy: async () => ({ Component: (await import('@/features/chat/NewChat')).NewChat }),
          },
          {
            path: ':agentId/:sessionId',
            lazy: async () => ({
              Component: (await import('@/features/chat/ChatSession')).ChatSession,
            }),
          },
        ],
      },
      { path: 'automation', element: <PendingPage title="自动任务" /> },
      {
        path: 'extensions/:tab?',
        lazy: async () => ({
          Component: (await import('@/features/extensions/ExtensionsPage')).ExtensionsPage,
        }),
      },
      { path: 'knowledge', element: <PendingPage title="知识空间" /> },
    ],
  },
  {
    path: '/admin',
    HydrateFallback: EmptyFallback,
    element: (
      <RequireAuth adminOnly>
        <AdminLayout />
      </RequireAuth>
    ),
    errorElement: <RouteError />,
    children: [
      { index: true, element: <Navigate to="/admin/models" replace /> },
      {
        path: 'models',
        lazy: async () => ({
          Component: (await import('@/features/model-admin/ModelManagementPage'))
            .ModelManagementPage,
        }),
      },
      { path: 'users', element: <PendingPage title="用户管理" /> },
    ],
  },
  { path: '*', element: <Navigate to="/" replace /> },
]);
