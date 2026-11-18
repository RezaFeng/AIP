import { createBrowserRouter, Navigate } from 'react-router';
import { LoginPage } from '@/features/auth/LoginPage';
import { ChatPage } from '@/features/chat/ChatPage';
import { ChatSession } from '@/features/chat/ChatSession';
import { NewChat } from '@/features/chat/NewChat';
import { RequireAuth } from '@/features/auth/RequireAuth';
import { ExtensionsPage } from '@/features/extensions/ExtensionsPage';
import { ModelManagementPage } from '@/features/model-admin/ModelManagementPage';
import { AdminLayout } from '@/layouts/AdminLayout';
import { AppLayout } from '@/layouts/AppLayout';
import { PendingPage } from '@/pages/PendingPage';
import { RouteError } from '@/pages/RouteError';

export const router = createBrowserRouter([
  { path: '/login', element: <LoginPage />, errorElement: <RouteError /> },
  {
    path: '/',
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
        element: <ChatPage />,
        children: [
          { index: true, element: <NewChat /> },
          { path: ':agentId/:sessionId', element: <ChatSession /> },
        ],
      },
      { path: 'automation', element: <PendingPage title="自动任务" /> },
      { path: 'extensions/:tab?', element: <ExtensionsPage /> },
      { path: 'knowledge', element: <PendingPage title="知识空间" /> },
    ],
  },
  {
    path: '/admin',
    element: (
      <RequireAuth adminOnly>
        <AdminLayout />
      </RequireAuth>
    ),
    errorElement: <RouteError />,
    children: [
      { index: true, element: <Navigate to="/admin/models" replace /> },
      { path: 'models', element: <ModelManagementPage /> },
      { path: 'users', element: <PendingPage title="用户管理" /> },
    ],
  },
  { path: '*', element: <Navigate to="/" replace /> },
]);
