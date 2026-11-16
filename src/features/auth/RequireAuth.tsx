import { Spin } from 'antd';
import type { ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router';
import { useAuthStore } from './authStore';
import { useCurrentUser } from './useCurrentUser';

interface Props {
  adminOnly?: boolean;
  children: ReactNode;
}

export function RequireAuth({ adminOnly = false, children }: Props) {
  const location = useLocation();
  const signedIn = useAuthStore((s) => s.tokens !== null);
  const { data: user } = useCurrentUser();

  if (!signedIn) return <Navigate to="/login" replace state={{ from: location }} />;
  if (!user) return <Spin fullscreen />;
  if (adminOnly && user.role !== 'admin') return <Navigate to="/" replace />;
  return children;
}
