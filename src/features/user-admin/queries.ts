import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { userApi, type UserListParams } from '@/api/users';

export const userAdminKeys = {
  all: ['user-admin'] as const,
  lists: () => [...userAdminKeys.all, 'list'] as const,
  list: (params: UserListParams) => [...userAdminKeys.lists(), params] as const,
};

export function useManagedUsers(params: UserListParams) {
  return useQuery({
    queryKey: userAdminKeys.list(params),
    queryFn: () => userApi.list(params),
    placeholderData: keepPreviousData,
  });
}

export function useRefreshUsers() {
  const queryClient = useQueryClient();
  return useCallback(
    (includeSelf = false) =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: userAdminKeys.all }),
        ...(includeSelf ? [queryClient.invalidateQueries({ queryKey: ['current-user'] })] : []),
      ]),
    [queryClient],
  );
}
