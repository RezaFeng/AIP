import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import {
  connectionApi,
  type McpConnection,
  type McpConnectionScope,
  type McpUserBindingStartInput,
  type McpUserSecretUpdateInput,
} from '@/api/extensions';
import { catalogKeys } from '@/hooks/useCatalogQueries';
import {
  connectionCreateInput,
  connectionUpdateInput,
  type ConnectionValues,
  type ConnectorPrivilegeFlags,
} from './connector';

export const connectorKeys = {
  all: ['connectors'] as const,
  list: (scope: McpConnectionScope) => ['connectors', scope] as const,
  binding: (connectionId: number) => ['connector-binding', connectionId] as const,
};

/** 按范围获取连接器列表（v2 直接内嵌已同步工具目录）。 */
export function useConnectors(scope: McpConnectionScope = 'all') {
  return useQuery({
    queryKey: connectorKeys.list(scope),
    queryFn: () => connectionApi.list(scope),
  });
}

export function useRefreshConnectors() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all([
        client.invalidateQueries({ queryKey: connectorKeys.all }),
        client.invalidateQueries({ queryKey: catalogKeys.catalog }),
      ]),
    [client],
  );
}

/** 查询当前用户在指定连接器上的个人绑定状态。 */
export function useConnectorBinding(connectionId: number | undefined, enabled = true) {
  return useQuery({
    queryKey: connectorKeys.binding(connectionId ?? 0),
    queryFn: () => connectionApi.getBindingStatus(connectionId!),
    enabled: connectionId !== undefined && enabled,
    retry: false,
  });
}

/** 发起远端个人绑定流程（生成配对码或获取 OAuth 授权跳转地址）。 */
export function useStartConnectorBinding(connectionId: number) {
  return useMutation({
    mutationFn: (input?: McpUserBindingStartInput) =>
      connectionApi.startBinding(connectionId, input),
  });
}

/** 保存或更新个人密钥 / 敏感请求头，成功后同步刷新绑定状态与连接器列表。 */
export function useSaveUserSecret(connectionId: number) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (input: McpUserSecretUpdateInput) =>
      connectionApi.saveUserSecret(connectionId, input),
    onSuccess: (status) => {
      client.setQueryData(connectorKeys.binding(connectionId), status);
      void client.invalidateQueries({ queryKey: connectorKeys.all });
      void client.invalidateQueries({ queryKey: catalogKeys.catalog });
    },
  });
}

/** 解除当前用户在连接器上的个人绑定（或清除个人凭据）。 */
export function useUnbindConnector(connectionId: number) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: () => connectionApi.unbindUser(connectionId),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: connectorKeys.binding(connectionId) });
      void client.invalidateQueries({ queryKey: connectorKeys.all });
      void client.invalidateQueries({ queryKey: catalogKeys.catalog });
    },
  });
}

/** 新建或更新连接器。 */
export function saveConnection(
  values: ConnectionValues,
  existing?: McpConnection,
  privileges?: ConnectorPrivilegeFlags,
) {
  return existing
    ? connectionApi.update(existing, connectionUpdateInput(values, existing, privileges))
    : connectionApi.create(connectionCreateInput(values, privileges));
}
