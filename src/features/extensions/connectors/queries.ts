import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { connectionApi, type McpConnection } from '@/api/extensions';
import { chatKeys } from '@/features/chat/queries';
import { connectionCreateInput, connectionUpdateInput, type ConnectionValues } from './connector';

const CONNECTOR_KEY = ['connectors'];

/** 获取本人与获共享的全部 MCP 连接（v2 直接内嵌已同步工具目录）。 */
export function useConnectors() {
  return useQuery({
    queryKey: CONNECTOR_KEY,
    queryFn: () => connectionApi.list('all'),
  });
}

export function useRefreshConnectors() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all([
        client.invalidateQueries({ queryKey: CONNECTOR_KEY }),
        client.invalidateQueries({ queryKey: chatKeys.catalog }),
      ]),
    [client],
  );
}

/** 新建或更新 MCP 连接。 */
export function saveConnection(values: ConnectionValues, existing?: McpConnection) {
  return existing
    ? connectionApi.update(existing, connectionUpdateInput(values, existing))
    : connectionApi.create(connectionCreateInput(values));
}
