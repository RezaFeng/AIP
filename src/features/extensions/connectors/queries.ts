import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { connectionApi, toolApi, type McpConnection } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { chatKeys } from '@/features/chat/queries';
import {
  connectionChanged,
  connectionInput,
  forEachTool,
  groupConnectors,
  throwFailures,
  toolDisplayName,
  type ConnectionValues,
  type Connector,
} from './connector';

const connectorsKey = ['connectors'];

/**
 * 我的连接器：MCP 连接及绑定它们的工具。工具目录与对话页共用缓存；目录不含所属连接，
 * 需逐个读取自己的 MCP 工具详情后按连接归组。
 */
export function useConnectors() {
  const client = useQueryClient();
  const { data: me } = useCurrentUser();
  return useQuery({
    queryKey: [...connectorsKey, me?.id],
    enabled: me !== undefined,
    queryFn: async () => {
      const [connections, tools] = await Promise.all([
        connectionApi.list(),
        client.fetchQuery({ queryKey: chatKeys.tools, queryFn: toolApi.userTools }),
      ]);
      const mine = tools.filter((t) => t.owner_id === me!.id && t.kind === 'mcp');
      const details = await Promise.all(mine.map((t) => toolApi.get(t.id)));
      return groupConnectors(connections, details);
    },
  });
}

/** 有权使用的连接及其已发布工具（含可调用状态），AI员工选择连接器、对话页能力列表使用。 */
export const useConnectionCatalog = () =>
  useQuery({ queryKey: chatKeys.catalog, queryFn: connectionApi.catalog });

/** 工具变化后刷新连接器、连接目录，以及对话页中 AI员工的能力列表。 */
export function useRefreshConnectors() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all([
        client.invalidateQueries({ queryKey: chatKeys.tools }),
        client.invalidateQueries({ queryKey: connectorsKey }),
        client.invalidateQueries({ queryKey: chatKeys.catalog }),
      ]),
    [client],
  );
}

/** 按表单保存连接：没有时新建，有修改时更新，否则原样返回。 */
export async function saveConnection(values: ConnectionValues, current?: McpConnection) {
  if (!current) return connectionApi.create(connectionInput(values));
  if (!connectionChanged(values, current)) return current;
  return connectionApi.update(current, connectionInput(values, current));
}

/**
 * 保存连接器：先保存连接，再逐个重新保存其下工具。工具保存时才会绑定连接的新版本
 * （地址、凭据），同时写入新的显示名称与可见范围。停用的连接不能绑定，重新启用并保存时再绑定。
 */
export async function saveConnector({ connection, tools }: Connector, values: ConnectionValues) {
  const saved = await saveConnection(values, connection);
  if (!saved.enabled) return;
  await forEachTool(
    tools,
    (tool) =>
      toolApi.update(tool, {
        display_name: toolDisplayName(saved.name, tool.mcp_tool_name ?? ''),
        visibility: values.visibility,
      }),
    '保存',
  );
}

/** 删除连接器：后端删除连接时不会删除工具，先删工具（不连接远端，可并行），全部成功后再删连接。 */
export async function removeConnector({ connection, tools }: Connector) {
  const results = await Promise.allSettled(tools.map((tool) => toolApi.remove(tool.id)));
  throwFailures(
    results.flatMap((result, i) =>
      result.status === 'rejected'
        ? [`${tools[i].mcp_tool_name}：${(result.reason as Error).message}`]
        : [],
    ),
    '删除',
  );
  await connectionApi.remove(connection.id);
}
