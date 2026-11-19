import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { connectionApi, toolApi } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { chatKeys } from '@/features/chat/queries';
import {
  connectionInput,
  forEachTool,
  groupConnectors,
  toolDisplayName,
  type ConnectionValues,
  type Connector,
} from './connector';

const connectorsKey = ['connectors'];

/**
 * 我的连接器：MCP 连接及绑定它们的工具。工具列表不含所属连接，
 * 需逐个读取自己的 MCP 工具详情后按连接归组。
 */
export function useConnectors() {
  const { data: me } = useCurrentUser();
  return useQuery({
    queryKey: [...connectorsKey, me?.id],
    enabled: me !== undefined,
    queryFn: async () => {
      const [connections, tools] = await Promise.all([connectionApi.list(), toolApi.userTools()]);
      const mine = tools.filter((t) => t.owner_id === me!.id && t.kind === 'mcp');
      const details = await Promise.all(mine.map((t) => toolApi.get(t.id)));
      return groupConnectors(connections, details);
    },
  });
}

/** 工具变化后刷新连接器，以及对话页中 AI员工的能力列表。 */
export function useRefreshConnectors() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all([
        client.invalidateQueries({ queryKey: connectorsKey }),
        client.invalidateQueries({ queryKey: chatKeys.tools }),
      ]),
    [client],
  );
}

/**
 * 保存连接器：先更新连接，再逐个重新保存其下工具。工具保存时才会绑定连接的新版本
 * （地址、凭据），同时写入新的显示名称与可见范围。停用的连接不能绑定，重新启用并保存时再绑定。
 */
export async function saveConnector({ connection, tools }: Connector, values: ConnectionValues) {
  const { input, clear } = connectionInput(values, connection);
  const saved = await connectionApi.update(connection, { ...input, clear_credentials: clear });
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

/** 删除连接器：后端删除连接时不会删除工具，先删工具，全部成功后再删连接。 */
export async function removeConnector({ connection, tools }: Connector) {
  await forEachTool(tools, (tool) => toolApi.remove(tool.id), '删除');
  await connectionApi.remove(connection.id);
}
