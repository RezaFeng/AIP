import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { toolApi } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { chatKeys } from '@/features/chat/queries';
import { groupConnectors } from './connector';

const connectorsKey = ['connectors'];

/**
 * 我的连接器。工具列表不含连接地址，需逐个读取自己的 MCP 工具详情后按地址聚合；
 * 同时返回我已用过的工具名，新建工具时避免重名。
 */
export function useConnectors() {
  const { data: me } = useCurrentUser();
  return useQuery({
    queryKey: [...connectorsKey, me?.id],
    enabled: me !== undefined,
    queryFn: async () => {
      const mine = (await toolApi.userTools()).filter((t) => t.owner_id === me!.id);
      const details = await Promise.all(
        mine.filter((t) => t.kind === 'mcp').map((t) => toolApi.get(t.id)),
      );
      return { connectors: groupConnectors(details), toolNames: mine.map((t) => t.name) };
    },
  });
}

/** 工具变化后刷新连接器，以及对话页中 AI员工的能力列表。 */
export function useConnectorCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refresh: () =>
        Promise.all([
          client.invalidateQueries({ queryKey: connectorsKey }),
          client.invalidateQueries({ queryKey: chatKeys.tools }),
        ]),
    }),
    [client],
  );
}
