import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import { agentApi } from '@/api/agents';
import { toolApi, toolLabel, type SkillSummary, type ToolEffect } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { isAssistant } from '@/features/chat/assistant';
import { chatKeys } from '@/features/chat/queries';
import { useConnectors } from '../connectors/queries';
import { useSkills } from '../skills/queries';
import type { MyAgent } from './agent';

const agentKeys = {
  mine: ['my-agents'],
  shared: ['shared-agents'],
};

/** 我创建的 AI员工（不含南枢助手）及各自的共享对象。 */
export function useMyAgents() {
  return useQuery({
    queryKey: agentKeys.mine,
    queryFn: async (): Promise<MyAgent[]> => {
      const agents = (await agentApi.listMine()).filter((a) => !isAssistant(a));
      const shares = await Promise.all(agents.map((a) => agentApi.shares(a.id)));
      return agents.map((agent, i) => ({ agent, shares: shares[i] }));
    },
  });
}

export const useSharedAgents = () =>
  useQuery({ queryKey: agentKeys.shared, queryFn: agentApi.listShared });

export const useRuntimeLimits = () =>
  useQuery({ queryKey: ['runtime-limits'], queryFn: agentApi.runtimeLimits, staleTime: Infinity });

/** AI员工变化后刷新本页与对话页（AI员工列表、配置缓存、会话列表）。 */
export function useRefreshAgents() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all(
        [agentKeys.mine, chatKeys.agents, ['agent'], ['conversations']].map((queryKey) =>
          client.invalidateQueries({ queryKey }),
        ),
      ),
    [client],
  );
}

/** 按用户名搜索可共享的用户；不足 2 个字符时不搜索。 */
export const useShareTargets = (keyword: string) =>
  useQuery({
    queryKey: ['share-targets', keyword],
    queryFn: () => agentApi.shareTargets(keyword),
    enabled: keyword.length >= 2,
  });

export interface ToolOption {
  id: number;
  label: string;
  description: string;
  /** 他人公开的工具目录不含读写属性。 */
  effect?: ToolEffect;
}

/** 可选工具的分组：我的连接器各为一组，他人公开的工具归入“共享资源”。 */
export interface ToolGroup {
  key: string;
  title: string;
  tools: ToolOption[];
}

export interface Selectable {
  mySkills: SkillSummary[];
  sharedSkills: SkillSummary[];
  toolGroups: ToolGroup[];
  skillIds: Set<number>;
  toolIds: Set<number>;
}

/**
 * AI员工可选用的技能与工具：只有启用的才能关联（工具还需所属连接器启用）。
 * 工具目录不含所属连接，我的工具按连接器数据归组。
 */
export function useSelectable(): Selectable | undefined {
  const { data: me } = useCurrentUser();
  const skills = useSkills();
  const connectors = useConnectors();
  const tools = useQuery({ queryKey: chatKeys.tools, queryFn: toolApi.userTools });

  return useMemo(() => {
    if (!me || !skills.data || !connectors.data || !tools.data) return undefined;
    const enabledSkills = skills.data.filter((s) => s.enabled);
    const grouped = new Set(connectors.data.flatMap((c) => c.tools.map((t) => t.id)));
    const toolGroups: ToolGroup[] = [
      ...connectors.data
        .filter((c) => c.connection.enabled)
        .map((c) => ({
          key: `connection-${c.connection.id}`,
          title: c.connection.name,
          tools: c.tools
            .filter((t) => t.enabled)
            .map((t) => ({
              id: t.id,
              label: t.mcp_tool_name ?? toolLabel(t),
              description: t.description,
              effect: t.effect,
            })),
        })),
      {
        key: 'shared',
        title: '共享资源',
        tools: tools.data
          .filter((t) => t.enabled && !grouped.has(t.id) && t.owner_id !== me.id)
          .map((t) => ({ id: t.id, label: toolLabel(t), description: t.description })),
      },
    ].filter((g) => g.tools.length > 0);
    return {
      mySkills: enabledSkills.filter((s) => s.owner_id === me.id),
      sharedSkills: enabledSkills.filter((s) => s.owner_id !== me.id),
      toolGroups,
      skillIds: new Set(enabledSkills.map((s) => s.id)),
      toolIds: new Set(toolGroups.flatMap((g) => g.tools.map((t) => t.id))),
    };
  }, [me, skills.data, connectors.data, tools.data]);
}
