import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import { agentApi } from '@/api/agents';
import type { SkillSummary } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { isAssistant } from '@/features/chat/assistant';
import { chatKeys } from '@/features/chat/queries';
import { useConnectors } from '../connectors/queries';
import { useSkills } from '../skills/queries';
import type { ConnectorOption } from './agent';

const agentKeys = {
  mine: ['my-agents'],
  shared: ['shared-agents'],
};

/** 我创建的 AI员工（不含南枢助手）。 */
export const useMyAgents = () =>
  useQuery({
    queryKey: agentKeys.mine,
    queryFn: () => agentApi.listMine().then((agents) => agents.filter((a) => !isAssistant(a))),
  });

export const useSharedAgents = () =>
  useQuery({ queryKey: agentKeys.shared, queryFn: agentApi.listShared });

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

export interface Selectable {
  mySkills: SkillSummary[];
  sharedSkills: SkillSummary[];
  skillIds: Set<number>;
  connectors: ConnectorOption[];
}

/**
 * AI员工可选用的技能与连接器：只有启用的技能、启用的连接器才能关联；
 * 选中连接器即关联其中启用的全部工具。他人公开的连接器暂未开放。
 */
export function useSelectable(): Selectable | undefined {
  const { data: me } = useCurrentUser();
  const skills = useSkills();
  const connectors = useConnectors();

  return useMemo(() => {
    if (!me || !skills.data || !connectors.data) return undefined;
    const enabledSkills = skills.data.filter((s) => s.enabled);
    return {
      mySkills: enabledSkills.filter((s) => s.owner_id === me.id),
      sharedSkills: enabledSkills.filter((s) => s.owner_id !== me.id),
      skillIds: new Set(enabledSkills.map((s) => s.id)),
      connectors: connectors.data
        .filter((c) => c.connection.enabled)
        .map((c) => ({
          id: c.connection.id,
          name: c.connection.name,
          toolIds: c.tools.filter((t) => t.enabled).map((t) => t.id),
        })),
    };
  }, [me, skills.data, connectors.data]);
}
