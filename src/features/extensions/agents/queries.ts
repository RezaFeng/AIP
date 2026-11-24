import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import { agentApi } from '@/api/agents';
import type { SkillSummary } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { isAssistant } from '@/features/chat/assistant';
import { chatKeys, useConnectionCatalog } from '@/features/chat/queries';
import { useSkills } from '../skills/queries';
import type { ConnectorOption } from './agent';

const agentKeys = {
  mine: ['my-agents'],
  shared: ['shared-agents'],
  allUpgrades: ['tool-upgrades'],
  upgrades: (agentId: number) => ['tool-upgrades', agentId],
};

/** 我创建的 AI员工（不含南枢助手）。 */
export const useMyAgents = () =>
  useQuery({
    queryKey: agentKeys.mine,
    queryFn: () => agentApi.listMine().then((agents) => agents.filter((a) => !isAssistant(a))),
  });

export const useSharedAgents = () =>
  useQuery({ queryKey: agentKeys.shared, queryFn: agentApi.listShared });

/** AI员工变化后刷新本页与对话页（AI员工列表、配置缓存、会话列表）及工具版本对比。 */
export function useRefreshAgents() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all(
        [
          agentKeys.mine,
          agentKeys.allUpgrades,
          chatKeys.agents,
          chatKeys.allAgentDetails,
          chatKeys.allConversations,
        ].map((queryKey) => client.invalidateQueries({ queryKey })),
      ),
    [client],
  );
}

/**
 * AI员工可关联的连接器：连接目录中启用、且有未被阻断工具的连接，
 * 选中即关联其中未被阻断的全部工具。卡片计数与编辑抽屉共用同一口径。
 */
export function useSelectableConnectors(): ConnectorOption[] | undefined {
  const { data: me } = useCurrentUser();
  const catalog = useConnectionCatalog();
  return useMemo(() => {
    if (!me || !catalog.data) return undefined;
    return catalog.data
      .filter((c) => c.enabled)
      .map((c) => ({
        id: c.id,
        name: c.name,
        shared: c.owner_id !== me.id,
        tools: c.tools.filter((t) => t.callability.status !== 'blocked'),
      }))
      .filter((c) => c.tools.length > 0);
  }, [me, catalog.data]);
}

export interface Selectable {
  mySkills: SkillSummary[];
  sharedSkills: SkillSummary[];
  skillIds: Set<number>;
  connectors: ConnectorOption[];
}

/** AI员工可选用的技能（只有启用的才能关联）与连接器。 */
export function useSelectable(): Selectable | undefined {
  const { data: me } = useCurrentUser();
  const skills = useSkills();
  const connectors = useSelectableConnectors();

  return useMemo(() => {
    if (!me || !skills.data || !connectors) return undefined;
    const enabledSkills = skills.data.filter((s) => s.enabled);
    return {
      mySkills: enabledSkills.filter((s) => s.owner_id === me.id),
      sharedSkills: enabledSkills.filter((s) => s.owner_id !== me.id),
      skillIds: new Set(enabledSkills.map((s) => s.id)),
      connectors,
    };
  }, [me, skills.data, connectors]);
}

/** 已关联工具的固定版本与最新版本（创建时不查询）。 */
export const useToolUpgrades = (agentId?: number) =>
  useQuery({
    queryKey: agentKeys.upgrades(agentId ?? 0),
    queryFn: () => agentApi.toolUpgrades(agentId!),
    enabled: agentId !== undefined,
  });
