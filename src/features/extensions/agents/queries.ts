import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import { agentApi } from '@/api/agents';
import type { SkillSummary } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { catalogKeys } from '@/hooks/useCatalogQueries';
import { bindingModeOf, connectionApprovalModeOf, visibilityOf } from '../connectors/connector';
import { useConnectors } from '../connectors/queries';
import { useSkills } from '../skills/queries';
import type { ConnectorOption } from './agent';

const agentKeys = {
  mine: ['my-agents'],
  shared: ['public-agents'],
  allHealth: ['agent-bindings-health'],
  health: (agentId: number) => ['agent-bindings-health', agentId],
};

/** 我创建的专职 AI员工（v2 列表已自动排除系统默认助手）。 */
export const useMyAgents = () =>
  useQuery({
    queryKey: agentKeys.mine,
    queryFn: agentApi.listMine,
  });

/** 发布并共享给当前用户的 AI员工。 */
export const usePublicAgents = () =>
  useQuery({
    queryKey: agentKeys.shared,
    queryFn: agentApi.listPublic,
  });

/** AI员工变化后刷新本页与对话页（默认主控助手、AI员工列表、绑定健康度）。 */
export function useRefreshAgents() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all(
        [
          agentKeys.mine,
          agentKeys.shared,
          agentKeys.allHealth,
          catalogKeys.agents,
          catalogKeys.defaultAgent,
        ].map((queryKey) => client.invalidateQueries({ queryKey })),
      ),
    [client],
  );
}

/** AI员工可关联的连接器：已启用且至少包含一个已同步工具的连接（含平台公开连接器）。 */
export function useSelectableConnectors(): ConnectorOption[] | undefined {
  const connectors = useConnectors('all');
  return useMemo(() => {
    if (!connectors.data) return undefined;
    return connectors.data
      .filter((c) => c.enabled && (c.tools?.length ?? 0) > 0)
      .map((c) => ({
        id: c.id,
        name: c.name,
        shared: c.can_edit === false,
        visibility: visibilityOf(c),
        userBindingMode: bindingModeOf(c),
        approvalMode: connectionApprovalModeOf(c.approval_mode),
        tools: c.tools ?? [],
      }));
  }, [connectors.data]);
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
      mySkills: enabledSkills.filter((s) =>
        s.readonly === undefined ? s.owner_id === me.id : !s.readonly,
      ),
      sharedSkills: enabledSkills.filter((s) =>
        s.readonly === undefined ? s.owner_id !== me.id : s.readonly,
      ),
      skillIds: new Set(enabledSkills.map((s) => s.id)),
      connectors,
    };
  }, [me, skills.data, connectors]);
}

/** 已关联技能与工具的版本健康度检查（创建时不查询）。 */
export const useBindingsHealth = (agentId?: number) =>
  useQuery({
    queryKey: agentKeys.health(agentId ?? 0),
    queryFn: () => agentApi.bindingsHealth(agentId!),
    enabled: agentId !== undefined,
  });
