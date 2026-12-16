import { useCallback, useMemo, useState } from 'react';
import type { MemoryScopeOverviewItem, MemoryScopeQuery, MemoryScopeTarget } from '@/api/memories';
import { useMemoryAgents, useMemoryOverview } from './queries';

export type DimensionKey = 'personal' | 'agent' | 'project' | 'space';

export interface AgentScopeEntry {
  agentId: number;
  label: string;
  activeCount: number;
  pendingCount: number;
  pinnedCount: number;
  overviewItem?: MemoryScopeOverviewItem;
}

export interface ProjectGroupEntry {
  projectId: string;
  label: string;
  baseOverview: MemoryScopeOverviewItem;
  agentScopes: MemoryScopeOverviewItem[];
  totalActive: number;
  totalPending: number;
}

export interface ProjectAgentOption {
  value: string;
  label: string;
  agentId?: number;
}

export interface ResolvedScope {
  target: MemoryScopeTarget;
  label: string;
  canManage: boolean;
  overviewItem?: MemoryScopeOverviewItem;
}

export const EMPTY_DIMENSION_TITLES: Record<DimensionKey, string> = {
  personal: '暂无记忆',
  agent: '暂无可用 AI员工',
  project: '暂无未归档项目工作区',
  space: '暂未加入协作群',
};

interface Options {
  open: boolean;
  onScopeChanged?: () => void;
}

/** 管理记忆中心四维范围树（个人 / AI员工 / 项目 / 协作群）的数据拉取、归并计算与激活状态。 */
export function useMemoryScopeNavigation({ open, onScopeChanged }: Options) {
  const [dimension, setDimension] = useState<DimensionKey>('personal');
  const [selectedAgentId, setSelectedAgentId] = useState<number | null>(null);
  const [showAllAgents, setShowAllAgents] = useState(false);
  const [selectedProjectId, setSelectedProjectId] = useState<string | null>(null);
  const [selectedProjectAgentId, setSelectedProjectAgentId] = useState<number | null>(null);
  const [selectedSpaceId, setSelectedSpaceId] = useState<string | null>(null);
  const [loadAgents, setLoadAgents] = useState(false);

  const overviewQuery = useMemoryOverview(open);
  const overview = overviewQuery.data;
  const agentsQuery = useMemoryAgents(open && loadAgents);
  const allAgents = useMemo(() => agentsQuery.data ?? [], [agentsQuery.data]);

  const agentEntries = useMemo<AgentScopeEntry[]>(() => {
    const overviewAgents = overview?.agents ?? [];
    const byId = new Map<number, AgentScopeEntry>();

    for (const item of overviewAgents) {
      if (item.agent_id == null) continue;
      byId.set(item.agent_id, {
        agentId: item.agent_id,
        label: item.label,
        activeCount: item.active_count,
        pendingCount: item.pending_review_count,
        pinnedCount: item.pinned_count,
        overviewItem: item,
      });
    }

    const shouldMergeAll = showAllAgents || overviewAgents.length === 0;
    if (shouldMergeAll) {
      for (const agent of allAgents) {
        if (!byId.has(agent.id)) {
          byId.set(agent.id, {
            agentId: agent.id,
            label: agent.name,
            activeCount: 0,
            pendingCount: 0,
            pinnedCount: 0,
          });
        }
      }
    }

    return [...byId.values()];
  }, [allAgents, overview?.agents, showAllAgents]);

  const projectGroups = useMemo<ProjectGroupEntry[]>(() => {
    const rawProjects = overview?.projects ?? [];
    const baseById = new Map<string, MemoryScopeOverviewItem>();
    const agentScopesByProject = new Map<string, MemoryScopeOverviewItem[]>();

    for (const item of rawProjects) {
      if (!item.project_id) continue;
      if (item.scope_kind === 'project') {
        baseById.set(item.project_id, item);
      } else if (item.scope_kind === 'project_agent') {
        const list = agentScopesByProject.get(item.project_id) ?? [];
        list.push(item);
        agentScopesByProject.set(item.project_id, list);
      }
    }

    const groups: ProjectGroupEntry[] = [];
    for (const [projectId, baseOverview] of baseById) {
      const agentScopes = agentScopesByProject.get(projectId) ?? [];
      const totalActive =
        baseOverview.active_count + agentScopes.reduce((sum, cur) => sum + cur.active_count, 0);
      const totalPending =
        baseOverview.pending_review_count +
        agentScopes.reduce((sum, cur) => sum + cur.pending_review_count, 0);
      groups.push({
        projectId,
        label: baseOverview.label,
        baseOverview,
        agentScopes,
        totalActive,
        totalPending,
      });
    }

    groups.sort((a, b) => {
      const aHas = a.totalActive + a.totalPending > 0 ? 0 : 1;
      const bHas = b.totalActive + b.totalPending > 0 ? 0 : 1;
      if (aHas !== bHas) return aHas - bHas;
      if (b.totalPending !== a.totalPending) return b.totalPending - a.totalPending;
      if (b.totalActive !== a.totalActive) return b.totalActive - a.totalActive;
      return a.label.localeCompare(b.label, 'zh-CN');
    });
    return groups;
  }, [overview?.projects]);

  const spaceEntries = useMemo(() => overview?.spaces ?? [], [overview?.spaces]);

  const activeAgentEntry = useMemo(() => {
    if (agentEntries.length === 0) return null;
    if (selectedAgentId != null) {
      const matched = agentEntries.find((a) => a.agentId === selectedAgentId);
      if (matched) return matched;
    }
    return agentEntries[0];
  }, [agentEntries, selectedAgentId]);

  const activeProjectGroup = useMemo(() => {
    if (projectGroups.length === 0) return null;
    if (selectedProjectId != null) {
      const matched = projectGroups.find((p) => p.projectId === selectedProjectId);
      if (matched) return matched;
    }
    return projectGroups[0];
  }, [projectGroups, selectedProjectId]);

  const activeSpaceEntry = useMemo(() => {
    if (spaceEntries.length === 0) return null;
    if (selectedSpaceId != null) {
      const matched = spaceEntries.find((s) => s.space_id === selectedSpaceId);
      if (matched) return matched;
    }
    return spaceEntries[0];
  }, [selectedSpaceId, spaceEntries]);

  const projectAgentOptions = useMemo<ProjectAgentOption[]>(() => {
    if (!activeProjectGroup) return [];
    const options: ProjectAgentOption[] = [
      {
        value: 'all',
        label:
          activeProjectGroup.baseOverview.active_count > 0
            ? `项目通用（${activeProjectGroup.baseOverview.active_count}）`
            : '项目通用',
      },
    ];
    const seen = new Set<number>();
    const agentNameById = new Map(allAgents.map((a) => [a.id, a.name]));

    for (const sub of activeProjectGroup.agentScopes) {
      if (sub.agent_id == null) continue;
      seen.add(sub.agent_id);
      const rawName =
        agentNameById.get(sub.agent_id) ?? sub.label.replace(`${activeProjectGroup.label} · `, '');
      const countParts: string[] = [];
      if (sub.active_count > 0) countParts.push(`${sub.active_count}`);
      if (sub.pending_review_count > 0) countParts.push(`${sub.pending_review_count} 待审`);
      options.push({
        value: String(sub.agent_id),
        label: countParts.length > 0 ? `${rawName}（${countParts.join(' / ')}）` : rawName,
        agentId: sub.agent_id,
      });
    }

    for (const agent of allAgents) {
      if (seen.has(agent.id)) continue;
      options.push({
        value: String(agent.id),
        label: agent.name,
        agentId: agent.id,
      });
    }
    return options;
  }, [activeProjectGroup, allAgents]);

  const resolvedScope = useMemo<ResolvedScope | null>(() => {
    if (dimension === 'personal') {
      return {
        target: { kind: 'personal' },
        label: '个人记忆',
        canManage: true,
        overviewItem: overview?.personal,
      };
    }

    if (dimension === 'agent') {
      if (!activeAgentEntry) return null;
      return {
        target: { kind: 'agent', agent_id: activeAgentEntry.agentId },
        label: activeAgentEntry.label,
        canManage: true,
        overviewItem: activeAgentEntry.overviewItem,
      };
    }

    if (dimension === 'project') {
      if (!activeProjectGroup) return null;
      if (selectedProjectAgentId != null) {
        const subOverview = activeProjectGroup.agentScopes.find(
          (item) => item.agent_id === selectedProjectAgentId,
        );
        const agentName =
          allAgents.find((a) => a.id === selectedProjectAgentId)?.name ??
          subOverview?.label.replace(`${activeProjectGroup.label} · `, '') ??
          `AI员工 #${selectedProjectAgentId}`;
        return {
          target: {
            kind: 'project_agent',
            project_id: activeProjectGroup.projectId,
            agent_id: selectedProjectAgentId,
          },
          label: `${activeProjectGroup.label} · ${agentName}`,
          canManage: true,
          overviewItem: subOverview,
        };
      }
      return {
        target: { kind: 'project', project_id: activeProjectGroup.projectId },
        label: activeProjectGroup.label,
        canManage: true,
        overviewItem: activeProjectGroup.baseOverview,
      };
    }

    if (!activeSpaceEntry || !activeSpaceEntry.space_id) return null;
    return {
      target: { kind: 'space', space_id: activeSpaceEntry.space_id },
      label: activeSpaceEntry.label,
      canManage: activeSpaceEntry.can_manage,
      overviewItem: activeSpaceEntry,
    };
  }, [
    activeAgentEntry,
    activeProjectGroup,
    activeSpaceEntry,
    allAgents,
    dimension,
    overview?.personal,
    selectedProjectAgentId,
  ]);

  const scopeQuery = useMemo<MemoryScopeQuery | null>(() => {
    if (!resolvedScope) return null;
    return {
      scope_kind: resolvedScope.target.kind,
      agent_id: resolvedScope.target.agent_id ?? undefined,
      project_id: resolvedScope.target.project_id ?? undefined,
      space_id: resolvedScope.target.space_id ?? undefined,
    };
  }, [resolvedScope]);

  const selectDimension = useCallback(
    (next: DimensionKey) => {
      if (next === 'agent' || next === 'project') {
        setLoadAgents(true);
      }
      setDimension(next);
      if (next !== 'project') {
        setSelectedProjectAgentId(null);
      }
      onScopeChanged?.();
    },
    [onScopeChanged],
  );

  const selectAgent = useCallback(
    (agentId: number) => {
      setSelectedAgentId(agentId);
      onScopeChanged?.();
    },
    [onScopeChanged],
  );

  const selectProject = useCallback(
    (projectId: string) => {
      setSelectedProjectId(projectId);
      setSelectedProjectAgentId(null);
      onScopeChanged?.();
    },
    [onScopeChanged],
  );

  const selectProjectAgent = useCallback(
    (agentId: number | null) => {
      setSelectedProjectAgentId(agentId);
      onScopeChanged?.();
    },
    [onScopeChanged],
  );

  const selectSpace = useCallback(
    (spaceId: string) => {
      setSelectedSpaceId(spaceId);
      onScopeChanged?.();
    },
    [onScopeChanged],
  );

  return {
    overview,
    overviewLoading: overviewQuery.isLoading,
    dimension,
    showAllAgents,
    hasMoreAgents: allAgents.length > (overview?.agents?.length ?? 0),
    agentEntries,
    projectGroups,
    spaceEntries,
    activeAgentEntry,
    activeProjectGroup,
    activeSpaceEntry,
    selectedProjectAgentId,
    projectAgentOptions,
    resolvedScope,
    scopeQuery,
    setShowAllAgents,
    selectDimension,
    selectAgent,
    selectProject,
    selectProjectAgent,
    selectSpace,
  };
}

export type MemoryScopeNavigation = ReturnType<typeof useMemoryScopeNavigation>;
