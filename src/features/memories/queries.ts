import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { agentApi, type Agent } from '@/api/agents';
import {
  memoryApi,
  type MemoryListParams,
  type MemoryScopeTarget,
  type MemorySearchParams,
} from '@/api/memories';

export const memoryKeys = {
  all: ['memories'] as const,
  overview: () => [...memoryKeys.all, 'overview'] as const,
  lists: () => [...memoryKeys.all, 'list'] as const,
  list: (params: MemoryListParams) => [...memoryKeys.lists(), params] as const,
  searches: () => [...memoryKeys.all, 'search'] as const,
  search: (params: MemorySearchParams) => [...memoryKeys.searches(), params] as const,
  settingsAll: () => [...memoryKeys.all, 'settings'] as const,
  settings: (target: MemoryScopeTarget) => [...memoryKeys.settingsAll(), target] as const,
  agents: () => [...memoryKeys.all, 'agents'] as const,
};

export function useMemoryOverview(enabled = true) {
  return useQuery({
    queryKey: memoryKeys.overview(),
    queryFn: memoryApi.overview,
    enabled,
    staleTime: 30_000,
  });
}

export function useMemoryList(params: MemoryListParams | null, enabled = true) {
  return useQuery({
    queryKey: params ? memoryKeys.list(params) : [...memoryKeys.lists(), 'none'],
    queryFn: () => memoryApi.list(params!),
    enabled: enabled && Boolean(params),
    placeholderData: keepPreviousData,
  });
}

export function useMemorySearch(params: MemorySearchParams | null, enabled = true) {
  const hasQuery = Boolean(params?.q.trim());
  return useQuery({
    queryKey: params ? memoryKeys.search(params) : [...memoryKeys.searches(), 'none'],
    queryFn: () => memoryApi.search(params!),
    enabled: enabled && hasQuery,
    staleTime: 10_000,
  });
}

export function useMemorySettings(target: MemoryScopeTarget | null, enabled = true) {
  return useQuery({
    queryKey: target ? memoryKeys.settings(target) : [...memoryKeys.settingsAll(), 'none'],
    queryFn: () => memoryApi.getSettings(target!),
    enabled: enabled && Boolean(target),
    staleTime: 30_000,
  });
}

/** 合并用户自有与有权使用的 AI员工，供 AI员工维度与项目内筛选切换。 */
export function useMemoryAgents(enabled = true) {
  return useQuery({
    queryKey: memoryKeys.agents(),
    queryFn: async () => {
      const [usable, mine] = await Promise.all([agentApi.listUsable(), agentApi.listMine()]);
      const map = new Map<number, Agent>();
      for (const agent of [...usable, ...mine]) {
        if (!agent.is_system_default && !map.has(agent.id)) {
          map.set(agent.id, agent);
        }
      }
      return [...map.values()].sort((a, b) => a.name.localeCompare(b.name, 'zh-CN'));
    },
    enabled,
    staleTime: 60_000,
  });
}

export function useRefreshMemories() {
  const queryClient = useQueryClient();
  return useCallback(
    () => queryClient.invalidateQueries({ queryKey: memoryKeys.all }),
    [queryClient],
  );
}
