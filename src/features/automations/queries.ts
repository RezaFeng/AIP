import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { agentApi } from '@/api/agents';
import {
  automationApi,
  type AutomationInboxParams,
  type AutomationListParams,
  type AutomationSchedulePreviewInput,
} from '@/api/automations';
import { projectApi } from '@/api/projects';

export const automationKeys = {
  all: ['automations'] as const,
  lists: () => [...automationKeys.all, 'list'] as const,
  list: (params: AutomationListParams) => [...automationKeys.lists(), params] as const,
  details: () => [...automationKeys.all, 'detail'] as const,
  detail: (id: string) => [...automationKeys.details(), id] as const,
  dispatches: (id: string, page: number, pageSize: number) =>
    [...automationKeys.all, 'dispatches', id, page, pageSize] as const,
  inboxes: () => [...automationKeys.all, 'inbox'] as const,
  inbox: (params: AutomationInboxParams) => [...automationKeys.inboxes(), params] as const,
  inboxSummary: () => [...automationKeys.all, 'inbox-summary'] as const,
  preview: (key: string) => [...automationKeys.all, 'preview', key] as const,
  agents: () => [...automationKeys.all, 'agents'] as const,
  defaultAgent: () => [...automationKeys.all, 'default-agent'] as const,
  models: () => [...automationKeys.all, 'models'] as const,
  projects: () => [...automationKeys.all, 'projects'] as const,
};

export function useAutomationsList(params: AutomationListParams) {
  return useQuery({
    queryKey: automationKeys.list(params),
    queryFn: () => automationApi.list(params),
    placeholderData: keepPreviousData,
  });
}

export function useAutomationDetail(id: string | undefined) {
  return useQuery({
    queryKey: id ? automationKeys.detail(id) : [...automationKeys.details(), 'none'],
    queryFn: () => automationApi.get(id!),
    enabled: Boolean(id),
  });
}

export function useAutomationDispatches(id: string | undefined, page: number, pageSize = 20) {
  return useQuery({
    queryKey: automationKeys.dispatches(id ?? '', page, pageSize),
    queryFn: () => automationApi.dispatches(id!, { page, page_size: pageSize }),
    enabled: Boolean(id),
    placeholderData: keepPreviousData,
    refetchInterval: (query) => {
      const items = query.state.data?.items;
      const hasActive = items?.some(
        (d) => d.dispatch_state === 'dispatched' || d.dispatch_state === 'running',
      );
      return hasActive ? 5000 : false;
    },
  });
}

export function useAutomationInbox(params: AutomationInboxParams, enabled = true) {
  return useQuery({
    queryKey: automationKeys.inbox(params),
    queryFn: () => automationApi.inbox(params),
    enabled,
    placeholderData: keepPreviousData,
    refetchInterval: (query) => {
      const items = query.state.data?.items;
      const hasActive = items?.some(
        (d) => d.dispatch_state === 'dispatched' || d.dispatch_state === 'running',
      );
      return hasActive ? 10000 : false;
    },
  });
}

export function useAutomationInboxSummary(enabled = true) {
  return useQuery({
    queryKey: automationKeys.inboxSummary(),
    queryFn: automationApi.inboxSummary,
    enabled,
    staleTime: 30_000,
    retry: false,
  });
}

export function useSchedulePreview(input: AutomationSchedulePreviewInput | null, enabled: boolean) {
  const key = input ? JSON.stringify(input) : '';
  return useQuery({
    queryKey: automationKeys.preview(key),
    queryFn: () => automationApi.schedulePreview(input!),
    enabled: enabled && Boolean(input),
    staleTime: 30_000,
    retry: false,
  });
}

export function useAutomationAgents() {
  return useQuery({
    queryKey: automationKeys.agents(),
    queryFn: async () => {
      const items = await agentApi.listMine();
      return items.filter((a) => !a.is_system_default);
    },
    staleTime: 60_000,
  });
}

export function useAutomationDefaultAgent() {
  return useQuery({
    queryKey: automationKeys.defaultAgent(),
    queryFn: agentApi.defaultAgent,
    staleTime: 60_000,
  });
}

export function useAutomationModels() {
  return useQuery({
    queryKey: automationKeys.models(),
    queryFn: agentApi.availableModels,
    staleTime: 60_000,
  });
}

export function useAutomationProjects() {
  return useQuery({
    queryKey: automationKeys.projects(),
    queryFn: () => projectApi.list({ archived: false, page_size: 100 }).then((p) => p.items),
    staleTime: 60_000,
  });
}

export function useRefreshAutomations() {
  const queryClient = useQueryClient();
  return useCallback(
    () => queryClient.invalidateQueries({ queryKey: automationKeys.all }),
    [queryClient],
  );
}
