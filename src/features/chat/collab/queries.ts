import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { agentApi } from '@/api/agents';
import { spaceApi } from '@/api/spaces';

export const spaceKeys = {
  all: ['spaces'] as const,
  list: (archived: boolean) => ['spaces', archived] as const,
  detail: (spaceId: string) => ['space-detail', spaceId] as const,
  messages: (spaceId: string) => ['space-messages', spaceId] as const,
  sessionsRoot: (spaceId: string) => ['space-sessions', spaceId] as const,
  sessions: (spaceId: string, includeArchived = false) =>
    ['space-sessions', spaceId, includeArchived] as const,
  runs: (spaceId: string) => ['space-runs', spaceId] as const,
  agentRuns: (spaceId: string, agentKey: number | 'assistant') =>
    ['space-runs', spaceId, 'agent', agentKey] as const,
  files: (spaceId: string) => ['space-files', spaceId] as const,
  fileVersions: (spaceId: string, fileId: string) =>
    ['space-file-versions', spaceId, fileId] as const,
  automations: (spaceId: string) => ['space-automations', spaceId] as const,
  automationDetail: (spaceId: string, automationId: string) =>
    ['space-automation-detail', spaceId, automationId] as const,
  automationDispatches: (spaceId: string, automationId: string) =>
    ['space-automation-dispatches', spaceId, automationId] as const,
  members: (spaceId: string) => ['space-members', spaceId] as const,
  agents: (spaceId: string) => ['space-agents', spaceId] as const,
  usableAgents: ['space-usable-agents'] as const,
  userDirectory: (q: string) => ['user-directory', q] as const,
};

export const useSpaces = (archived = false) =>
  useQuery({
    queryKey: spaceKeys.list(archived),
    queryFn: ({ signal }) => spaceApi.list(archived, signal),
  });

export const useSpace = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.detail(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.get(spaceId!, signal),
  });

export const useSpaceMessages = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.messages(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.messages(spaceId!, { limit: 50 }, signal),
  });

export const useSpaceSessions = (spaceId: string | undefined, includeArchived = false) =>
  useQuery({
    queryKey: spaceKeys.sessions(spaceId ?? '', includeArchived),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.sessions(spaceId!, { includeArchived, limit: 100 }, signal),
  });

export const useSpaceRuns = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.runs(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.runs(spaceId!, { activeOnly: false, limit: 100 }, signal),
  });

export const useSpaceAgentRuns = (
  spaceId: string | undefined,
  agentKey: number | 'assistant' | undefined,
) =>
  useQuery({
    queryKey: spaceKeys.agentRuns(spaceId ?? '', agentKey ?? 0),
    enabled: Boolean(spaceId && agentKey !== undefined),
    queryFn: ({ signal }) =>
      spaceApi.runs(
        spaceId!,
        {
          activeOnly: false,
          agentId: agentKey === 'assistant' ? 0 : agentKey!,
          limit: 100,
        },
        signal,
      ),
  });

export const useSpaceFiles = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.files(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.files(spaceId!, signal),
  });

export const useSpaceFileVersions = (
  spaceId: string | undefined,
  fileId: string | undefined,
  enabled: boolean,
) =>
  useQuery({
    queryKey: spaceKeys.fileVersions(spaceId ?? '', fileId ?? ''),
    enabled: Boolean(spaceId && fileId && enabled),
    queryFn: ({ signal }) => spaceApi.fileVersions(spaceId!, fileId!, signal),
  });

export const useSpaceAutomations = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.automations(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.automations(spaceId!, signal),
  });

export const useSpaceAutomation = (spaceId: string | undefined, automationId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.automationDetail(spaceId ?? '', automationId ?? ''),
    enabled: Boolean(spaceId && automationId),
    queryFn: ({ signal }) => spaceApi.getAutomation(spaceId!, automationId!, signal),
  });

export const useSpaceAutomationDispatches = (
  spaceId: string | undefined,
  automationId: string | undefined,
) =>
  useQuery({
    queryKey: spaceKeys.automationDispatches(spaceId ?? '', automationId ?? ''),
    enabled: Boolean(spaceId && automationId),
    queryFn: ({ signal }) => spaceApi.automationDispatches(spaceId!, automationId!, signal),
  });

export const useSpaceMembers = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.members(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.members(spaceId!, signal),
  });

export const useSpaceAgents = (spaceId: string | undefined) =>
  useQuery({
    queryKey: spaceKeys.agents(spaceId ?? ''),
    enabled: Boolean(spaceId),
    queryFn: ({ signal }) => spaceApi.agents(spaceId!, signal),
  });

export const useUsableAgents = () =>
  useQuery({
    queryKey: spaceKeys.usableAgents,
    queryFn: () => agentApi.listUsable(),
  });

export const useUserDirectory = (keyword: string) => {
  const q = keyword.trim();
  return useQuery({
    queryKey: spaceKeys.userDirectory(q),
    enabled: q.length >= 1,
    queryFn: ({ signal }) => spaceApi.searchUsers(q, 20, signal),
    staleTime: 15_000,
  });
};

export function useSpaceCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refreshList: () => client.invalidateQueries({ queryKey: spaceKeys.all }),
      refreshSpace: (spaceId: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: spaceKeys.detail(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.messages(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.sessionsRoot(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.runs(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.files(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.automations(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.members(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.agents(spaceId) }),
        ]),
      refreshMessages: (spaceId: string) =>
        client.invalidateQueries({ queryKey: spaceKeys.messages(spaceId) }),
      refreshSessions: (spaceId: string) =>
        client.invalidateQueries({ queryKey: spaceKeys.sessionsRoot(spaceId) }),
      refreshRuns: (spaceId: string) =>
        client.invalidateQueries({ queryKey: spaceKeys.runs(spaceId) }),
      refreshFiles: (spaceId: string) =>
        client.invalidateQueries({ queryKey: spaceKeys.files(spaceId) }),
      refreshAutomations: (spaceId: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: spaceKeys.automations(spaceId) }),
          client.invalidateQueries({ queryKey: ['automations'] }),
        ]),
      refreshAutomationDetail: (spaceId: string, automationId: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: spaceKeys.automationDetail(spaceId, automationId) }),
          client.invalidateQueries({ queryKey: spaceKeys.automations(spaceId) }),
          client.invalidateQueries({ queryKey: ['automations'] }),
        ]),
      refreshAutomationDispatches: (spaceId: string, automationId: string) =>
        client.invalidateQueries({
          queryKey: spaceKeys.automationDispatches(spaceId, automationId),
        }),
      refreshMembers: (spaceId: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: spaceKeys.members(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.agents(spaceId) }),
          client.invalidateQueries({ queryKey: spaceKeys.detail(spaceId) }),
        ]),
    }),
    [client],
  );
}
