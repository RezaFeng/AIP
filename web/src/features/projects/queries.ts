import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { sessionApi } from '@/api/chat';
import { projectApi } from '@/api/projects';
import { catalogKeys } from '@/hooks/useCatalogQueries';

export const projectKeys = {
  all: ['projects'] as const,
  lists: () => [...projectKeys.all, 'list'] as const,
  list: (archived: boolean) => [...projectKeys.lists(), archived] as const,
  details: () => [...projectKeys.all, 'detail'] as const,
  detail: (id: string) => [...projectKeys.details(), id] as const,
  files: (id: string) => [...projectKeys.all, 'files', id] as const,
  fileVersions: (projectId: string, fileId: string) =>
    [...projectKeys.all, 'file-versions', projectId, fileId] as const,
  sessionsAll: () => [...projectKeys.all, 'sessions'] as const,
  sessions: (projectId: string, archived: boolean) =>
    [...projectKeys.sessionsAll(), projectId, archived] as const,
};

export function useProjects(archived = false, enabled = true) {
  return useQuery({
    queryKey: projectKeys.list(archived),
    enabled,
    queryFn: () => projectApi.list({ archived, page_size: 100 }).then((p) => p.items),
    staleTime: 30_000,
  });
}

export function useProject(projectId: string | undefined, enabled = true) {
  return useQuery({
    queryKey: projectKeys.detail(projectId ?? ''),
    enabled: Boolean(projectId) && enabled,
    queryFn: () => projectApi.get(projectId!),
  });
}

export function useProjectFiles(projectId: string | undefined, enabled = true) {
  return useQuery({
    queryKey: projectKeys.files(projectId ?? ''),
    enabled: Boolean(projectId) && enabled,
    queryFn: () => projectApi.files(projectId!),
  });
}

export function useProjectFileVersions(
  projectId: string | undefined,
  fileId: string | undefined,
  enabled = true,
) {
  return useQuery({
    queryKey: projectKeys.fileVersions(projectId ?? '', fileId ?? ''),
    enabled: Boolean(projectId && fileId) && enabled,
    queryFn: ({ signal }) => projectApi.fileVersions(projectId!, fileId!, signal),
  });
}

export function useProjectSessions(
  projectId: string | undefined,
  archived = false,
  enabled = true,
) {
  return useQuery({
    queryKey: projectKeys.sessions(projectId ?? '', archived),
    enabled: Boolean(projectId) && enabled,
    queryFn: () =>
      sessionApi
        .list({ archived, projectId: projectId! })
        .then((items) => [...items].sort((a, b) => b.updated_at.localeCompare(a.updated_at))),
  });
}

export function useProjectCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refreshProjects: () => client.invalidateQueries({ queryKey: projectKeys.lists() }),
      refreshProject: (id: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: projectKeys.detail(id) }),
          client.invalidateQueries({ queryKey: projectKeys.lists() }),
        ]),
      refreshProjectFiles: (id: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: projectKeys.files(id) }),
          client.invalidateQueries({ queryKey: [...projectKeys.all, 'file-versions', id] }),
          client.invalidateQueries({ queryKey: projectKeys.detail(id) }),
          client.invalidateQueries({ queryKey: projectKeys.lists() }),
        ]),
      refreshAll: () =>
        Promise.all([
          client.invalidateQueries({ queryKey: projectKeys.all }),
          client.invalidateQueries({ queryKey: catalogKeys.allConversations }),
        ]),
    }),
    [client],
  );
}
