import { uploadArtifactsDirect, type BatchArtifactUploadOptions } from './chat';
import { ifMatch, request } from './client';
import type { components } from './schema.generated';

export type Project = components['schemas']['ProjectOut'];
export type ProjectCreateInput = components['schemas']['ProjectCreateIn'];
export type ProjectUpdateInput = components['schemas']['ProjectUpdateIn'];
export type ProjectDeleteInput = components['schemas']['ProjectDeleteIn'];
export type ProjectPage = components['schemas']['ProjectPageOut'];
export type ProjectFile = components['schemas']['ProjectFileOut'];
export type ProjectFileBindInput = components['schemas']['ProjectFileBindIn'];
export type WorkspaceFileSourceType = components['schemas']['WorkspaceFileSource'];

export interface ProjectListParams {
  archived?: boolean;
  pinned?: boolean;
  q?: string;
  page?: number;
  page_size?: number;
}

function buildQuery(entries: Record<string, string | number | boolean | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  return qs ? `?${qs}` : '';
}

const projectPath = (projectId = '') =>
  `/projects${projectId ? `/${encodeURIComponent(projectId)}` : ''}`;

export const projectApi = {
  list: (params: ProjectListParams = {}) =>
    request<ProjectPage>(
      `/projects${buildQuery({
        archived: params.archived,
        pinned: params.pinned,
        q: params.q?.trim() || undefined,
        page: params.page ?? 1,
        page_size: params.page_size ?? 50,
      })}`,
    ),

  get: (projectId: string) => request<Project>(projectPath(projectId)),

  create: (body: ProjectCreateInput) =>
    request<Project>('/projects', { method: 'POST', json: body }),

  update: (target: Pick<Project, 'id' | 'version'>, body: ProjectUpdateInput) =>
    request<Project>(`${projectPath(target.id)}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  remove: (target: Pick<Project, 'id' | 'version'>, deleteSessions = false) =>
    request<void>(`${projectPath(target.id)}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: { delete_sessions: deleteSessions } satisfies ProjectDeleteInput,
    }),

  files: (projectId: string) => request<ProjectFile[]>(`${projectPath(projectId)}/files`),

  fileVersions: (projectId: string, fileId: string, signal?: AbortSignal) =>
    request<ProjectFile[]>(
      `${projectPath(projectId)}/files/${encodeURIComponent(fileId)}/versions`,
      { signal },
    ),

  bindFiles: (projectId: string, body: ProjectFileBindInput, signal?: AbortSignal) =>
    request<ProjectFile[]>(`${projectPath(projectId)}/files`, {
      method: 'POST',
      json: body,
      signal,
    }),

  uploadFiles: async (
    projectId: string,
    files: File[],
    note?: string,
    options?: BatchArtifactUploadOptions,
  ): Promise<ProjectFile[]> => {
    if (files.length === 0) return [];
    const artifacts = await uploadArtifactsDirect(files, options);
    const trimmedNote = note?.trim();
    return projectApi.bindFiles(
      projectId,
      {
        artifact_ids: artifacts.map((item) => item.id),
        ...(trimmedNote ? { note: trimmedNote } : {}),
      },
      options?.signal,
    );
  },

  deleteFile: (projectId: string, fileId: string) =>
    request<void>(`${projectPath(projectId)}/files/${encodeURIComponent(fileId)}/delete`, {
      method: 'POST',
    }),
};
