import { randomUuid } from '@/utils/id';
import { ifMatch, request } from './client';
import type { components } from './schema.generated';

export type MemoryScopeKind = components['schemas']['MemoryScopeKind'];
export type MemoryScopeTarget = components['schemas']['MemoryScopeTargetIn'];
export type MemoryScope = components['schemas']['MemoryScopeOut'];
export type MemoryKind = components['schemas']['MemoryKind'];
export type MemoryItemState = components['schemas']['MemoryItemState'];
export type MemoryItemOrigin = components['schemas']['MemoryItemOrigin'];
export type MemoryLearningMode = components['schemas']['MemoryLearningMode'];
export type ProjectMemoryMode = components['schemas']['ProjectMemoryMode'];
export type MemoryReviewDecision = components['schemas']['MemoryReviewDecision'];
export type MemoryEvidence = components['schemas']['MemoryEvidenceOut'];
export type MemoryItem = components['schemas']['MemoryItemOut'];
export type MemoryItemPage = components['schemas']['MemoryItemPageOut'];
export type MemoryReviseInput = components['schemas']['MemoryReviseIn'];
export type MemoryForgetInput = components['schemas']['MemoryForgetIn'];
export type MemoryReviewInput = components['schemas']['MemoryReviewIn'];
export type MemorySettings = components['schemas']['MemorySettingsOut'];
export type MemorySettingsUpdateInput = components['schemas']['MemorySettingsUpdateIn'];
export type MemoryRecallItem = components['schemas']['MemoryRecallItemOut'];
export type MemorySearchResult = components['schemas']['MemorySearchOut'];
export type MemoryKindCounts = components['schemas']['MemoryKindCountsOut'];
export type MemoryScopeOverviewItem = components['schemas']['MemoryScopeOverviewItemOut'];
export type MemoryOverview = components['schemas']['MemoryOverviewOut'];

export type MemoryCreateInput = Omit<components['schemas']['MemoryCreateIn'], 'pinned'> & {
  pinned?: boolean;
};

export interface MemoryScopeQuery {
  scope_kind: MemoryScopeKind;
  agent_id?: number | null;
  project_id?: string | null;
  space_id?: string | null;
}

export interface MemoryListParams extends MemoryScopeQuery {
  state?: MemoryItemState;
  kind?: MemoryKind;
  q?: string;
  page?: number;
  page_size?: number;
}

export interface MemorySearchParams extends MemoryScopeQuery {
  q: string;
  context_window?: number;
}

function buildQuery(entries: Record<string, string | number | boolean | null | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== null && value !== '') {
      params.set(key, String(value));
    }
  }
  const qs = params.toString();
  return qs ? `?${qs}` : '';
}

function normalizeScopeQuery(target: MemoryScopeTarget | MemoryScopeQuery): MemoryScopeQuery {
  return {
    scope_kind: 'scope_kind' in target ? target.scope_kind : target.kind,
    agent_id: target.agent_id ?? undefined,
    project_id: target.project_id ?? undefined,
    space_id: target.space_id ?? undefined,
  };
}

export const memoryApi = {
  overview: () => request<MemoryOverview>('/memories/overview'),

  list: (params: MemoryListParams) =>
    request<MemoryItemPage>(
      `/memories${buildQuery({
        scope_kind: params.scope_kind,
        agent_id: params.agent_id,
        project_id: params.project_id,
        space_id: params.space_id,
        state: params.state,
        kind: params.kind,
        q: params.q?.trim() || undefined,
        page: params.page ?? 1,
        page_size: params.page_size ?? 50,
      })}`,
    ),

  search: (params: MemorySearchParams) =>
    request<MemorySearchResult>(
      `/memories/search${buildQuery({
        scope_kind: params.scope_kind,
        agent_id: params.agent_id,
        project_id: params.project_id,
        space_id: params.space_id,
        q: params.q.trim(),
        context_window: params.context_window,
      })}`,
    ),

  get: (itemId: number) => request<MemoryItem>(`/memories/${itemId}`),

  getSettings: (target: MemoryScopeTarget | MemoryScopeQuery) => {
    const query = normalizeScopeQuery(target);
    return request<MemorySettings>(
      `/memories/settings${buildQuery({
        scope_kind: query.scope_kind,
        agent_id: query.agent_id,
        project_id: query.project_id,
        space_id: query.space_id,
      })}`,
    );
  },

  updateSettings: (body: MemorySettingsUpdateInput) =>
    request<MemorySettings>('/memories/settings', { method: 'POST', json: body }),

  create: (body: MemoryCreateInput) =>
    request<MemoryItem>('/memories', {
      method: 'POST',
      json: {
        ...body,
        pinned: body.pinned ?? false,
        operation_key: body.operation_key ?? randomUuid(),
      },
    }),

  revise: (itemId: number, revision: number, body: MemoryReviseInput) =>
    request<MemoryItem>(`/memories/${itemId}/revise`, {
      method: 'POST',
      headers: ifMatch(revision),
      json: body,
    }),

  forget: (itemId: number, revision: number, note?: string) =>
    request<MemoryItem>(`/memories/${itemId}/forget`, {
      method: 'POST',
      headers: ifMatch(revision),
      json: note?.trim() ? ({ note: note.trim() } satisfies MemoryForgetInput) : {},
    }),

  review: (itemId: number, revision: number, body: MemoryReviewInput) =>
    request<MemoryItem>(`/memories/${itemId}/review`, {
      method: 'POST',
      headers: ifMatch(revision),
      json: body,
    }),
};
