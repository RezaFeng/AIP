import type {
  Automation,
  AutomationApprovalPolicy,
  AutomationCreateInput,
  AutomationCreateResult,
  AutomationDispatch,
  AutomationDispatchState,
  AutomationTriggerType,
  AutomationUpdateInput,
  WebhookSecretRotateResult,
} from './automations';
import {
  uploadArtifactsDirect,
  type BatchArtifactUploadOptions,
  type BlackboardSnapshot,
} from './chat';
import { ApiError, authorizedFetch, idempotencyKey, ifMatch, request, type Page } from './client';
import type { components } from './schema.generated';
import { parseSseStream } from './sse';

export type Space = components['schemas']['SpaceOut'];
type SpaceCreateInput = components['schemas']['SpaceCreateIn'];
type SpaceUpdateInput = components['schemas']['SpaceUpdateIn'];
export type SpaceRole = components['schemas']['SpaceMemberRole'];
export type SpaceAccessTier = components['schemas']['ToolApprovalMode'];
export type SpaceDefaultAccessTier = Exclude<SpaceAccessTier, 'inherit'>;
export type SpaceAmbientAccessTier = components['schemas']['SpaceAmbientAccessTier'];
export type SpaceApprovalPolicy = components['schemas']['SpaceApprovalPolicy'];
export type SpaceDefaultApprovalPolicy = Exclude<SpaceApprovalPolicy, 'inherit'>;
export type SpaceAutoRespondMode = components['schemas']['SpaceAutoRespondMode'];
export type SpaceAutomationManagePolicy = components['schemas']['SpaceAutomationManagePolicy'];
export type SpaceFileSourceType = components['schemas']['SpaceFileSource'];
export type SpaceMember = components['schemas']['SpaceMemberOut'];
export type SpaceAgent = components['schemas']['SpaceAgentOut'];
export type SpaceAssistantConfigOut = components['schemas']['SpaceAssistantConfigOut'];
export type SpaceAssistantUpdateIn = components['schemas']['SpaceAssistantUpdateIn'];
type SpaceAgentAttachInput = components['schemas']['SpaceAgentAttachIn'];
type SpaceAgentUpdateInput = components['schemas']['SpaceAgentUpdateIn'];
type SpaceAgentThreadReset = components['schemas']['SpaceAgentThreadResetOut'];
export type SpaceSession = components['schemas']['SpaceSessionOut'];
export type SpaceMention = components['schemas']['SpaceMentionItemOut'];
export type SpaceMessage = components['schemas']['SpaceMessageOut'];
export type SpaceMessageCreateInput = components['schemas']['SpaceMessageCreateIn'];
type SpaceMessageCreateResult = components['schemas']['SpaceMessageCreateOut'];
export type SpaceMessagesPage = components['schemas']['SpaceMessagesPageOut'];
export type SpaceRunSummary = components['schemas']['SpaceRunSummaryOut'];
export type SpaceFile = components['schemas']['SpaceFileOut'];
type SpaceFilesAttachInput = components['schemas']['SpaceFilesAttachIn'];
export type UserDirectoryItem = components['schemas']['UserDirectoryItemOut'];
export type SpaceThinkingMode = components['schemas']['ModelThinkingMode'];

export type SpaceAutomation = Automation;
type SpaceAutomationCreateInput = AutomationCreateInput;
type SpaceAutomationCreateResult = AutomationCreateResult;
type SpaceAutomationUpdateInput = AutomationUpdateInput;
type SpaceAutomationDispatch = AutomationDispatch;
export type SpaceAutomationDispatchState = AutomationDispatchState;
export type SpaceAutomationApprovalPolicy = AutomationApprovalPolicy;
export type SpaceTriggerType = AutomationTriggerType;

type SpaceStreamEventType =
  | 'message.created'
  | 'message.withdrawn'
  | 'run.snapshot'
  | 'run.state'
  | 'run.interrupt'
  | 'file.updated'
  | 'automation.dispatch'
  | 'member.updated'
  | 'session.updated'
  | 'blackboard.updated'
  | 'space.deleted';

interface SpaceRunsParams {
  activeOnly?: boolean;
  agentId?: number;
  limit?: number;
}

interface SpaceFilesParams {
  sourceType?: SpaceFileSourceType;
  q?: string;
  limit?: number;
  offset?: number;
}

export interface SpaceStreamEvent {
  type: SpaceStreamEventType;
  id?: string;
  seq?: number;
  payload: Record<string, unknown>;
}

const STOP_STREAM_STATUSES = new Set([401, 403, 404, 405, 501]);
const KNOWN_STREAM_EVENTS = new Set<string>([
  'message.created',
  'message.withdrawn',
  'run.snapshot',
  'run.state',
  'run.interrupt',
  'file.updated',
  'automation.dispatch',
  'member.updated',
  'session.updated',
  'blackboard.updated',
  'space.deleted',
]);

const spacePath = (spaceId = '') => `/spaces${spaceId ? `/${encodeURIComponent(spaceId)}` : ''}`;

export const spaceApi = {
  searchUsers: (q: string, limit = 20, signal?: AbortSignal) =>
    request<UserDirectoryItem[]>(`/users/directory?q=${encodeURIComponent(q)}&limit=${limit}`, {
      signal,
    }),

  list: (archived = false, signal?: AbortSignal) =>
    request<Page<Space>>(`/spaces?archived=${archived}&page=1&page_size=100`, {
      signal,
    }).then((p) => p.items),

  get: (spaceId: string, signal?: AbortSignal) => request<Space>(spacePath(spaceId), { signal }),

  blackboard: (spaceId: string, signal?: AbortSignal) =>
    request<BlackboardSnapshot>(`${spacePath(spaceId)}/blackboard`, { signal }),

  create: (body: SpaceCreateInput) =>
    request<Space>('/spaces', {
      method: 'POST',
      json: body,
    }),

  update: (space: Pick<Space, 'id' | 'version'>, patch: SpaceUpdateInput) =>
    request<Space>(`${spacePath(space.id)}/update`, {
      method: 'POST',
      json: patch,
      headers: ifMatch(space.version),
    }),

  delete: (space: Pick<Space, 'id' | 'version'>) =>
    request<void>(`${spacePath(space.id)}/delete`, {
      method: 'POST',
      headers: ifMatch(space.version),
    }),

  markRead: (spaceId: string, lastReadSeq: number) =>
    request<{ space_id: string; last_read_seq: number }>(`${spacePath(spaceId)}/read`, {
      method: 'POST',
      json: { last_read_seq: lastReadSeq },
    }),

  messages: (
    spaceId: string,
    params?: { before_seq?: number; after_seq?: number; around_seq?: number; limit?: number },
    signal?: AbortSignal,
  ) => {
    const query = new URLSearchParams({ limit: String(params?.limit ?? 50) });
    if (params?.before_seq !== undefined) query.set('before_seq', String(params.before_seq));
    if (params?.after_seq !== undefined) query.set('after_seq', String(params.after_seq));
    if (params?.around_seq !== undefined) query.set('around_seq', String(params.around_seq));
    return request<SpaceMessagesPage>(`${spacePath(spaceId)}/messages?${query}`, { signal });
  },

  sendMessage: (spaceId: string, body: SpaceMessageCreateInput, idemKey?: string) =>
    request<SpaceMessageCreateResult>(`${spacePath(spaceId)}/messages`, {
      method: 'POST',
      json: body,
      headers: idempotencyKey(idemKey),
    }),

  withdrawMessage: (spaceId: string, messageId: string) =>
    request<SpaceMessage>(
      `${spacePath(spaceId)}/messages/${encodeURIComponent(messageId)}/withdraw`,
      { method: 'POST' },
    ),

  sessions: (
    spaceId: string,
    params?: { agentId?: number; includeArchived?: boolean; limit?: number },
    signal?: AbortSignal,
  ) => {
    const query = new URLSearchParams({
      include_archived: String(params?.includeArchived ?? false),
      limit: String(params?.limit ?? 100),
    });
    if (params?.agentId !== undefined) query.set('agent_id', String(params.agentId));
    return request<SpaceSession[]>(`${spacePath(spaceId)}/sessions?${query}`, { signal });
  },

  runs: (spaceId: string, params: SpaceRunsParams = {}, signal?: AbortSignal) => {
    const query = new URLSearchParams({
      active_only: String(params.activeOnly ?? false),
      limit: String(params.limit ?? 100),
    });
    if (params.agentId !== undefined) query.set('agent_id', String(params.agentId));
    return request<SpaceRunSummary[]>(`${spacePath(spaceId)}/runs?${query}`, { signal });
  },

  files: (spaceId: string, params?: SpaceFilesParams, signal?: AbortSignal) => {
    const query = new URLSearchParams();
    if (params?.sourceType) query.set('source_type', params.sourceType);
    if (params?.q?.trim()) query.set('q', params.q.trim());
    if (params?.limit !== undefined) query.set('limit', String(params.limit));
    if (params?.offset !== undefined) query.set('offset', String(params.offset));
    const qs = query.toString();
    return request<SpaceFile[]>(`${spacePath(spaceId)}/files${qs ? `?${qs}` : ''}`, { signal });
  },

  fileVersions: (spaceId: string, fileId: string, signal?: AbortSignal) =>
    request<SpaceFile[]>(`${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/versions`, {
      signal,
    }),

  attachFiles: (spaceId: string, body: SpaceFilesAttachInput, signal?: AbortSignal) =>
    request<SpaceFile[]>(`${spacePath(spaceId)}/files`, {
      method: 'POST',
      json: body,
      signal,
    }),

  uploadFiles: async (
    spaceId: string,
    files: File[],
    options?: BatchArtifactUploadOptions,
  ): Promise<SpaceFile[]> => {
    if (files.length === 0) return [];
    const artifacts = await uploadArtifactsDirect(files, options);
    return spaceApi.attachFiles(
      spaceId,
      { artifact_ids: artifacts.map((item) => item.id) },
      options?.signal,
    );
  },

  deleteFile: (spaceId: string, fileId: string) =>
    request<void>(`${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/delete`, {
      method: 'POST',
    }),

  automations: (spaceId: string, signal?: AbortSignal) =>
    request<Page<SpaceAutomation>>(`${spacePath(spaceId)}/automations?page=1&page_size=100`, {
      signal,
    }).then((p) => p.items),

  getAutomation: (spaceId: string, automationId: string, signal?: AbortSignal) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}`,
      { signal },
    ),

  createAutomation: (spaceId: string, body: SpaceAutomationCreateInput) =>
    request<SpaceAutomationCreateResult>(`${spacePath(spaceId)}/automations`, {
      method: 'POST',
      json: body,
    }),

  updateAutomation: (
    spaceId: string,
    target: Pick<SpaceAutomation, 'id' | 'version'>,
    body: SpaceAutomationUpdateInput,
  ) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/update`,
      {
        method: 'POST',
        headers: ifMatch(target.version),
        json: body,
      },
    ),

  pauseAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/pause`,
      { method: 'POST', headers: ifMatch(target.version) },
    ),

  resumeAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/resume`,
      { method: 'POST', headers: ifMatch(target.version) },
    ),

  deleteAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    request<void>(`${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  cancelAutomationRun: (spaceId: string, automationId: string) =>
    request<void>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/cancel-run`,
      { method: 'POST' },
    ),

  triggerAutomation: (spaceId: string, automationId: string) =>
    request<SpaceAutomationDispatch>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/trigger`,
      { method: 'POST', headers: idempotencyKey() },
    ),

  rotateAutomationWebhookSecret: (
    spaceId: string,
    target: Pick<SpaceAutomation, 'id' | 'version'>,
  ) =>
    request<WebhookSecretRotateResult>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/webhook/rotate-secret`,
      { method: 'POST', headers: ifMatch(target.version) },
    ),

  automationDispatches: (spaceId: string, automationId: string, signal?: AbortSignal) =>
    request<Page<SpaceAutomationDispatch>>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/dispatches?page=1&page_size=50`,
      { signal },
    ).then((p) => p.items),

  revokeStandingGrant: (
    spaceId: string,
    automationId: string,
    grantsVersion: number,
    toolId?: number | null,
  ) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/standing-grants/revoke`,
      {
        method: 'POST',
        headers: ifMatch(grantsVersion),
        json: { tool_id: toolId ?? null },
      },
    ),

  members: (spaceId: string, signal?: AbortSignal) =>
    request<SpaceMember[]>(`${spacePath(spaceId)}/members`, { signal }),

  addMembers: (spaceId: string, userIds: number[], role: 'admin' | 'member' = 'member') =>
    request<SpaceMember[]>(`${spacePath(spaceId)}/members`, {
      method: 'POST',
      json: { user_ids: userIds, role },
    }),

  updateMemberRole: (spaceId: string, userId: number, role: SpaceRole) =>
    request<SpaceMember>(`${spacePath(spaceId)}/members/${userId}/update`, {
      method: 'POST',
      json: { role },
    }),

  removeMember: (spaceId: string, userId: number) =>
    request<void>(`${spacePath(spaceId)}/members/${userId}/remove`, { method: 'POST' }),

  agents: (spaceId: string, signal?: AbortSignal) =>
    request<SpaceAgent[]>(`${spacePath(spaceId)}/agents`, { signal }),

  getSpaceAssistantConfig: (spaceId: string, signal?: AbortSignal) =>
    request<SpaceAssistantConfigOut>(`${spacePath(spaceId)}/assistant`, { signal }),

  updateSpaceAssistantConfig: (spaceId: string, version: number, patch: SpaceAssistantUpdateIn) =>
    request<SpaceAssistantConfigOut>(`${spacePath(spaceId)}/assistant/update`, {
      method: 'POST',
      headers: ifMatch(version),
      json: patch,
    }),

  addAgent: (spaceId: string, body: SpaceAgentAttachInput) =>
    request<SpaceAgent>(`${spacePath(spaceId)}/agents`, { method: 'POST', json: body }),

  updateAgent: (spaceId: string, agentId: number, patch: SpaceAgentUpdateInput) =>
    request<SpaceAgent>(`${spacePath(spaceId)}/agents/${agentId}/update`, {
      method: 'POST',
      json: patch,
    }),

  removeAgent: (spaceId: string, agentId: number) =>
    request<void>(`${spacePath(spaceId)}/agents/${agentId}/remove`, { method: 'POST' }),

  resetAgentThread: (spaceId: string, agentId: number) =>
    request<SpaceAgentThreadReset>(`${spacePath(spaceId)}/agents/${agentId}/reset-thread`, {
      method: 'POST',
    }),

  async *observeEvents(
    spaceId: string,
    afterSeq: number,
    signal: AbortSignal,
  ): AsyncGenerator<SpaceStreamEvent> {
    const response = await authorizedFetch(`${spacePath(spaceId)}/events?after_seq=${afterSeq}`, {
      headers: { Accept: 'text/event-stream' },
      signal,
    });
    if (STOP_STREAM_STATUSES.has(response.status)) {
      throw new ApiError('事件流不可用', response.status, 'STREAM_STOP');
    }
    if (!response.ok || !response.body) {
      throw new ApiError('事件流连接失败', response.status);
    }
    for await (const msg of parseSseStream(response.body)) {
      if (!msg.data) continue;
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(msg.data) as Record<string, unknown>;
      } catch {
        continue;
      }
      const rawType = msg.event || (typeof parsed.type === 'string' ? parsed.type : '');
      if (!KNOWN_STREAM_EVENTS.has(rawType)) continue;
      let seq: number | undefined;
      if (typeof parsed.seq === 'number') {
        seq = parsed.seq;
      } else if (msg.id) {
        const tail = msg.id.slice(msg.id.lastIndexOf(':') + 1);
        const num = Number(tail);
        if (Number.isFinite(num) && num > 0) seq = num;
      }
      yield {
        type: rawType as SpaceStreamEventType,
        id: msg.id,
        seq,
        payload: parsed,
      };
    }
  },
};
