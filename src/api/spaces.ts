import type {
  Automation,
  AutomationApprovalPolicy,
  AutomationCreateInput,
  AutomationCreateResult,
  AutomationDispatch,
  AutomationDispatchState,
  AutomationStandingGrantTool,
  AutomationState,
  AutomationTriggerType,
  AutomationUpdateInput,
  WebhookSecretRotateResult,
} from './automations';
import { ApiError, authorizedFetch, idempotencyKey, ifMatch, request, type Page } from './client';
import type { components } from './schema.generated';
import { parseSseStream } from './sse';

export type Space = components['schemas']['SpaceOut'];
/** 兼容未迁至 y-point fdbca818 Collab Space v2 契约的既有群聊前端类型（后续迁移时清理）。 */
export type SpaceCredentialMode = 'trigger_user' | 'shared_delegated';
export type SpaceVisibility = 'space_public' | 'private_to_trigger';
export type SpaceCreateInput = Omit<
  components['schemas']['SpaceCreateIn'],
  'auto_respond_mode' | 'router_prompt'
> &
  Partial<Pick<components['schemas']['SpaceCreateIn'], 'auto_respond_mode' | 'router_prompt'>> & {
    agents?: SpaceAgentAttachInput[];
  };
export type SpaceUpdateInput = components['schemas']['SpaceUpdateIn'];
export type SpaceRole = components['schemas']['SpaceMemberRole'];
export type SpaceAccessTier = components['schemas']['SpaceAgentAccessTier'];
export type SpaceApprovalPolicy = components['schemas']['SpaceApprovalPolicy'];
export type SpaceAutomationManagePolicy = components['schemas']['SpaceAutomationManagePolicy'];
export type SpaceFileSourceType = components['schemas']['SpaceFileSource'];
export type SpaceMember = components['schemas']['SpaceMemberOut'];
export type SpaceMemberAddInput = components['schemas']['SpaceMemberAddIn'];
export type SpaceAgent = Omit<components['schemas']['SpaceAgentOut'], 'agent_id'> & {
  agent_id: number;
  is_space_leader?: boolean;
  credential_mode?: SpaceCredentialMode;
  primary_thread_id?: string | null;
};
export type SpaceAgentAttachInput = components['schemas']['SpaceAgentAttachIn'] & {
  credential_mode?: SpaceCredentialMode;
};
export type SpaceAgentUpdateInput = components['schemas']['SpaceAgentUpdateIn'] & {
  credential_mode?: SpaceCredentialMode | null;
};
export type SpaceAgentThreadReset = components['schemas']['SpaceAgentThreadResetOut'];
export type SpaceMention = components['schemas']['SpaceMentionItemOut'];
export type SpaceMessage = components['schemas']['SpaceMessageOut'] & {
  visibility?: SpaceVisibility;
  visible_to_user_id?: number | null;
};
export type SpaceMessageCreateInput = Omit<
  components['schemas']['SpaceMessageCreateIn'],
  'mention_space_assistant'
> & {
  mention_space_assistant?: boolean;
};
export type SpaceMessageCreateResult = components['schemas']['SpaceMessageCreateOut'];
export type SpaceMessagesPage = components['schemas']['SpaceMessagesPageOut'];
export type SpaceRunSummary = components['schemas']['SpaceRunSummaryOut'] & {
  is_space_leader?: boolean;
  visibility?: SpaceVisibility;
};
export type SpaceFile = components['schemas']['SpaceFileOut'] & {
  visibility?: SpaceVisibility;
  visible_to_user_id?: number | null;
};
export type UserDirectoryItem = components['schemas']['UserDirectoryItemOut'];

export type SpaceAutomation = Automation;
export type SpaceAutomationCreateInput = AutomationCreateInput;
export type SpaceAutomationCreateResult = AutomationCreateResult;
export type SpaceAutomationUpdateInput = AutomationUpdateInput;
export type SpaceAutomationDispatch = AutomationDispatch;
export type SpaceAutomationDispatchState = AutomationDispatchState;
export type SpaceAutomationApprovalPolicy = AutomationApprovalPolicy;
export type SpaceAutomationState = AutomationState;
export type SpaceTriggerType = AutomationTriggerType;
export type SpaceStandingGrantTool = AutomationStandingGrantTool;

export type SpaceStreamEventType =
  | 'message.created'
  | 'message.withdrawn'
  | 'message.published'
  | 'run.snapshot'
  | 'run.state'
  | 'run.interrupt'
  | 'file.updated'
  | 'automation.dispatch'
  | 'member.updated';

export interface SpaceRunsParams {
  activeOnly?: boolean;
  agentId?: number;
  limit?: number;
}

export interface SpaceStreamEvent {
  type: SpaceStreamEventType;
  id?: string;
  seq?: number;
  payload: Record<string, unknown>;
}

const NOT_IMPLEMENTED_STATUSES = new Set([404, 405, 501]);
const STOP_STREAM_STATUSES = new Set([401, 403, 404, 405, 501]);
const KNOWN_STREAM_EVENTS = new Set<string>([
  'message.created',
  'message.withdrawn',
  'message.published',
  'run.snapshot',
  'run.state',
  'run.interrupt',
  'file.updated',
  'automation.dispatch',
  'member.updated',
]);

function isNotImplemented(error: unknown): error is ApiError {
  return error instanceof ApiError && NOT_IMPLEMENTED_STATUSES.has(error.status);
}

async function readOrEmpty<T>(task: () => Promise<T>, empty: T): Promise<T> {
  try {
    return await task();
  } catch (error) {
    if (isNotImplemented(error)) return empty;
    throw error;
  }
}

async function writeOrNotify<T>(task: () => Promise<T>): Promise<T> {
  try {
    return await task();
  } catch (error) {
    if (isNotImplemented(error)) {
      throw new ApiError('协作群后端接口暂未开放', error.status, 'NOT_IMPLEMENTED');
    }
    throw error;
  }
}

const spacePath = (spaceId = '') => `/spaces${spaceId ? `/${encodeURIComponent(spaceId)}` : ''}`;

export const spaceApi = {
  searchUsers: (q: string, limit = 20, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<UserDirectoryItem[]>(`/users/directory?q=${encodeURIComponent(q)}&limit=${limit}`, {
          signal,
        }),
      [],
    ),

  list: (archived = false, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<Page<Space>>(`/spaces?archived=${archived}&page=1&page_size=100`, {
          signal,
        }).then((p) => p.items),
      [],
    ),

  get: (spaceId: string, signal?: AbortSignal) => request<Space>(spacePath(spaceId), { signal }),

  create: (body: SpaceCreateInput) =>
    writeOrNotify(() =>
      request<Space>('/spaces', {
        method: 'POST',
        json: body,
      }),
    ),

  update: (space: Pick<Space, 'id' | 'version'>, patch: SpaceUpdateInput) =>
    writeOrNotify(() =>
      request<Space>(`${spacePath(space.id)}/update`, {
        method: 'POST',
        json: patch,
        headers: ifMatch(space.version),
      }),
    ),

  delete: (space: Pick<Space, 'id' | 'version'>) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(space.id)}/delete`, {
        method: 'POST',
        headers: ifMatch(space.version),
      }),
    ),

  markRead: (spaceId: string, lastReadSeq: number) =>
    readOrEmpty(
      () =>
        request<{ space_id: string; last_read_seq: number }>(`${spacePath(spaceId)}/read`, {
          method: 'POST',
          json: { last_read_seq: lastReadSeq },
        }),
      undefined,
    ),

  messages: (
    spaceId: string,
    params?: { before_seq?: number; after_seq?: number; limit?: number },
    signal?: AbortSignal,
  ) => {
    const query = new URLSearchParams({ limit: String(params?.limit ?? 100) });
    if (params?.before_seq !== undefined) query.set('before_seq', String(params.before_seq));
    if (params?.after_seq !== undefined) query.set('after_seq', String(params.after_seq));
    return readOrEmpty(
      () => request<SpaceMessagesPage>(`${spacePath(spaceId)}/messages?${query}`, { signal }),
      { items: [], has_more: false, next_cursor: null },
    );
  },

  sendMessage: (spaceId: string, body: SpaceMessageCreateInput) =>
    writeOrNotify(() =>
      request<SpaceMessageCreateResult>(`${spacePath(spaceId)}/messages`, {
        method: 'POST',
        json: body,
        headers: idempotencyKey(),
      }),
    ),

  withdrawMessage: (spaceId: string, messageId: string) =>
    writeOrNotify(() =>
      request<SpaceMessage>(
        `${spacePath(spaceId)}/messages/${encodeURIComponent(messageId)}/withdraw`,
        { method: 'POST' },
      ),
    ),

  publishMessage: (spaceId: string, messageId: string, includeFiles = true) =>
    writeOrNotify(() =>
      request<SpaceMessage>(
        `${spacePath(spaceId)}/messages/${encodeURIComponent(messageId)}/publish`,
        { method: 'POST', json: { include_files: includeFiles } },
      ),
    ),

  runs: (spaceId: string, params: SpaceRunsParams | boolean = {}, signal?: AbortSignal) => {
    const opts: SpaceRunsParams = typeof params === 'boolean' ? { activeOnly: params } : params;
    const query = new URLSearchParams({
      active_only: String(opts.activeOnly ?? false),
      limit: String(opts.limit ?? 100),
    });
    if (opts.agentId !== undefined) query.set('agent_id', String(opts.agentId));
    return readOrEmpty(
      () => request<SpaceRunSummary[]>(`${spacePath(spaceId)}/runs?${query}`, { signal }),
      [],
    );
  },

  files: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceFile[]>(`${spacePath(spaceId)}/files`, { signal }), []),

  fileVersions: (spaceId: string, fileId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<SpaceFile[]>(`${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/versions`, {
          signal,
        }),
      [],
    ),

  uploadFiles: (spaceId: string, files: File[]) =>
    writeOrNotify(() => {
      const form = new FormData();
      files.forEach((file) => form.append('files', file));
      return request<SpaceFile[]>(`${spacePath(spaceId)}/files/upload`, {
        method: 'POST',
        body: form,
      });
    }),

  deleteFile: (spaceId: string, fileId: string) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/delete`, {
        method: 'POST',
      }),
    ),

  publishFile: (spaceId: string, fileId: string) =>
    writeOrNotify(() =>
      request<SpaceFile>(`${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/publish`, {
        method: 'POST',
      }),
    ),

  automations: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<Page<SpaceAutomation>>(`${spacePath(spaceId)}/automations?page=1&page_size=100`, {
          signal,
        }).then((p) => p.items),
      [],
    ),

  getAutomation: (spaceId: string, automationId: string, signal?: AbortSignal) =>
    request<SpaceAutomation>(
      `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}`,
      { signal },
    ),

  createAutomation: (spaceId: string, body: SpaceAutomationCreateInput) =>
    writeOrNotify(() =>
      request<SpaceAutomationCreateResult>(`${spacePath(spaceId)}/automations`, {
        method: 'POST',
        json: body,
      }),
    ),

  updateAutomation: (
    spaceId: string,
    target: Pick<SpaceAutomation, 'id' | 'version'>,
    body: SpaceAutomationUpdateInput,
  ) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/update`,
        {
          method: 'POST',
          headers: ifMatch(target.version),
          json: body,
        },
      ),
    ),

  pauseAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/pause`,
        { method: 'POST', headers: ifMatch(target.version) },
      ),
    ),

  resumeAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/resume`,
        { method: 'POST', headers: ifMatch(target.version) },
      ),
    ),

  deleteAutomation: (spaceId: string, target: Pick<SpaceAutomation, 'id' | 'version'>) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/delete`, {
        method: 'POST',
        headers: ifMatch(target.version),
      }),
    ),

  cancelAutomationRun: (spaceId: string, automationId: string) =>
    writeOrNotify(() =>
      request<void>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/cancel-run`,
        { method: 'POST' },
      ),
    ),

  triggerAutomation: (spaceId: string, automationId: string) =>
    writeOrNotify(() =>
      request<SpaceAutomationDispatch>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/trigger`,
        { method: 'POST', headers: idempotencyKey() },
      ),
    ),

  rotateAutomationWebhookSecret: (
    spaceId: string,
    target: Pick<SpaceAutomation, 'id' | 'version'>,
  ) =>
    writeOrNotify(() =>
      request<WebhookSecretRotateResult>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(target.id)}/webhook/rotate-secret`,
        { method: 'POST', headers: ifMatch(target.version) },
      ),
    ),

  automationDispatches: (spaceId: string, automationId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<Page<SpaceAutomationDispatch>>(
          `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/dispatches?page=1&page_size=50`,
          { signal },
        ).then((p) => p.items),
      [],
    ),

  revokeStandingGrant: (
    spaceId: string,
    automationId: string,
    grantsVersion: number,
    toolId?: number | null,
  ) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/standing-grants/revoke`,
        {
          method: 'POST',
          headers: ifMatch(grantsVersion),
          json: { tool_id: toolId ?? null },
        },
      ),
    ),

  members: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceMember[]>(`${spacePath(spaceId)}/members`, { signal }), []),

  addMembers: (spaceId: string, userIds: number[], role: 'admin' | 'member' = 'member') =>
    writeOrNotify(() =>
      request<SpaceMember[]>(`${spacePath(spaceId)}/members`, {
        method: 'POST',
        json: { user_ids: userIds, role },
      }),
    ),

  updateMemberRole: (spaceId: string, userId: number, role: SpaceRole) =>
    writeOrNotify(() =>
      request<SpaceMember>(`${spacePath(spaceId)}/members/${userId}/update`, {
        method: 'POST',
        json: { role },
      }),
    ),

  removeMember: (spaceId: string, userId: number) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/members/${userId}/remove`, { method: 'POST' }),
    ),

  agents: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceAgent[]>(`${spacePath(spaceId)}/agents`, { signal }), []),

  addAgent: (spaceId: string, body: SpaceAgentAttachInput) =>
    writeOrNotify(() =>
      request<SpaceAgent>(`${spacePath(spaceId)}/agents`, { method: 'POST', json: body }),
    ),

  updateAgent: (spaceId: string, agentId: number, patch: SpaceAgentUpdateInput) =>
    writeOrNotify(() =>
      request<SpaceAgent>(`${spacePath(spaceId)}/agents/${agentId}/update`, {
        method: 'POST',
        json: patch,
      }),
    ),

  removeAgent: (spaceId: string, agentId: number) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/agents/${agentId}/remove`, { method: 'POST' }),
    ),

  resetAgentThread: (spaceId: string, agentId: number) =>
    writeOrNotify(() =>
      request<SpaceAgentThreadReset>(`${spacePath(spaceId)}/agents/${agentId}/reset-thread`, {
        method: 'POST',
      }),
    ),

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
