import type {
  ExecutionMode,
  FileRef,
  InterruptKind,
  RunState,
  TaskListSnapshot,
  WorkspaceMode,
} from './chat';
import {
  ApiError,
  authorizedFetch,
  idempotencyKey,
  ifMatch,
  request,
  type CursorPage,
  type Page,
} from './client';
import { parseSseStream } from './sse';

export type SpaceRole = 'owner' | 'admin' | 'member';
export type SpaceCredentialMode = 'trigger_user' | 'shared_delegated';
export type SpaceAccessTier = 'read_only' | 'controlled_write';
export type SpaceApprovalPolicy = 'trigger_user' | 'space_admin' | 'agent_owner';
export type SpaceAutomationManagePolicy = 'admins_only' | 'all_members';
export type SpaceVisibility = 'space_public' | 'private_to_trigger';
export type SpaceFileSourceType = 'user_upload' | 'agent_generated' | 'automation_generated';
export type SpaceTriggerType = 'once' | 'cron' | 'interval' | 'webhook';
export type SpaceAutomationState = 'active' | 'paused' | 'completed';
export type SpaceAutomationDispatchState =
  | 'dispatched'
  | 'running'
  | 'waiting_approval'
  | 'completed'
  | 'failed'
  | 'skipped'
  | 'missed'
  | 'cancelled';

export interface SpaceSummary {
  id: string;
  title: string;
  pinned?: boolean;
  archived: boolean;
  member_count: number;
  agent_count: number;
  unread_count: number;
  has_mention_me: boolean;
  pending_approval_count: number;
  active_run_count: number;
  failed_automation_count: number;
  last_message_preview?: string | null;
  last_message_at?: string | null;
  updated_at: string;
  created_at: string;
}

export interface SpaceDetail extends SpaceSummary {
  context_prompt: string;
  default_model_id: number | null;
  lead_agent_id: number | null;
  default_approval_policy: SpaceApprovalPolicy;
  automation_manage_policy: SpaceAutomationManagePolicy;
  my_role: SpaceRole;
  last_seq: number;
  version: number;
}

export interface SpaceMember {
  user_id: number;
  username: string;
  display_name: string;
  department?: string | null;
  role: SpaceRole;
  joined_at: string;
}

export interface SpaceAgent {
  agent_id: number;
  agent_name: string;
  description?: string | null;
  credential_mode: SpaceCredentialMode;
  delegated_by_user_id?: number | null;
  delegated_by_name?: string | null;
  access_tier: SpaceAccessTier;
  approval_policy: SpaceApprovalPolicy;
  workspace_mode: WorkspaceMode;
  connector_names?: string[];
  enabled: boolean;
  added_by_user_id: number;
  added_by_name?: string | null;
}

export interface SpaceMention {
  type: 'user' | 'agent';
  id: number;
  name: string;
}

export interface SpaceAutomationKpi {
  label: string;
  value: string;
  tone?: 'default' | 'success' | 'warning' | 'error';
}

export interface SpaceAutomationCard {
  automation_id: string;
  automation_name: string;
  dispatch_id: string;
  trigger_label: string;
  agent_name: string;
  dispatch_state: SpaceAutomationDispatchState;
  elapsed_ms?: number | null;
  summary?: string | null;
  kpis?: SpaceAutomationKpi[];
  deliverables?: FileRef[];
  responsible_name?: string | null;
  approval_interrupt_id?: string | null;
  approval_run_id?: string | null;
  approval_tool_label?: string | null;
  can_current_user_approve?: boolean;
  failure_count?: number;
  error_message?: string | null;
}

export interface SpaceMessageProcessSummary {
  run_id: string;
  state: RunState;
  elapsed_ms?: number | null;
  call_count?: number;
  execution_identity?: string | null;
  credential_mode?: SpaceCredentialMode;
}

export interface SpaceMessagePendingApproval {
  run_id: string;
  interrupt_id: string;
  summary: string;
  approver_label: string;
  can_current_user_approve: boolean;
}

export interface SpaceMessage {
  id: string;
  space_id: string;
  seq: number;
  sender_type: 'user' | 'agent' | 'system' | 'automation';
  sender_user_id?: number | null;
  sender_agent_id?: number | null;
  sender_name: string;
  sender_role?: SpaceRole | null;
  visibility: SpaceVisibility;
  visible_to_user_id?: number | null;
  content: string;
  mentions: SpaceMention[];
  reply_to_seq?: number | null;
  reply_to_author?: string | null;
  reply_to_time?: string | null;
  run_id?: string | null;
  attachments: FileRef[];
  artifacts: FileRef[];
  process_summary?: SpaceMessageProcessSummary | null;
  pending_approval?: SpaceMessagePendingApproval | null;
  automation_card?: SpaceAutomationCard | null;
  withdrawn_at?: string | null;
  created_at: string;
}

export interface SpaceRunSummary {
  run_id: string;
  space_id: string;
  title: string;
  agent_id: number | null;
  agent_name: string;
  triggered_by_user_id?: number | null;
  triggered_by_name?: string | null;
  trigger_source: 'user' | 'delegation' | 'automation';
  trigger_label?: string | null;
  workspace_mode: WorkspaceMode;
  execution_mode: ExecutionMode;
  credential_mode: SpaceCredentialMode;
  execution_identity?: string | null;
  state: RunState;
  interrupt_kind?: InterruptKind | null;
  can_current_user_approve: boolean;
  approver_label?: string | null;
  summary?: string | null;
  call_count: number;
  deliverable_count: number;
  elapsed_ms?: number | null;
  created_at: string;
  updated_at: string;
  finished_at?: string | null;
}

export interface SpaceRunSteering {
  id: string;
  sender_user_id: number;
  sender_name: string;
  content: string;
  created_at: string;
}

export interface SpaceRunDetail extends SpaceRunSummary {
  prompt_text: string;
  prompt_created_at?: string | null;
  answer?: string | null;
  steps: Array<{
    id: string;
    label: string;
    status: 'running' | 'succeeded' | 'failed';
    duration_ms?: number | null;
  }>;
  steerings: SpaceRunSteering[];
  artifacts: FileRef[];
  pending_interrupt?: {
    id: string;
    kind: 'tool_approval' | 'user_question';
    tool_name: string;
    resource_name?: string | null;
    preview?: Record<string, unknown> | null;
    identity_note?: string | null;
    approver_label: string;
    can_current_user_approve: boolean;
  } | null;
}

export interface SpaceFileItem {
  id: string;
  artifact_id: string;
  filename: string;
  media_type: string;
  byte_size: number;
  version_no: number;
  version_count: number;
  source_type: SpaceFileSourceType;
  visibility: SpaceVisibility;
  visible_to_user_id?: number | null;
  visible_to_name?: string | null;
  producer_name: string;
  source_label?: string | null;
  draft?: boolean;
  in_context?: boolean;
  run_id?: string | null;
  message_seq?: number | null;
  available: boolean;
  created_at: string;
  updated_at: string;
}

export interface SpaceFileVersion {
  id: string;
  artifact_id: string;
  version_no: number;
  byte_size: number;
  producer_name: string;
  change_summary?: string | null;
  run_id?: string | null;
  message_seq?: number | null;
  created_at: string;
}

export interface SpaceStandingGrant {
  id: string;
  tool_id: string;
  tool_label: string;
  granted_by_name: string;
  granted_at: string;
}

export interface SpaceAutomation {
  id: string;
  space_id: string;
  name: string;
  prompt: string;
  agent_id: number | null;
  agent_name: string;
  trigger_type: SpaceTriggerType;
  trigger_description: string;
  state: SpaceAutomationState;
  last_dispatch_state?: SpaceAutomationDispatchState | null;
  pause_reason?: string | null;
  consecutive_failures: number;
  next_run_at?: string | null;
  last_triggered_at?: string | null;
  approval_policy: 'wait_approval' | 'deny_unapproved' | 'auto_approve';
  standing_grants: SpaceStandingGrant[];
  summary?: string | null;
  version: number;
}

export interface SpaceAutomationDispatch {
  id: string;
  automation_id: string;
  dispatch_state: SpaceAutomationDispatchState;
  triggered_at: string;
  finished_at?: string | null;
  elapsed_ms?: number | null;
  result_summary?: string | null;
  reason_code?: string | null;
  error_message?: string | null;
  run_id?: string | null;
  broadcast_message_seq?: number | null;
  deliverable_filename?: string | null;
}

export interface SpaceTaskListSnapshot extends TaskListSnapshot {
  space_id?: string;
}

export interface SpaceStreamEvent {
  type:
    | 'message.created'
    | 'message.withdrawn'
    | 'run.state'
    | 'run.interrupt'
    | 'file.updated'
    | 'automation.dispatch'
    | 'member.updated';
  seq?: number;
  payload?: Record<string, unknown>;
}

export interface CreateSpaceInput {
  title: string;
  context_prompt?: string;
  default_model_id?: number | null;
  default_approval_policy: SpaceApprovalPolicy;
  automation_manage_policy: SpaceAutomationManagePolicy;
  member_user_ids: number[];
  agents: Array<{
    agent_id: number;
    credential_mode: SpaceCredentialMode;
    access_tier?: SpaceAccessTier;
    approval_policy?: SpaceApprovalPolicy;
  }>;
}

export interface SendSpaceMessageInput {
  content: string;
  mention_agent_ids?: number[];
  mention_user_ids?: number[];
  reply_to_seq?: number;
  artifact_ids?: string[];
  skill_ids?: number[];
  model_id?: number;
}

export interface CreateSpaceAutomationInput {
  name: string;
  agent_id: number;
  trigger_type: SpaceTriggerType;
  trigger_description: string;
  prompt: string;
  approval_policy: 'wait_approval' | 'deny_unapproved' | 'auto_approve';
}

const NOT_IMPLEMENTED_STATUSES = new Set([404, 405, 501]);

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
  list: (archived = false, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<Page<SpaceSummary>>(`/spaces?archived=${archived}&page=1&page_size=100`, {
          signal,
        }).then((p) => p.items),
      [],
    ),

  get: (spaceId: string, signal?: AbortSignal) =>
    request<SpaceDetail>(spacePath(spaceId), { signal }),

  create: (body: CreateSpaceInput) =>
    writeOrNotify(() =>
      request<SpaceDetail>('/spaces', {
        method: 'POST',
        json: body,
        headers: idempotencyKey(),
      }),
    ),

  update: (
    space: Pick<SpaceDetail, 'id' | 'version'>,
    patch: Partial<{
      title: string;
      context_prompt: string;
      default_model_id: number | null;
      default_approval_policy: SpaceApprovalPolicy;
      automation_manage_policy: SpaceAutomationManagePolicy;
      pinned: boolean;
      archived: boolean;
    }>,
  ) =>
    writeOrNotify(() =>
      request<SpaceDetail>(`${spacePath(space.id)}/update`, {
        method: 'POST',
        json: patch,
        headers: ifMatch(space.version),
      }),
    ),

  delete: (spaceId: string) =>
    writeOrNotify(() => request<void>(`${spacePath(spaceId)}/delete`, { method: 'POST' })),

  markRead: (spaceId: string, lastReadSeq: number) =>
    readOrEmpty(
      () =>
        request<void>(`${spacePath(spaceId)}/read`, {
          method: 'POST',
          json: { last_read_seq: lastReadSeq },
        }),
      undefined,
    ),

  messages: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<CursorPage<SpaceMessage> & { task_list?: SpaceTaskListSnapshot | null }>(
          `${spacePath(spaceId)}/messages?limit=100`,
          { signal },
        ),
      { items: [], next_cursor: null, has_more: false, task_list: null },
    ),

  sendMessage: (spaceId: string, body: SendSpaceMessageInput) =>
    writeOrNotify(() =>
      request<{ message: SpaceMessage; runs: SpaceRunSummary[] }>(
        `${spacePath(spaceId)}/messages`,
        {
          method: 'POST',
          json: body,
          headers: idempotencyKey(),
        },
      ),
    ),

  withdrawMessage: (spaceId: string, messageId: string) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/messages/${encodeURIComponent(messageId)}/withdraw`, {
        method: 'POST',
      }),
    ),

  runs: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceRunSummary[]>(`${spacePath(spaceId)}/runs`, { signal }), []),

  runDetail: (spaceId: string, runId: string, signal?: AbortSignal) =>
    request<SpaceRunDetail>(`${spacePath(spaceId)}/runs/${encodeURIComponent(runId)}`, { signal }),

  files: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceFileItem[]>(`${spacePath(spaceId)}/files`, { signal }), []),

  fileVersions: (spaceId: string, fileId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<SpaceFileVersion[]>(
          `${spacePath(spaceId)}/files/${encodeURIComponent(fileId)}/versions`,
          { signal },
        ),
      [],
    ),

  uploadFile: (spaceId: string, file: File) =>
    writeOrNotify(() => {
      const form = new FormData();
      form.append('files', file);
      return request<SpaceFileItem[]>(`${spacePath(spaceId)}/files/upload`, {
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

  automations: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () => request<SpaceAutomation[]>(`${spacePath(spaceId)}/automations`, { signal }),
      [],
    ),

  createAutomation: (spaceId: string, body: CreateSpaceAutomationInput) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(`${spacePath(spaceId)}/automations`, {
        method: 'POST',
        json: body,
        headers: idempotencyKey(),
      }),
    ),

  toggleAutomation: (
    spaceId: string,
    automationId: string,
    action: 'pause' | 'resume' | 'trigger',
  ) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/${action}`,
        { method: 'POST' },
      ),
    ),

  automationDispatches: (spaceId: string, automationId: string, signal?: AbortSignal) =>
    readOrEmpty(
      () =>
        request<SpaceAutomationDispatch[]>(
          `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/dispatches?page=1&page_size=20`,
          { signal },
        ),
      [],
    ),

  revokeStandingGrant: (spaceId: string, automationId: string, toolId: string) =>
    writeOrNotify(() =>
      request<SpaceAutomation>(
        `${spacePath(spaceId)}/automations/${encodeURIComponent(automationId)}/standing-grants/revoke`,
        { method: 'POST', json: { tool_id: toolId } },
      ),
    ),

  members: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceMember[]>(`${spacePath(spaceId)}/members`, { signal }), []),

  addMembers: (spaceId: string, usernames: string[]) =>
    writeOrNotify(() =>
      request<SpaceMember[]>(`${spacePath(spaceId)}/members`, {
        method: 'POST',
        json: { usernames },
      }),
    ),

  removeMember: (spaceId: string, userId: number) =>
    writeOrNotify(() =>
      request<void>(`${spacePath(spaceId)}/members/${userId}/remove`, { method: 'POST' }),
    ),

  agents: (spaceId: string, signal?: AbortSignal) =>
    readOrEmpty(() => request<SpaceAgent[]>(`${spacePath(spaceId)}/agents`, { signal }), []),

  addAgent: (
    spaceId: string,
    body: {
      agent_id: number;
      credential_mode: SpaceCredentialMode;
      access_tier?: SpaceAccessTier;
      approval_policy?: SpaceApprovalPolicy;
    },
  ) =>
    writeOrNotify(() =>
      request<SpaceAgent>(`${spacePath(spaceId)}/agents`, { method: 'POST', json: body }),
    ),

  updateAgent: (
    spaceId: string,
    agentId: number,
    patch: Partial<{
      credential_mode: SpaceCredentialMode;
      access_tier: SpaceAccessTier;
      approval_policy: SpaceApprovalPolicy;
    }>,
  ) =>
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

  async *observeEvents(
    spaceId: string,
    afterSeq: number,
    signal: AbortSignal,
  ): AsyncGenerator<SpaceStreamEvent> {
    const response = await authorizedFetch(`${spacePath(spaceId)}/events?after_seq=${afterSeq}`, {
      headers: { Accept: 'text/event-stream' },
      signal,
    });
    if (NOT_IMPLEMENTED_STATUSES.has(response.status) || !response.ok || !response.body) {
      return;
    }
    for await (const msg of parseSseStream(response.body)) {
      if (!msg.data) continue;
      try {
        const parsed = JSON.parse(msg.data) as SpaceStreamEvent;
        if (parsed && typeof parsed.type === 'string') {
          yield parsed;
        }
      } catch {
        // 忽略心跳或非 JSON 注释帧
      }
    }
  },
};
