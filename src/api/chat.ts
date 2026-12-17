import type { AGUIEvent } from '@ag-ui/core';
import {
  ApiError,
  authorizedFetch,
  idempotencyKey,
  ifMatch,
  request,
  unwrap,
  type Page,
} from './client';
import type { Capability, Model, ModelDefaultSlot, ThinkingMode } from './models';
import type { components } from './schema.generated';
import { readRunStream } from './sse';

export type Session = components['schemas']['SessionOut'];
export type SessionMessage = components['schemas']['SessionMessageOut'];
export type SessionMessagesPage = components['schemas']['SessionMessagesPageOut'];
export type SessionRewindInput = components['schemas']['SessionRewindIn'];
export type SessionRewindResult = components['schemas']['SessionRewindOut'];
export type SessionRunSubmitInput = components['schemas']['SessionRunSubmitIn'];
export type SubagentRunSummary = components['schemas']['SubagentRunSummaryOut'];
export type SubagentThreadSummary = components['schemas']['SubagentThreadSummaryOut'];
export type SubagentThreadTurn = components['schemas']['SubagentThreadTurnOut'];
export type SubagentThreadDetail = components['schemas']['SubagentThreadDetailOut'];
export type SubagentRunSubmitInput = components['schemas']['SubagentRunSubmitIn'];
export type MentionedAgent = components['schemas']['MentionedAgentOut'];
export type ApprovalPolicy = components['schemas']['SessionApprovalPolicyOut'];
export type ApprovalScope = components['schemas']['SessionApprovalScope'];
export type TaskListSnapshot = components['schemas']['TaskListSnapshotOut'];
export type BlackboardSnapshot = components['schemas']['BlackboardSnapshotOut'];
export type BlackboardTopicDigest = components['schemas']['BlackboardTopicDigestOut'];
export type BlackboardTaskItem = components['schemas']['BlackboardTaskItemOut'];
export type BlackboardSignalItem = components['schemas']['BlackboardSignalItemOut'];
export type BlackboardRelatedTopic = components['schemas']['BlackboardRelatedTopicOut'];
export type BlackboardSharedFile = components['schemas']['BlackboardSharedFileOut'];
export type RuntimeLimits = components['schemas']['RuntimeLimitsOut'];
export type WorkspaceMode = components['schemas']['AgentWorkspaceMode'];
export type TriggerSource = components['schemas']['RunTriggerSource'];
export type ExecutionMode = components['schemas']['RunExecutionMode'];
export type ArtifactVisibility = components['schemas']['ArtifactVisibility'];
export type SessionFile = components['schemas']['SessionFileOut'];

export type RunState = components['schemas']['RunState'];
export type InterruptKind = components['schemas']['InterruptKind'];
export type CallKind = 'skill' | 'tool' | 'mcp' | 'plan';
export type CallStatus = 'running' | 'succeeded' | 'failed' | 'interrupted';
export type { ThinkingMode };
export type RunSummary = components['schemas']['RunOut'];
export type RunQueuedUpdateInput = components['schemas']['RunQueuedUpdateIn'];
export type RunInterrupt = components['schemas']['InterruptOut'];
export type RunSteerResult = components['schemas']['RunSteerOut'];
export type ToolApprovalResolveInput = components['schemas']['ToolApprovalResolveIn'];
export type UserQuestionResolveInput = components['schemas']['UserQuestionResolveIn'];
export type StagnationAlertResolveInput = components['schemas']['StagnationAlertResolveIn'];
export type InterruptResolveInput =
  ToolApprovalResolveInput | UserQuestionResolveInput | StagnationAlertResolveInput;
export type RunExternalEventInput = components['schemas']['RunExternalEventIn'];
export type RunExternalEventResult = components['schemas']['RunExternalEventOut'];
export type Artifact = components['schemas']['ArtifactOut'];

export const terminalStates: ReadonlySet<RunState> = new Set([
  'completed',
  'failed',
  'cancelled',
  'timed_out',
]);

export interface FileRef {
  artifact_id: string;
  filename: string;
  media_type: string;
  byte_size: number;
  available: boolean;
  /** 仅用户附件：提交时是否将内容送入模型上下文。 */
  included_in_context?: boolean;
  /** 仅生成产物：正式交付或内部交接。 */
  visibility?: ArtifactVisibility;
  /** 实际产出该文件的协作成员或主控名称。 */
  producer_name?: string | null;
  /** 产出该文件的协作成员线程 ID（主控或上传附件为空）。 */
  producer_thread_id?: string | null;
  /** 本会话中同名文件的历史版本总数（来自 GET /sessions/{id}/files）。 */
  version_count?: number;
}

export interface SessionModelOption {
  id: number;
  display_name: string;
  provider_name: string;
  selectable: boolean;
  notice: string | null;
  effective_capabilities: Capability[];
  supports_reasoning_effort: boolean;
  default_slots: ModelDefaultSlot[];
}

/** 带协议线游标的事件：游标在一次业务运行内连续递增，用于去重与断线续传。 */
export interface RunFrame {
  sequence: number;
  event: AGUIEvent;
}

export type RunStreamEvent =
  | { kind: 'frame'; frame: RunFrame }
  | { kind: 'run-state'; run: RunSummary }
  | { kind: 'resource'; artifactId?: string }
  | { kind: 'blackboard'; blackboard: BlackboardSnapshot }
  | { kind: 'subagent-state'; run: RunSummary }
  | { kind: 'subagent-frame'; runId: string; frame: RunFrame }
  | { kind: 'subagent-resource'; runId: string; artifactId?: string };

/** 一次 V2 原生运行提交返回的事件流。 */
export interface RunStream {
  runId: string;
  after: number;
  events: AsyncGenerator<RunStreamEvent>;
}

const sessionPath = (sessionId = '') =>
  `/sessions${sessionId ? `/${encodeURIComponent(sessionId)}` : ''}`;

async function openStreamRun(
  path: string,
  body: unknown,
  options: { key?: string; expectedVersion?: number; signal?: AbortSignal } = {},
): Promise<RunStream> {
  const response = await authorizedFetch(path, {
    method: 'POST',
    json: body,
    headers: {
      Accept: 'text/event-stream',
      ...idempotencyKey(options.key),
      ...(options.expectedVersion !== undefined ? ifMatch(options.expectedVersion) : {}),
    },
    signal: options.signal,
  });
  if (!response.ok) await unwrap(response);
  const runId = response.headers.get('X-Y-Point-Run-ID');
  const after = Number(response.headers.get('X-Y-Point-After') ?? '0');
  if (!runId || !response.body || !Number.isSafeInteger(after) || after < 0) {
    throw new ApiError('运行事件流缺少运行标识', response.status);
  }
  return { runId, after, events: readRunStream(response.body, runId) };
}

export interface SessionListOptions {
  archived?: boolean;
  projectId?: string;
  unassigned?: boolean;
  q?: string;
  pageSize?: number;
}

export const sessionApi = {
  list: (options: boolean | SessionListOptions = false) => {
    const opts: SessionListOptions = typeof options === 'boolean' ? { archived: options } : options;
    const query = new URLSearchParams({
      page: '1',
      page_size: String(opts.pageSize ?? 100),
    });
    if (opts.archived !== undefined) query.set('archived', String(opts.archived));
    if (opts.projectId) query.set('project_id', opts.projectId);
    else if (opts.unassigned) query.set('unassigned', 'true');
    if (opts.q?.trim()) query.set('q', opts.q.trim());
    return request<Page<Session>>(`/sessions?${query}`).then((p) => p.items);
  },
  get: (sessionId: string) => request<Session>(sessionPath(sessionId)),
  create: (title: string, modelId?: number | null, projectId?: string | null) =>
    request<Session>('/sessions', {
      method: 'POST',
      json: {
        title,
        ...(modelId !== undefined ? { model_id: modelId } : {}),
        ...(projectId !== undefined ? { project_id: projectId } : {}),
      },
    }),
  update: (
    session: Pick<Session, 'id' | 'version'>,
    changes: Partial<Pick<Session, 'title' | 'archived' | 'model_id' | 'project_id'>>,
  ) =>
    request<Session>(`${sessionPath(session.id)}/update`, {
      method: 'POST',
      headers: ifMatch(session.version),
      json: changes,
    }),
  remove: (session: Pick<Session, 'id' | 'version'>) =>
    request<void>(`${sessionPath(session.id)}/delete`, {
      method: 'POST',
      headers: ifMatch(session.version),
    }),
  /** 将个人对话原地回退至指定主运行之前（软删除该轮及后续轮次，保留工作区文件与上传附件）。 */
  rewind: (session: Pick<Session, 'id' | 'version'>, beforeRunId: string) =>
    request<SessionRewindResult>(`${sessionPath(session.id)}/rewind`, {
      method: 'POST',
      headers: ifMatch(session.version),
      json: { before_run_id: beforeRunId } satisfies SessionRewindInput,
    }),
  messages: (sessionId: string, params?: { before?: string; limit?: number }) => {
    const query = new URLSearchParams({ limit: String(params?.limit ?? 200) });
    if (params?.before) query.set('before', params.before);
    return request<SessionMessagesPage>(`${sessionPath(sessionId)}/messages?${query}`);
  },
  /** 提交新一轮对话运行（V2 原生接口，带 Accept: text/event-stream 直接返回实时事件流）。 */
  submitRun: (
    sessionId: string,
    body: SessionRunSubmitInput,
    options: { key?: string; expectedVersion?: number; signal?: AbortSignal } = {},
  ) => openStreamRun(`${sessionPath(sessionId)}/runs`, body, options),
  /** 提交新一轮对话运行到队列（不带 Accept: text/event-stream，直接返回 RunSummary JSON）。 */
  enqueueRun: (
    sessionId: string,
    body: SessionRunSubmitInput,
    options: { key?: string; expectedVersion?: number; signal?: AbortSignal } = {},
  ) =>
    request<RunSummary>(`${sessionPath(sessionId)}/runs`, {
      method: 'POST',
      json: body,
      headers: {
        ...idempotencyKey(options.key),
        ...(options.expectedVersion !== undefined ? ifMatch(options.expectedVersion) : {}),
      },
      signal: options.signal,
    }),
  /** 查询当前对话统一结构化协作黑板快照。 */
  blackboard: (sessionId: string, signal?: AbortSignal) =>
    request<BlackboardSnapshot>(`${sessionPath(sessionId)}/blackboard`, { signal }),
  /** 查询当前对话全部上传附件与各轮最新正式交付物（服务端按文件名去重并聚合版本）。 */
  files: (sessionId: string, signal?: AbortSignal) =>
    request<SessionFile[]>(`${sessionPath(sessionId)}/files`, { signal }),
  /** 查询当前对话内按线程聚合的协作成员列表。 */
  subagents: (sessionId: string, signal?: AbortSignal) =>
    request<SubagentThreadSummary[]>(`${sessionPath(sessionId)}/subagents`, { signal }),
  /** 查询单个协作成员线程的完整多轮执行过程。 */
  subagentDetail: (sessionId: string, threadId: string, signal?: AbortSignal) =>
    request<SubagentThreadDetail>(
      `${sessionPath(sessionId)}/subagents/${encodeURIComponent(threadId)}`,
      { signal },
    ),
  /** 在协作成员线程中由用户直接发起新一轮对话（SSE 流式返回）。 */
  submitSubagentRun: (
    sessionId: string,
    threadId: string,
    body: SubagentRunSubmitInput,
    options: { key?: string; signal?: AbortSignal } = {},
  ) =>
    openStreamRun(
      `${sessionPath(sessionId)}/subagents/${encodeURIComponent(threadId)}/runs`,
      body,
      options,
    ),
  approvalGrants: (sessionId: string) =>
    request<ApprovalPolicy>(`${sessionPath(sessionId)}/approval-grants`),
  revokeApprovalGrants: (sessionId: string, version: number, toolId?: number) =>
    request<void>(
      `${sessionPath(sessionId)}/approval-grants${toolId !== undefined ? `/${toolId}` : ''}/revoke`,
      { method: 'POST', headers: ifMatch(version) },
    ),
  models: () =>
    request<Page<Model>>('/models?available_only=true&model_kind=chat&page=1&page_size=100').then(
      (p) =>
        p.items.map((m): SessionModelOption => ({
          id: m.id,
          display_name: m.display_name,
          provider_name: m.provider_name ?? '',
          selectable: m.selectable !== false,
          notice: m.notice ?? null,
          effective_capabilities: m.effective_capabilities ?? m.native_capabilities ?? [],
          supports_reasoning_effort: Boolean(m.supports_reasoning_effort),
          default_slots: m.default_slots ?? [],
        })),
    ),
};

export const runApi = {
  get: (runId: string, signal?: AbortSignal) =>
    request<RunSummary>(`/runs/${encodeURIComponent(runId)}`, { signal }),
  cancel: (runId: string) =>
    request<RunSummary>(`/runs/${encodeURIComponent(runId)}/cancel`, { method: 'POST' }),
  updateQueued: (runId: string, inputText: string, expectedVersion?: number) =>
    request<RunSummary>(`/runs/${encodeURIComponent(runId)}/update-queued`, {
      method: 'POST',
      headers: expectedVersion !== undefined ? ifMatch(expectedVersion) : undefined,
      json: { input_text: inputText } satisfies RunQueuedUpdateInput,
    }),
  steer: (runId: string, content: string) =>
    request<RunSteerResult>(`/runs/${encodeURIComponent(runId)}/steer`, {
      method: 'POST',
      json: { content },
    }),
  interrupts: (runId: string, state?: 'pending' | 'resolved' | 'cancelled', signal?: AbortSignal) =>
    request<RunInterrupt[]>(
      `/runs/${encodeURIComponent(runId)}/interrupts${state ? `?state=${state}` : ''}`,
      { signal },
    ),
  resolveInterrupt: (runId: string, interruptId: string, body: InterruptResolveInput) =>
    request<RunInterrupt>(
      `/runs/${encodeURIComponent(runId)}/interrupts/${encodeURIComponent(interruptId)}/resolve`,
      { method: 'POST', json: body },
    ),
  /** 投递外部事件回调并唤醒挂起中的关联运行。 */
  triggerExternalEvent: (correlationKey: string, body: RunExternalEventInput = {}, key?: string) =>
    request<RunExternalEventResult>(`/runs/events/${encodeURIComponent(correlationKey)}`, {
      method: 'POST',
      json: body,
      headers: idempotencyKey(key),
    }),
  children: (runId: string, signal?: AbortSignal) =>
    request<RunSummary[]>(`/runs/${encodeURIComponent(runId)}/children`, { signal }),
  artifacts: (runId: string, includeChildren = true, signal?: AbortSignal) =>
    request<Artifact[]>(
      `/runs/${encodeURIComponent(runId)}/artifacts?include_children=${includeChildren}`,
      { signal },
    ),
  /** 观察已有运行：从游标之后回放并跟随实时事件（默认含子代理多路复用）。 */
  async *observe(
    runId: string,
    after: number,
    signal: AbortSignal,
    includeChildren = true,
  ): AsyncGenerator<RunStreamEvent> {
    const response = await authorizedFetch(
      `/runs/${encodeURIComponent(runId)}/stream?after=${after}&include_children=${includeChildren}`,
      {
        headers: { Accept: 'text/event-stream' },
        signal,
      },
    );
    if (!response.ok) await unwrap(response);
    if (!response.body) {
      throw new ApiError('无法连接运行事件流', response.status);
    }
    yield* readRunStream(response.body, runId);
  },
};

export const platformApi = {
  runtimeLimits: () => request<RuntimeLimits>('/platform/runtime-limits'),
};

export const artifactApi = {
  upload: (files: File[]) => {
    const body = new FormData();
    files.forEach((file) => body.append('files', file));
    return request<Artifact[]>('/artifacts', { method: 'POST', body });
  },
  download: async (id: string) => {
    const response = await authorizedFetch(
      `/artifacts/${encodeURIComponent(id)}/content?disposition=attachment`,
    );
    if (!response.ok) throw new ApiError('文件下载失败', response.status);
    return response.blob();
  },
};
