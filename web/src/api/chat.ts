import type { AGUIEvent } from '@ag-ui/core';
import {
  ApiError,
  authorizedFetch,
  buildQuery,
  idempotencyKey,
  ifMatch,
  request,
  unwrap,
  type Page,
} from './client';
import type { Capability, Model, ModelDefaultSlot, ThinkingMode } from './models';
import type { components } from './schema.generated';
import { readRunStream } from './sse';

export type ArtifactVisibility = components['schemas']['ArtifactVisibility'];
type SessionFile = components['schemas']['SessionFileOut'];

export type ArtifactAnnotationKind =
  | 'text_selection'
  | 'page'
  | 'slide'
  | 'spreadsheet_range';

export interface ArtifactAnnotationLocator {
  page?: number | null;
  slide?: number | null;
  start_line?: number | null;
  end_line?: number | null;
  sheet_id?: number | null;
  sheet_name?: string | null;
  cell_range?: string | null;
  start_row?: number | null;
  start_col?: number | null;
  end_row?: number | null;
  end_col?: number | null;
}

export interface ArtifactAnnotationIn {
  artifact_id: string;
  kind: ArtifactAnnotationKind;
  locator: ArtifactAnnotationLocator;
  quote?: string;
  prefix?: string;
  suffix?: string;
  comment: string;
}

export interface ArtifactAnnotationOut extends ArtifactAnnotationIn {
  filename: string;
  media_type: string;
}

export type Session = components['schemas']['SessionOut'];
export type SessionMessage = Omit<components['schemas']['SessionMessageOut'], 'annotations'> & {
  annotations?: ArtifactAnnotationOut[];
};
export type SessionMessagesPage = Omit<components['schemas']['SessionMessagesPageOut'], 'items'> & {
  items: SessionMessage[];
};
type SessionRewindInput = components['schemas']['SessionRewindIn'];
export type SessionRewindResult = components['schemas']['SessionRewindOut'];
type SessionRunSubmitInput = Omit<components['schemas']['SessionRunSubmitIn'], 'annotations'> & {
  annotations?: ArtifactAnnotationIn[];
};
type SessionCancelResult = components['schemas']['SessionCancelOut'];
export type SubagentRunSummary = components['schemas']['SubagentRunSummaryOut'];
export type SubagentThreadSummary = components['schemas']['SubagentThreadSummaryOut'];
export type SubagentThreadTurn = Omit<
  components['schemas']['SubagentThreadTurnOut'],
  'annotations'
> & {
  annotations?: ArtifactAnnotationOut[];
};
type SubagentThreadDetail = Omit<components['schemas']['SubagentThreadDetailOut'], 'turns'> & {
  turns: SubagentThreadTurn[];
};
type SubagentRunSubmitInput = Omit<components['schemas']['SubagentRunSubmitIn'], 'annotations'> & {
  annotations?: ArtifactAnnotationIn[];
};
export type MentionedAgent = components['schemas']['MentionedAgentOut'];
export type ApprovalScope = components['schemas']['SessionApprovalScope'];
export type TaskListSnapshot = components['schemas']['TaskListSnapshotOut'];
export type BlackboardSnapshot = components['schemas']['BlackboardSnapshotOut'];
export type BlackboardTopicDigest = components['schemas']['BlackboardTopicDigestOut'];
export type BlackboardTaskItem = components['schemas']['BlackboardTaskItemOut'];
export type BlackboardRelatedTopic = components['schemas']['BlackboardRelatedTopicOut'];
export type BlackboardSharedFile = components['schemas']['BlackboardSharedFileOut'];
type RuntimeLimits = components['schemas']['RuntimeLimitsOut'];
export type WorkspaceMode = components['schemas']['AgentWorkspaceMode'];
export type TriggerSource = components['schemas']['RunTriggerSource'];
export type ExecutionMode = components['schemas']['RunExecutionMode'];

export type RunState = components['schemas']['RunState'];
export type InterruptKind = components['schemas']['InterruptKind'];
export type CallKind = 'skill' | 'tool' | 'mcp' | 'plan';
export type CallStatus = 'running' | 'succeeded' | 'failed' | 'interrupted';
export type { ThinkingMode };
export type RunSummary = components['schemas']['RunOut'];
type RunQueuedUpdateInput = components['schemas']['RunQueuedUpdateIn'];
export type RunInterrupt = components['schemas']['InterruptOut'];
export type RunSteerResult = components['schemas']['RunSteerOut'];
type RunSteerInput = components['schemas']['RunSteerIn'];
export type SteerPriority = RunSteerInput['priority'];
type ToolApprovalResolveInput = components['schemas']['ToolApprovalResolveIn'];
type UserQuestionResolveInput = components['schemas']['UserQuestionResolveIn'];
export type InterruptResolveInput = ToolApprovalResolveInput | UserQuestionResolveInput;
export type Artifact = components['schemas']['ArtifactOut'];
type ArtifactUploadInitInput = components['schemas']['ArtifactUploadInitIn'];
type ArtifactUploadInitResult = components['schemas']['ArtifactUploadInitOut'];

interface ArtifactUploadProgress {
  loaded: number;
  total: number;
  /** 上传进度百分比（0–100）。 */
  percent: number;
}

interface ArtifactUploadOptions {
  signal?: AbortSignal;
  onProgress?: (progress: ArtifactUploadProgress) => void;
}

export interface BatchArtifactUploadOptions {
  /** 最大并发上传数，默认 4。 */
  concurrency?: number;
  signal?: AbortSignal;
  onFileProgress?: (index: number, file: File, progress: ArtifactUploadProgress) => void;
  onProgress?: (progress: ArtifactUploadProgress) => void;
  onFileError?: (index: number, file: File, error: Error) => void;
}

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
  const runId = response.headers.get('X-Agent-Run-ID');
  const after = Number(response.headers.get('X-Agent-After') ?? '0');
  if (!runId || !response.body || !Number.isSafeInteger(after) || after < 0) {
    throw new ApiError('运行事件流缺少运行标识', response.status);
  }
  return { runId, after, events: readRunStream(response.body, runId) };
}

interface SessionListOptions {
  archived?: boolean;
  projectId?: string;
  unassigned?: boolean;
  q?: string;
  pageSize?: number;
}

export const sessionApi = {
  list: (opts: SessionListOptions = {}) =>
    request<Page<Session>>(
      `/sessions${buildQuery({
        page: 1,
        page_size: opts.pageSize ?? 100,
        archived: opts.archived,
        project_id: opts.projectId,
        unassigned: !opts.projectId && opts.unassigned ? true : undefined,
        q: opts.q?.trim(),
      })}`,
    ).then((p) => p.items),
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
  /** 一键取消会话主运行、全部在途/排队子代理并清空待唤醒收件箱。 */
  cancel: (sessionId: string) =>
    request<SessionCancelResult>(`${sessionPath(sessionId)}/cancel`, { method: 'POST' }),
  /** 将个人对话原地回退至指定主运行之前（软删除该轮及后续轮次，保留工作区文件与上传附件）。 */
  rewind: (session: Pick<Session, 'id' | 'version'>, beforeRunId: string) =>
    request<SessionRewindResult>(`${sessionPath(session.id)}/rewind`, {
      method: 'POST',
      headers: ifMatch(session.version),
      json: { before_run_id: beforeRunId } satisfies SessionRewindInput,
    }),
  messages: (sessionId: string, params?: { before?: string; limit?: number }) =>
    request<SessionMessagesPage>(
      `${sessionPath(sessionId)}/messages${buildQuery({
        limit: params?.limit ?? 200,
        before: params?.before,
      })}`,
    ),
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
  steer: (runId: string, content: string, priority: SteerPriority = 'asap') =>
    request<RunSteerResult>(`/runs/${encodeURIComponent(runId)}/steer`, {
      method: 'POST',
      json: { content, priority } satisfies RunSteerInput,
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

const DEFAULT_UPLOAD_CONCURRENCY = 4;

function createAbortError(): DOMException {
  return new DOMException('上传已取消', 'AbortError');
}

export function isAbortError(error: unknown): boolean {
  return (error instanceof DOMException || error instanceof Error) && error.name === 'AbortError';
}

function putPresignedBlob(
  url: string,
  method: string,
  headers: Record<string, string>,
  file: File,
  { signal, onProgress }: ArtifactUploadOptions = {},
): Promise<void> {
  if (signal?.aborted) return Promise.reject(createAbortError());

  return new Promise<void>((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    let settled = false;

    const cleanup = () => {
      signal?.removeEventListener('abort', onAbort);
    };

    const fail = (error: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(error);
    };

    const onAbort = () => {
      xhr.abort();
      fail(createAbortError());
    };

    xhr.open(method || 'PUT', url, true);
    xhr.withCredentials = false;

    // 严格原样透传预签名返回的 headers，禁止追加 Authorization 等签名外请求头。
    for (const [key, value] of Object.entries(headers)) {
      xhr.setRequestHeader(key, value);
    }

    xhr.upload.onprogress = (event) => {
      const total = event.lengthComputable && event.total > 0 ? event.total : file.size;
      if (total <= 0) return;
      const loaded = Math.min(event.loaded, total);
      const percent = Math.min(99, Math.max(0, Math.round((loaded / total) * 100)));
      onProgress?.({ loaded, total, percent });
    };

    xhr.onload = () => {
      if (settled) return;
      if (xhr.status >= 200 && xhr.status < 300) {
        settled = true;
        cleanup();
        onProgress?.({ loaded: file.size, total: file.size, percent: 99 });
        resolve();
        return;
      }
      const message =
        xhr.status === 413
          ? '文件大小超过上传上限'
          : xhr.status === 403
            ? '上传签名已过期或校验失败，请重试'
            : `对象存储上传失败（HTTP ${xhr.status}）`;
      fail(new ApiError(message, xhr.status));
    };

    xhr.onerror = () => {
      fail(new ApiError('文件直传对象存储失败，请检查网络连接', 0));
    };

    xhr.onabort = () => {
      fail(createAbortError());
    };

    if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }

    xhr.send(file);
  });
}

let activeUploadCount = 0;
const uploadWaitQueue: Array<() => void> = [];

async function withUploadSlot<T>(task: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal?.aborted) throw createAbortError();
  if (activeUploadCount < DEFAULT_UPLOAD_CONCURRENCY) {
    activeUploadCount += 1;
  } else {
    await new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        const idx = uploadWaitQueue.indexOf(grant);
        if (idx >= 0) uploadWaitQueue.splice(idx, 1);
        reject(createAbortError());
      };
      const grant = () => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      };
      uploadWaitQueue.push(grant);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }
  try {
    return await task();
  } finally {
    activeUploadCount = Math.max(0, activeUploadCount - 1);
    const next = uploadWaitQueue.shift();
    if (next) {
      activeUploadCount += 1;
      next();
    }
  }
}

/** 单文件 S3 预签名两阶段直传：内置全局 4 并发闸门，执行 init -> PUT -> complete。 */
export function uploadArtifactDirect(
  file: File,
  { signal, onProgress }: ArtifactUploadOptions = {},
): Promise<Artifact> {
  if (signal?.aborted) return Promise.reject(createAbortError());
  if (file.size <= 0) return Promise.reject(new ApiError('空文件无法上传', 422));
  return withUploadSlot(async () => {
    const initBody: ArtifactUploadInitInput = {
      filename: file.name,
      byte_size: file.size,
      content_type: file.type || null,
    };
    const session = await artifactApi.initUpload(initBody, signal);
    if (signal?.aborted) throw createAbortError();
    await putPresignedBlob(session.upload_url, session.method, session.headers, file, {
      signal,
      onProgress,
    });
    if (signal?.aborted) throw createAbortError();
    const artifact = await artifactApi.completeUpload(session.artifact_id, signal);
    onProgress?.({ loaded: file.size, total: file.size, percent: 100 });
    return artifact;
  }, signal);
}

/** 多文件并发 S3 预签名直传：按输入顺序返回已就绪的 Artifact 列表，支持并发上限、进度回调与取消。 */
export async function uploadArtifactsDirect(
  files: File[],
  options: BatchArtifactUploadOptions = {},
): Promise<Artifact[]> {
  if (files.length === 0) return [];
  const { signal, onFileProgress, onProgress, onFileError } = options;
  if (signal?.aborted) throw createAbortError();

  const concurrency = Math.max(
    1,
    Math.min(Math.floor(options.concurrency ?? DEFAULT_UPLOAD_CONCURRENCY), files.length),
  );
  const controller = new AbortController();
  const forwardAbort = () => controller.abort();
  signal?.addEventListener('abort', forwardAbort, { once: true });

  const results = new Array<Artifact>(files.length);
  const totalBytes = files.reduce((sum, file) => sum + Math.max(0, file.size), 0);
  const loadedByIndex = new Array<number>(files.length).fill(0);
  let completedCount = 0;
  let nextIndex = 0;
  let firstError: Error | null = null;

  const emitAggregateProgress = (allComplete = false) => {
    if (!onProgress || totalBytes <= 0) return;
    const loaded = allComplete
      ? totalBytes
      : Math.min(
          totalBytes,
          loadedByIndex.reduce((sum, value) => sum + value, 0),
        );
    const rawPercent = Math.round((loaded / totalBytes) * 100);
    const percent = allComplete ? 100 : Math.min(99, Math.max(0, rawPercent));
    onProgress({ loaded, total: totalBytes, percent });
  };

  const worker = async () => {
    while (!controller.signal.aborted) {
      const index = nextIndex;
      nextIndex += 1;
      if (index >= files.length) return;
      const file = files[index];
      try {
        const artifact = await uploadArtifactDirect(file, {
          signal: controller.signal,
          onProgress: (progress) => {
            loadedByIndex[index] = Math.min(progress.loaded, file.size);
            onFileProgress?.(index, file, progress);
            emitAggregateProgress(false);
          },
        });
        results[index] = artifact;
        loadedByIndex[index] = file.size;
        completedCount += 1;
        emitAggregateProgress(completedCount === files.length);
      } catch (error) {
        if (signal?.aborted) return;
        const raw = error instanceof Error ? error : new Error('上传失败');
        if (isAbortError(raw) && firstError !== null) return;
        const wrapped =
          files.length === 1
            ? raw
            : raw instanceof ApiError
              ? new ApiError(
                  `「${file.name}」${raw.message}`,
                  raw.status,
                  raw.code,
                  raw.data,
                  raw.requestId,
                  raw.errors,
                )
              : new Error(`「${file.name}」${raw.message || '上传失败'}`);
        onFileError?.(index, file, raw);
        if (firstError === null) {
          firstError = wrapped;
          controller.abort();
        }
        return;
      }
    }
  };

  try {
    await Promise.all(Array.from({ length: concurrency }, () => worker()));
  } finally {
    signal?.removeEventListener('abort', forwardAbort);
  }

  if (signal?.aborted) throw createAbortError();
  if (firstError !== null) throw firstError;
  return results;
}

export const artifactApi = {
  initUpload: (body: ArtifactUploadInitInput, signal?: AbortSignal) =>
    request<ArtifactUploadInitResult>('/artifacts/uploads/init', {
      method: 'POST',
      json: body,
      signal,
    }),
  completeUpload: (artifactId: string, signal?: AbortSignal) =>
    request<Artifact>(`/artifacts/uploads/${encodeURIComponent(artifactId)}/complete`, {
      method: 'POST',
      signal,
    }),
  uploadFile: uploadArtifactDirect,
  download: async (id: string) => {
    const response = await authorizedFetch(
      `/artifacts/${encodeURIComponent(id)}/content?disposition=attachment`,
    );
    if (!response.ok) throw new ApiError('文件下载失败', response.status);
    return response.blob();
  },
};
