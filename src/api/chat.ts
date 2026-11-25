import type { AGUIEvent, Message as AguiMessage, RunAgentInput } from '@ag-ui/core';
import { ApiError, authorizedFetch, request, unwrap, type Page } from './client';
import { readRunFrames, readRunStream } from './sse';

export interface Session {
  id: string;
  agent_id: number;
  model_id: number | null;
  title: string;
  archived: boolean;
  version: number;
  create_time: string;
  update_time: string;
}

/** 定位会话所需的最小信息。 */
export type SessionRef = Pick<Session, 'agent_id' | 'id'>;

export interface SessionModelOption {
  id: number;
  display_name: string;
  provider_name: string;
  selectable: boolean;
  notice: string | null;
}

export type RunState =
  | 'queued'
  | 'running'
  | 'waiting_for_approval'
  | 'cancel_requested'
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'timed_out';

export const terminalStates: ReadonlySet<RunState> = new Set([
  'completed',
  'failed',
  'cancelled',
  'timed_out',
]);

export type CallKind = 'skill' | 'tool' | 'knowledge' | 'mcp';
export type CallStatus = 'running' | 'succeeded' | 'failed' | 'interrupted';

export interface FileRef {
  artifact_id: string;
  filename: string;
  media_type: string;
  byte_size: number;
  available: boolean;
  /** 仅用户附件：提交时是否将内容送入模型上下文。 */
  included_in_context?: boolean;
}

/**
 * 公开历史中消息的补充信息（附件、生成文件、运行状态），按协议消息 ID 索引。
 * 同一轮的用户消息与助手消息共享 run_id；旧数据的助手消息以数据库 ID 索引，需按 run_id 关联。
 */
export interface MessageDetail {
  run_id: string;
  run_state: RunState | null;
  failure_code: string | null;
  create_time: string;
  /** 整轮运行的耗时与用量（仅已结束的轮次）。 */
  metrics: { elapsed_ms: number | null; total_tokens: number | null } | null;
  attachments: FileRef[];
  artifacts: FileRef[];
}

/** AG-UI 会话历史：标准消息 + 补充信息；提交新消息时须带上完整 messages 与 version。 */
export interface Thread {
  threadId: string;
  version: number;
  messages: AguiMessage[];
  messageDetails: Record<string, MessageDetail>;
}

/** 带协议线游标的事件：游标在一次业务运行内连续递增，用于去重与断线续传。 */
export interface RunFrame {
  sequence: number;
  event: AGUIEvent;
}

export interface RunSummary {
  id: string;
  state: RunState;
  failure_code: string | null;
}

export interface RunSnapshot {
  run: RunSummary;
  resources_complete: boolean;
  events: RunFrame[];
  next_after: number;
  latest_sequence: number;
  through: number;
  has_more: boolean;
}

export type RunStreamEvent =
  | { kind: 'frame'; frame: RunFrame }
  | { kind: 'run-state'; run: RunSummary }
  | { kind: 'resource'; artifactId?: string };

/** 一次 AG-UI 提交返回的事件流。runId 是业务运行 ID（取消、续传使用），after 是本次流开始前的游标。 */
export interface RunStream {
  runId: string;
  after: number;
  frames: AsyncGenerator<RunFrame>;
}

/** forwardedProps 中 y-point 支持的提交选项。 */
export interface RunOptions {
  expected_session_version?: number;
  model_id?: number;
  artifact_ids: string[];
  /** 需要提取内容送入模型上下文的附件。 */
  context_artifact_ids: string[];
  publish_answer_artifact: false;
  /** 本轮所有连接器工具调用前都要求审批（只能收紧，不能放宽所有者的设置）。 */
  require_mcp_approval: boolean;
}

export interface Artifact {
  id: string;
  filename: string;
  media_type: string;
  byte_size: number;
}

const sessionPath = (agentId: number, sessionId = '') =>
  `/agents/${agentId}/sessions${sessionId && `/${sessionId}`}`;

export const sessionApi = {
  list: (agentId: number, archived: boolean) =>
    request<Page<Session>>(
      `${sessionPath(agentId)}?page=1&page_size=100&archived=${archived}`,
    ).then((p) => p.items),
  get: (agentId: number, id: string) => request<Session>(sessionPath(agentId, id)),
  create: (agentId: number, title: string) =>
    request<Session>(sessionPath(agentId), { method: 'POST', json: { title } }),
  update: (session: Session, changes: Partial<Pick<Session, 'title' | 'archived' | 'model_id'>>) =>
    request<Session>(sessionPath(session.agent_id, session.id), {
      method: 'PUT',
      json: { expected_version: session.version, ...changes },
    }),
  remove: (session: SessionRef) =>
    request<void>(sessionPath(session.agent_id, session.id), { method: 'DELETE' }),
  models: (session: SessionRef) =>
    request<SessionModelOption[]>(`${sessionPath(session.agent_id, session.id)}/models`),
};

export const agUiApi = {
  thread: (agentId: number, sessionId: string) =>
    request<Thread>(`/agents/${agentId}/ag-ui/threads/${sessionId}`),
  /** 提交新消息或审批恢复。校验失败在开流前以普通错误返回；连接断开不会取消后台运行。 */
  async run(agentId: number, input: RunAgentInput, signal?: AbortSignal): Promise<RunStream> {
    const response = await authorizedFetch(`/agents/${agentId}/ag-ui`, {
      method: 'POST',
      json: input,
      headers: { Accept: 'text/event-stream' },
      signal,
    });
    if (!response.ok) await unwrap(response);
    const runId = response.headers.get('X-Y-Point-Run-ID');
    const after = Number(response.headers.get('X-Y-Point-After'));
    if (!runId || !response.body || !Number.isSafeInteger(after)) {
      throw new ApiError('运行事件流缺少运行标识', response.status, 0);
    }
    return { runId, after, frames: readRunFrames(response.body, runId) };
  },
};

export const runApi = {
  get: (runId: string, signal?: AbortSignal) =>
    request<RunSummary>(`/runs/${encodeURIComponent(runId)}`, { signal }),
  cancel: (runId: string) =>
    request<RunSummary>(`/runs/${encodeURIComponent(runId)}/cancel`, { method: 'POST' }),
  snapshot: (runId: string, after = 0, through?: number, signal?: AbortSignal) =>
    request<RunSnapshot>(
      `/runs/${encodeURIComponent(runId)}/ag-ui/snapshot?after=${after}${
        through === undefined ? '' : `&through=${through}`
      }`,
      { signal },
    ),
  /** 观察已有运行：从游标之后回放并跟随实时事件，用于刷新页面或断线后恢复。 */
  async *observe(
    runId: string,
    after: number,
    signal: AbortSignal,
  ): AsyncGenerator<RunStreamEvent> {
    const response = await authorizedFetch(
      `/runs/${encodeURIComponent(runId)}/stream?after=${after}`,
      {
        headers: { Accept: 'text/event-stream' },
        signal,
      },
    );
    if (!response.ok) await unwrap(response);
    if (!response.body) {
      throw new ApiError('无法连接运行事件流', response.status, 0);
    }
    yield* readRunStream(response.body, runId);
  },
};

export const artifactApi = {
  upload: (files: File[]) => {
    const body = new FormData();
    files.forEach((file) => body.append('files', file));
    return request<Artifact[]>('/artifacts/uploads', { method: 'POST', body });
  },
  download: async (id: string) => {
    const response = await authorizedFetch(`/artifacts/${id}/download`);
    if (!response.ok) throw new ApiError('文件下载失败', response.status, 0);
    return response.blob();
  },
};
