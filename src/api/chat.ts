import { XStream } from '@ant-design/x-sdk';
import type { AGUIEvent, Message as AguiMessage, RunAgentInput } from '@ag-ui/core';
import { ApiError, authorizedFetch, request, unwrap } from './client';

interface Page<T> {
  items: T[];
  total: number;
}

export type ThinkingMode = 'auto' | 'enabled' | 'disabled';

export interface Agent {
  id: number;
  name: string;
  description: string | null;
  icon: string | null;
  welcome_message: string | null;
  default_model_id: number;
  thinking_mode: ThinkingMode;
  skill_ids: number[];
  tool_ids: number[];
  knowledge_base_ids: number[];
  version: number;
  enabled: boolean;
}

/** 共享给我的智能体只暴露展示信息。 */
export type SharedAgent = Pick<
  Agent,
  'id' | 'name' | 'description' | 'icon' | 'welcome_message' | 'enabled'
>;

export interface AgentDraft {
  name: string;
  description?: string;
  system_prompt: string;
  welcome_message?: string;
  default_model_id: number;
}

export interface AvailableModel {
  id: number;
  display_name: string;
}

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

/** 一次 AG-UI 提交返回的事件流。runId 是业务运行 ID（取消、续传使用），after 是本次流开始前的游标。 */
export interface RunStream {
  runId: string;
  after: number;
  frames: AsyncGenerator<RunFrame>;
}

/** forwardedProps 中 y-point 支持的提交选项。 */
export interface RunOptions {
  expected_session_version: number;
  model_id?: number;
  artifact_ids: string[];
  /** 需要提取内容送入模型上下文的附件。 */
  context_artifact_ids: string[];
  publish_answer_artifact: false;
}

export interface Artifact {
  id: string;
  filename: string;
  media_type: string;
  byte_size: number;
}

export const agentApi = {
  listMine: () => request<Page<Agent>>('/agents?page=1&page_size=100').then((p) => p.items),
  listShared: () => request<SharedAgent[]>('/agents/shared'),
  get: (id: number) => request<Agent>(`/agents/${id}`),
  create: (draft: AgentDraft) => request<Agent>('/agents', { method: 'POST', json: draft }),
  /** 部分更新：只提交需要修改的字段，version 用于乐观锁。 */
  update: (agent: Pick<Agent, 'id' | 'version'>, changes: Partial<Pick<Agent, 'thinking_mode'>>) =>
    request<Agent>(`/agents/${agent.id}`, {
      method: 'PUT',
      json: { expected_version: agent.version, ...changes },
    }),
  availableModels: () => request<AvailableModel[]>('/models/available'),
};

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
    return { runId, after, frames: readFrames(response.body, runId) };
  },
};

export const runApi = {
  cancel: (runId: string) => request<void>(`/runs/${runId}/cancel`, { method: 'POST' }),
  /** 观察已有运行：从游标之后回放并跟随实时事件，用于刷新页面或断线后恢复。 */
  async *observe(runId: string, after: number, signal: AbortSignal): AsyncGenerator<RunFrame> {
    const response = await authorizedFetch(`/runs/${runId}/stream?after=${after}`, {
      headers: { Accept: 'text/event-stream' },
      signal,
    });
    if (!response.ok || !response.body) {
      throw new ApiError('无法连接运行事件流', response.status, 0);
    }
    yield* readFrames(response.body, runId);
  },
};

/** 解析 SSE：只取标准协议事件（无事件名），游标来自 id「业务运行ID:序号」。 */
async function* readFrames(body: ReadableStream<Uint8Array>, runId: string) {
  for await (const chunk of XStream({ readableStream: body })) {
    if (!chunk.data || (chunk.event && chunk.event !== 'message')) continue;
    const sequence = Number(String(chunk.id).slice(runId.length + 1));
    yield { sequence, event: JSON.parse(chunk.data) as AGUIEvent };
  }
}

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
