import { XStream } from '@ant-design/x-sdk';
import { ApiError, authorizedFetch, request } from './client';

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

export interface Run {
  id: string;
  session_id: string;
  state: RunState;
  failure_code: string | null;
}

export type CallKind = 'skill' | 'tool' | 'knowledge' | 'mcp';
export type CallStatus = 'running' | 'succeeded' | 'failed' | 'interrupted';

export interface RunCall {
  call_id: string;
  kind: CallKind;
  name: string;
  status: CallStatus;
  elapsed_ms: number | null;
  failure_reason: string | null;
}

export interface FileRef {
  artifact_id: string;
  filename: string;
  media_type: string;
  byte_size: number;
  available: boolean;
  /** 仅用户附件：提交时是否将内容送入模型上下文。 */
  included_in_context?: boolean;
}

export interface Message {
  id: number;
  run_id: string;
  role: 'user' | 'assistant';
  content: string;
  reasoning_content: string;
  partial_content: string;
  run_state: RunState | null;
  failure_code: string | null;
  model_name: string | null;
  calls: RunCall[];
  create_time: string;
  attachments: FileRef[];
  artifacts: FileRef[];
}

export interface RunInput {
  input_text: string;
  model_id?: number;
  artifact_ids: string[];
  /** 需要提取内容送入模型上下文的附件。 */
  context_artifact_ids: string[];
}

export interface Approval {
  id: string;
  state: 'pending' | 'approved' | 'rejected' | 'expired' | 'cancelled';
  actions: { name: string; resource_name: string | null }[];
}

export interface Artifact {
  id: string;
  filename: string;
  media_type: string;
  byte_size: number;
}

export interface RunEvent {
  sequence: number;
  event_type: string;
  state: RunState | null;
  failure_code: string | null;
  content: string | null;
  tool_call_id: string | null;
  tool_name: string | null;
  artifact_id: string | null;
}

const MESSAGE_PAGE = 200;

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
  /** 消息按游标分页，读到不足一页为止。 */
  async messages(session: SessionRef) {
    const all: Message[] = [];
    for (;;) {
      const after = all.length ? `&after=${all[all.length - 1].id}` : '';
      const page = await request<Message[]>(
        `${sessionPath(session.agent_id, session.id)}/messages?limit=${MESSAGE_PAGE}${after}`,
      );
      all.push(...page);
      if (page.length < MESSAGE_PAGE) return all;
    }
  },
  latestRun: (session: SessionRef) =>
    request<Page<Run>>(`${sessionPath(session.agent_id, session.id)}/runs?page=1&page_size=1`).then(
      (p) => p.items[0] as Run | undefined,
    ),
  startRun: (session: SessionRef, input: RunInput) =>
    request<Run>(`${sessionPath(session.agent_id, session.id)}/runs`, {
      method: 'POST',
      json: { ...input, request_key: crypto.randomUUID() },
    }),
};

export const runApi = {
  cancel: (runId: string) => request<void>(`/runs/${runId}/cancel`, { method: 'POST' }),
  /** 调用记录带类型（技能/工具/连接器/知识库）、耗时与失败原因，事件流里没有这些信息。 */
  calls: (runId: string) => request<RunCall[]>(`/runs/${runId}/calls`),
  approval: (runId: string) => request<Approval>(`/runs/${runId}/approval`),
  decide: (runId: string, approvalId: string, decision: 'approve' | 'reject') =>
    request<void>(`/runs/${runId}/approval/decision`, {
      method: 'POST',
      json: { decision, expected_approval_id: approvalId },
    }),

  /** 订阅运行事件（SSE）。按 sequence 续传；服务端在终态或空闲时关闭连接。 */
  async *events(runId: string, after: number, signal: AbortSignal): AsyncGenerator<RunEvent> {
    const response = await authorizedFetch(`/runs/${runId}/stream?after=${after}`, {
      headers: { Accept: 'text/event-stream' },
      signal,
    });
    if (!response.ok || !response.body) {
      throw new ApiError('无法连接运行事件流', response.status, 0);
    }
    for await (const chunk of XStream({ readableStream: response.body })) {
      if (chunk.data) yield JSON.parse(chunk.data) as RunEvent;
    }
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
