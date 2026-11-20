import { request, type Page } from './client';

export type ThinkingMode = 'auto' | 'enabled' | 'disabled';

/** 每个智能体最多直接关联的技能数、工具数（y-point 限制）。 */
export const MAX_AGENT_SKILLS = 16;
export const MAX_AGENT_TOOLS = 16;

/** 可编辑的智能体配置；为 null 的上限表示不限制。 */
export interface AgentConfig {
  name: string;
  description: string | null;
  system_prompt: string;
  welcome_message: string | null;
  default_model_id: number;
  thinking_mode: ThinkingMode;
  /** 生成温度，后端以两位小数的字符串返回。 */
  temperature: string;
  /** null 表示不向供应商指定额度。 */
  max_output_tokens: number | null;
  /** null 表示不设平台倒计时，只受供应商请求超时约束。 */
  model_timeout_seconds: number | null;
  tool_timeout_seconds: number;
  max_model_calls: number | null;
  max_tool_calls: number | null;
  max_total_tokens: number | null;
  enabled: boolean;
  skill_ids: number[];
  tool_ids: number[];
}

export interface Agent extends AgentConfig {
  id: number;
  icon: string | null;
  knowledge_base_ids: number[];
  version: number;
}

/** 共享给我的智能体只暴露展示信息。 */
export type SharedAgent = Pick<
  Agent,
  'id' | 'name' | 'description' | 'icon' | 'welcome_message' | 'enabled'
>;

/** 创建时可省略的项使用平台默认值。 */
export type AgentDraft = Pick<AgentConfig, 'name' | 'system_prompt' | 'default_model_id'> &
  Partial<AgentConfig>;

export interface AvailableModel {
  id: number;
  display_name: string;
}

/** 获授权使用某个智能体的用户。 */
export interface AgentShare {
  user_id: number;
  username: string;
}

/** 运行参数的默认值与上限（随部署配置变化）。 */
export interface RuntimeLimits {
  default_model_timeout_seconds: number | null;
  max_model_timeout_seconds: number;
  default_tool_timeout_seconds: number;
  max_tool_timeout_seconds: number;
  default_max_output_tokens: number;
  max_output_tokens: number;
}

export const agentApi = {
  listMine: () => request<Page<Agent>>('/agents?page=1&page_size=100').then((p) => p.items),
  listShared: () => request<SharedAgent[]>('/agents/shared'),
  get: (id: number) => request<Agent>(`/agents/${id}`),
  create: (draft: AgentDraft) => request<Agent>('/agents', { method: 'POST', json: draft }),
  /**
   * 部分更新：只提交需要修改的字段，version 用于乐观锁。
   * 提交 skill_ids / tool_ids 时，后端按技能和工具的当前版本重新固定。
   */
  update: (agent: Pick<Agent, 'id' | 'version'>, changes: Partial<AgentConfig>) =>
    request<Agent>(`/agents/${agent.id}`, {
      method: 'PUT',
      json: { expected_version: agent.version, ...changes },
    }),
  remove: (id: number) => request<void>(`/agents/${id}`, { method: 'DELETE' }),
  availableModels: () => request<AvailableModel[]>('/models/available'),
  runtimeLimits: () => request<RuntimeLimits>('/agents/runtime-limits'),
  shares: (id: number) => request<AgentShare[]>(`/agents/${id}/shares`),
  /** 按用户名前缀搜索可共享的用户（至少 2 个字符）。 */
  shareTargets: (query: string) =>
    request<AgentShare[]>(`/agents/share-targets?query=${encodeURIComponent(query)}`),
  grant: (id: number, userId: number) =>
    request<AgentShare>(`/agents/${id}/shares`, { method: 'POST', json: { user_id: userId } }),
  revoke: (id: number, userId: number) =>
    request<void>(`/agents/${id}/shares/${userId}`, { method: 'DELETE' }),
};
