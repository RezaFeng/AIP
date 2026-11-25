import { randomUuid } from '@/utils/id';
import { request, type Page } from './client';
import type { Callability } from './extensions';

export type ThinkingMode = 'auto' | 'enabled' | 'disabled';

/** 每个智能体最多关联的技能数（y-point 限制；工具不限数量）。 */
export const MAX_AGENT_SKILLS = 16;

/** 按连接关联的工具：每个工具固定到选择时的版本，连接中新增的工具不会自动加入。 */
export interface AgentConnection {
  connection_id: number;
  tools: { tool_id: number; tool_version: number }[];
}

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
  /** 直接关联的工具（旧方式），保存时迁移为按连接关联。 */
  tool_ids: number[];
  mcp_connections: AgentConnection[];
}

/** 智能体已关联的全部工具：直接关联（旧方式）与按连接关联。 */
export const linkedToolIds = (agent: Pick<AgentConfig, 'tool_ids' | 'mcp_connections'>) =>
  new Set([
    ...agent.tool_ids,
    ...agent.mcp_connections.flatMap((c) => c.tools.map((t) => t.tool_id)),
  ]);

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
  /** 已确认访问故障（如部署不存在、鉴权失败）的模型不可选，notice 为原因。 */
  selectable: boolean;
  notice: string | null;
}

/** AI员工已关联工具的版本对比：current 为固定版本，target 为最新发布版本。 */
export interface ToolUpgradeItem {
  tool_id: number;
  display_name: string;
  current_version: number;
  target_version: number;
  changed: boolean;
  callability: Callability;
  /** 变化项：参数、读写属性、审批方式、远端声明、凭据共享、连接配置；无权查看时为 access。 */
  changes: string[];
  /** 新版本的只读属性由工具所有者确认（而非远端声明）。 */
  requires_read_confirmation: boolean;
}

export interface ToolUpgradePreview {
  agent_version: number;
  items: ToolUpgradeItem[];
  /** 确认升级时带回，预览之后状态有变化须重新预览。 */
  preview_hash: string;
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
  /** 已关联工具（含直接关联与按连接关联）的固定版本与最新版本。 */
  toolUpgrades: (id: number) => request<ToolUpgradePreview>(`/agents/${id}/tool-upgrades`),
  /** 把预览中有新版本的工具升级到最新版本。 */
  upgradeTools: (id: number, preview: ToolUpgradePreview, items: ToolUpgradeItem[]) =>
    request<unknown>(`/agents/${id}/tool-upgrades`, {
      method: 'POST',
      json: {
        request_id: randomUuid(),
        expected_version: preview.agent_version,
        preview_hash: preview.preview_hash,
        selections: items.map((item) => ({
          tool_id: item.tool_id,
          expected_version: item.current_version,
          target_version: item.target_version,
        })),
      },
    }),
};
