import {
  agentApi,
  type Agent,
  type AgentConnection,
  type AgentCreateInput,
  type AgentUpdateInput,
  type ThinkingMode,
} from '@/api/agents';
import type {
  ConnectionApprovalMode,
  McpConnectionTool,
  McpUserBindingMode,
  Visibility,
} from '@/api/extensions';
import type { AssetOwnerScope } from '@/api/governance';
import { approvalModeOf } from '../connectors/connector';

/** 编辑抽屉的表单值。工具以连接器为单位选择，支持为每个连接器设置权限档位。 */
export interface AgentValues {
  name: string;
  description?: string;
  system_prompt: string;
  welcome_message?: string;
  default_model_id: number | null;
  thinking_mode: ThinkingMode;
  enabled: boolean;
  scope?: AssetOwnerScope;
  skill_ids: number[];
  mcp_connections: AgentConnection[];
}

/** 可关联的连接器：启用的且已同步工具的连接。 */
export interface ConnectorOption {
  id: number;
  name: string;
  shared: boolean;
  visibility: Visibility;
  userBindingMode: McpUserBindingMode;
  approvalMode: ConnectionApprovalMode;
  tools: McpConnectionTool[];
}

type InitialValues = Partial<AgentValues> & Pick<AgentValues, 'skill_ids' | 'mcp_connections'>;

/** 智能体已关联的连接器 ID 集合。 */
export const linkedConnectionIds = (agent: Pick<Agent, 'mcp_connections'>) =>
  new Set((agent.mcp_connections ?? []).map((c) => c.connection_id));

/** 表单初始值：编辑时取当前配置，创建时默认跟随对话模型（null）。 */
export function agentValuesOf(agent: Agent | undefined, connectors: ConnectorOption[]) {
  if (!agent) {
    const values: InitialValues = {
      default_model_id: null,
      thinking_mode: 'auto',
      enabled: true,
      scope: 'tenant',
      skill_ids: [],
      mcp_connections: [],
    };
    return { values, lostConnectors: 0 };
  }
  const linked = linkedConnectionIds(agent);
  const availableIds = new Set(connectors.map((c) => c.id));
  const keptConnections: AgentConnection[] = (agent.mcp_connections ?? [])
    .filter((c) => availableIds.has(c.connection_id))
    .map((c) => ({
      connection_id: c.connection_id,
      selection_mode: c.selection_mode ?? 'all',
      allowed_tool_names: c.selection_mode === 'selected' ? (c.allowed_tool_names ?? []) : [],
      approval_mode: approvalModeOf(c.approval_mode),
    }));
  const values: InitialValues = {
    name: agent.name,
    description: agent.description ?? undefined,
    system_prompt: agent.system_prompt,
    welcome_message: agent.welcome_message ?? undefined,
    default_model_id: agent.default_model_id ?? null,
    thinking_mode: agent.thinking_mode ?? 'auto',
    enabled: agent.enabled,
    scope: agent.owner_scope,
    skill_ids: agent.skill_ids ?? [],
    mcp_connections: keptConnections,
  };
  return { values, lostConnectors: linked.size - keptConnections.length };
}

const normalizeConnections = (connections: AgentConnection[]): AgentConnection[] =>
  connections.map((c) => ({
    connection_id: c.connection_id,
    selection_mode: c.selection_mode ?? 'all',
    allowed_tool_names: c.selection_mode === 'selected' ? (c.allowed_tool_names ?? []) : [],
    approval_mode: approvalModeOf(c.approval_mode),
  }));

const text = (value?: string) => value?.trim() || null;

/** 保存 AI员工（含系统默认主控助手）：没有时创建，否则提交局部更新（带 If-Match）。 */
export function saveAgent(values: AgentValues, current?: Agent, isPlatformAdmin = false) {
  const common = {
    name: values.name.trim(),
    description: text(values.description),
    system_prompt: values.system_prompt.trim(),
    welcome_message: text(values.welcome_message),
    default_model_id: values.default_model_id,
    thinking_mode: values.thinking_mode,
    enabled: current?.is_system_default ? true : values.enabled,
    skill_ids: values.skill_ids,
    mcp_connections: normalizeConnections(values.mcp_connections),
  };
  if (current?.is_system_default) {
    const patch: AgentUpdateInput = common;
    return agentApi.updateDefaultAgent(current.version, patch);
  }
  if (current) {
    const patch: AgentUpdateInput = common;
    return agentApi.update(current, patch);
  }
  const draft: AgentCreateInput = {
    ...common,
    temperature: '1.00',
    tool_timeout_seconds: 30,
    scope: isPlatformAdmin && values.scope === 'platform' ? 'platform' : 'tenant',
  };
  return agentApi.create(draft);
}
