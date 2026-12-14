import {
  agentApi,
  type Agent,
  type AgentConnection,
  type AgentCreateInput,
  type AgentUpdateInput,
  type ThinkingMode,
} from '@/api/agents';
import type { McpConnectionTool, McpUserBindingMode, Visibility } from '@/api/extensions';

/** 编辑抽屉的表单值。工具以连接器为单位选择，v2 直接按连接声明 selection_mode: 'all'。 */
export interface AgentValues {
  name: string;
  description?: string;
  system_prompt: string;
  welcome_message?: string;
  default_model_id: number | null;
  thinking_mode: ThinkingMode;
  enabled: boolean;
  skill_ids: number[];
  connector_ids: number[];
}

/** 可关联的连接器：启用的且已同步工具的连接。 */
export interface ConnectorOption {
  id: number;
  name: string;
  shared: boolean;
  visibility: Visibility;
  userBindingMode: McpUserBindingMode;
  tools: McpConnectionTool[];
}

type InitialValues = Partial<AgentValues> & Pick<AgentValues, 'skill_ids'>;

/** 智能体已关联的连接器 ID 集合。 */
export const linkedConnectionIds = (agent: Pick<Agent, 'mcp_connections'>) =>
  new Set((agent.mcp_connections ?? []).map((c) => c.connection_id));

/** 表单初始值：编辑时取当前配置，创建时为空白配置。 */
export function agentValuesOf(
  agent: Agent | undefined,
  modelId: number | undefined,
  connectors: ConnectorOption[],
) {
  if (!agent) {
    const values: InitialValues = {
      default_model_id: modelId ?? null,
      thinking_mode: 'auto',
      enabled: true,
      skill_ids: [],
      connector_ids: [],
    };
    return { values, lostConnectors: 0 };
  }
  const linked = linkedConnectionIds(agent);
  const availableIds = new Set(connectors.map((c) => c.id));
  const kept = [...linked].filter((id) => availableIds.has(id));
  const values: InitialValues = {
    name: agent.name,
    description: agent.description ?? undefined,
    system_prompt: agent.system_prompt,
    welcome_message: agent.welcome_message ?? undefined,
    default_model_id: agent.is_system_default
      ? (agent.default_model_id ?? null)
      : (agent.default_model_id ?? modelId ?? null),
    thinking_mode: agent.thinking_mode ?? 'auto',
    enabled: agent.enabled,
    skill_ids: agent.skill_ids ?? [],
    connector_ids: kept,
  };
  return { values, lostConnectors: linked.size - kept.length };
}

const connectionsOf = (connectorIds: number[]): AgentConnection[] =>
  connectorIds.map((connection_id) => ({
    connection_id,
    selection_mode: 'all',
    allowed_tool_names: [],
    approval_mode: 'inherit',
  }));

const text = (value?: string) => value?.trim() || null;

/** 保存 AI员工（含系统默认主控助手）：没有时创建，否则提交局部更新（带 If-Match）。 */
export function saveAgent(values: AgentValues, current?: Agent) {
  const common = {
    name: values.name.trim(),
    description: text(values.description),
    system_prompt: values.system_prompt.trim(),
    welcome_message: text(values.welcome_message),
    default_model_id: values.default_model_id,
    thinking_mode: values.thinking_mode,
    enabled: current?.is_system_default ? true : values.enabled,
    skill_ids: values.skill_ids,
    mcp_connections: connectionsOf(values.connector_ids),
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
    default_model_id: values.default_model_id!,
    temperature: '1.00',
    tool_timeout_seconds: 30,
    visibility: 'private',
  };
  return agentApi.create(draft);
}
