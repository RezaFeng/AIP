import { agentApi, type Agent, type AgentConfig } from '@/api/agents';

/** 编辑抽屉的表单值。工具以连接器为单位选择，保存时展开为连接器中启用的全部工具。 */
export interface AgentValues {
  name: string;
  description?: string;
  system_prompt: string;
  welcome_message?: string;
  default_model_id: number;
  enabled: boolean;
  skill_ids: number[];
  connector_ids: number[];
}

/** 可关联的连接器：只含启用的连接及其中启用的工具。 */
export interface ConnectorOption {
  id: number;
  name: string;
  toolIds: number[];
}

/** 抽屉中可编辑的配置；其余运行参数沿用平台默认值或原有设置。 */
type EditableConfig = Pick<
  AgentConfig,
  | 'name'
  | 'description'
  | 'system_prompt'
  | 'welcome_message'
  | 'default_model_id'
  | 'enabled'
  | 'skill_ids'
  | 'tool_ids'
>;

/** 表单初始值：技能列表总是存在（打开时需剔除不可用的）。 */
type InitialValues = Partial<AgentValues> & Pick<AgentValues, 'skill_ids'>;

/** 所选连接器中的全部工具。 */
export const toolIdsOf = (connectorIds: number[], connectors: ConnectorOption[]) =>
  connectors.filter((c) => connectorIds.includes(c.id)).flatMap((c) => c.toolIds);

/**
 * 表单初始值：编辑时取当前配置，创建时为空白配置。
 * 关联了某个连接器中任一工具即视为选中该连接器；不属于可选连接器的工具（停用、删除）计入 lostTools。
 */
export function agentValuesOf(
  agent: Agent | undefined,
  modelId: number | undefined,
  connectors: ConnectorOption[],
) {
  if (!agent) {
    const values: InitialValues = {
      default_model_id: modelId,
      enabled: true,
      skill_ids: [],
      connector_ids: [],
    };
    return { values, lostTools: 0 };
  }
  const linked = connectors.filter((c) => c.toolIds.some((id) => agent.tool_ids.includes(id)));
  const covered = new Set(linked.flatMap((c) => c.toolIds));
  const values: InitialValues = {
    name: agent.name,
    description: agent.description ?? undefined,
    system_prompt: agent.system_prompt,
    welcome_message: agent.welcome_message ?? undefined,
    default_model_id: agent.default_model_id,
    enabled: agent.enabled,
    skill_ids: agent.skill_ids,
    connector_ids: linked.map((c) => c.id),
  };
  return { values, lostTools: agent.tool_ids.filter((id) => !covered.has(id)).length };
}

const text = (value?: string) => value?.trim() || null;

/** 表单值转为接口配置。技能与工具总是一并提交，保存时按其当前版本重新固定。 */
const configOf = (values: AgentValues, connectors: ConnectorOption[]): EditableConfig => ({
  name: values.name.trim(),
  description: text(values.description),
  system_prompt: values.system_prompt.trim(),
  welcome_message: text(values.welcome_message),
  default_model_id: values.default_model_id,
  enabled: values.enabled,
  skill_ids: values.skill_ids,
  tool_ids: toolIdsOf(values.connector_ids, connectors),
});

/** 只提交与当前配置不同的项；技能与工具始终提交，以便更新到最新版本。 */
function changesOf(config: EditableConfig, agent: Agent): Partial<AgentConfig> {
  const changes: Partial<AgentConfig> = { skill_ids: config.skill_ids, tool_ids: config.tool_ids };
  for (const key of Object.keys(config) as (keyof EditableConfig)[]) {
    if (key !== 'skill_ids' && key !== 'tool_ids' && config[key] !== agent[key]) {
      Object.assign(changes, { [key]: config[key] });
    }
  }
  return changes;
}

/** 保存 AI员工：没有时创建，否则只提交修改的项。 */
export function saveAgent(values: AgentValues, connectors: ConnectorOption[], current?: Agent) {
  const config = configOf(values, connectors);
  return current ? agentApi.update(current, changesOf(config, current)) : agentApi.create(config);
}
