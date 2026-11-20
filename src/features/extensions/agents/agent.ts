import { agentApi, type Agent, type AgentConfig, type AgentShare } from '@/api/agents';

/** 共享对象在多选框中以 { value: 用户 ID, label: 用户名 } 表示。 */
export interface ShareOption {
  value: number;
  label: string;
}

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
  shares: ShareOption[];
}

/** 我的 AI员工及其共享对象。 */
export interface MyAgent {
  agent: Agent;
  shares: AgentShare[];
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
  current: MyAgent | undefined,
  modelId: number | undefined,
  connectors: ConnectorOption[],
) {
  if (!current) {
    const values: InitialValues = {
      default_model_id: modelId,
      enabled: true,
      skill_ids: [],
      connector_ids: [],
      shares: [],
    };
    return { values, lostTools: 0 };
  }
  const { agent, shares } = current;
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
    shares: shares.map((s) => ({ value: s.user_id, label: s.username })),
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

/** 按差异授予、撤销共享；逐个执行，失败时继续其余用户，最后汇总报错。 */
async function syncShares(agentId: number, current: AgentShare[], next: ShareOption[]) {
  const before = new Set(current.map((s) => s.user_id));
  const after = new Set(next.map((s) => s.value));
  const tasks = [
    ...next
      .filter((s) => !before.has(s.value))
      .map((s) => ({ user: s.label, run: () => agentApi.grant(agentId, s.value) })),
    ...current
      .filter((s) => !after.has(s.user_id))
      .map((s) => ({ user: s.username, run: () => agentApi.revoke(agentId, s.user_id) })),
  ];
  const failures: string[] = [];
  for (const task of tasks) {
    await task.run().catch((error: Error) => failures.push(`${task.user}：${error.message}`));
  }
  if (failures.length) {
    throw new Error(
      `配置已保存，${failures.length} 位用户的共享设置失败（${failures.join('；')}）`,
    );
  }
}

/** 保存 AI员工：创建或更新配置，再同步共享对象。 */
export async function saveAgent(
  values: AgentValues,
  connectors: ConnectorOption[],
  current?: MyAgent,
) {
  const config = configOf(values, connectors);
  const saved = current
    ? await agentApi.update(current.agent, changesOf(config, current.agent))
    : await agentApi.create(config);
  await syncShares(saved.id, current?.shares ?? [], values.shares);
  return saved;
}
