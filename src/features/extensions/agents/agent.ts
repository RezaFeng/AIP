import {
  agentApi,
  linkedToolIds,
  type Agent,
  type AgentConfig,
  type AgentConnection,
  type ToolUpgradePreview,
} from '@/api/agents';
import type { CatalogTool } from '@/api/extensions';

/** 编辑抽屉的表单值。工具以连接器为单位选择，保存时展开为连接器中可调用的全部工具。 */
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

/** 可关联的连接器：启用的连接中未被阻断（停用、凭据失效等）的已发布工具。 */
export interface ConnectorOption {
  id: number;
  name: string;
  /** 他人共享给我的连接。 */
  shared: boolean;
  tools: CatalogTool[];
}

/** 已关联工具的固定版本（来自升级预览），保存时沿用，升级须显式确认。 */
export type PinnedVersions = Map<number, number>;

export const pinnedVersionsOf = (preview?: ToolUpgradePreview): PinnedVersions =>
  new Map(preview?.items.map((item) => [item.tool_id, item.current_version]));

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
  | 'mcp_connections'
>;

/** 表单初始值：技能列表总是存在（打开时需剔除不可用的）。 */
type InitialValues = Partial<AgentValues> & Pick<AgentValues, 'skill_ids'>;

/** 智能体已关联的连接器：关联了其中任一工具即计入（含旧的直接关联）。 */
export function linkedConnectors(agent: Agent, connectors: ConnectorOption[]) {
  const linked = linkedToolIds(agent);
  return connectors.filter((c) => c.tools.some((t) => linked.has(t.tool_id)));
}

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
  const linked = linkedToolIds(agent);
  const selected = linkedConnectors(agent, connectors);
  const covered = new Set(selected.flatMap((c) => c.tools.map((t) => t.tool_id)));
  const values: InitialValues = {
    name: agent.name,
    description: agent.description ?? undefined,
    system_prompt: agent.system_prompt,
    welcome_message: agent.welcome_message ?? undefined,
    default_model_id: agent.default_model_id,
    enabled: agent.enabled,
    skill_ids: agent.skill_ids,
    connector_ids: selected.map((c) => c.id),
  };
  return { values, lostTools: [...linked].filter((id) => !covered.has(id)).length };
}

/** 所选连接器的工具及版本：已关联的沿用固定版本，新加入的取当前发布版本。 */
const connectionsOf = (
  connectorIds: number[],
  connectors: ConnectorOption[],
  pinned: PinnedVersions,
): AgentConnection[] =>
  connectors
    .filter((c) => connectorIds.includes(c.id))
    .map((c) => ({
      connection_id: c.id,
      tools: c.tools.map((t) => ({
        tool_id: t.tool_id,
        tool_version: pinned.get(t.tool_id) ?? t.tool_version,
      })),
    }));

const text = (value?: string) => value?.trim() || null;

export interface SaveContext {
  connectors: ConnectorOption[];
  pinned: PinnedVersions;
}

/**
 * 表单值转为接口配置。工具一律按连接关联（直接关联清空，旧数据保存时随之迁移）；
 * 技能总是一并提交，后端按当前版本重新固定。
 */
const configOf = (values: AgentValues, { connectors, pinned }: SaveContext): EditableConfig => ({
  name: values.name.trim(),
  description: text(values.description),
  system_prompt: values.system_prompt.trim(),
  welcome_message: text(values.welcome_message),
  default_model_id: values.default_model_id,
  enabled: values.enabled,
  skill_ids: values.skill_ids,
  tool_ids: [],
  mcp_connections: connectionsOf(values.connector_ids, connectors, pinned),
});

/** 技能与工具每次保存都提交，其余只提交与当前配置不同的项。 */
const ALWAYS_SENT: (keyof EditableConfig)[] = ['skill_ids', 'tool_ids', 'mcp_connections'];

function changesOf(config: EditableConfig, agent: Agent): Partial<AgentConfig> {
  const changes: Partial<AgentConfig> = {};
  for (const key of Object.keys(config) as (keyof EditableConfig)[]) {
    if (ALWAYS_SENT.includes(key) || config[key] !== agent[key]) {
      Object.assign(changes, { [key]: config[key] });
    }
  }
  return changes;
}

/** 保存 AI员工：没有时创建，否则只提交修改的项。 */
export function saveAgent(values: AgentValues, context: SaveContext, current?: Agent) {
  const config = configOf(values, context);
  return current ? agentApi.update(current, changesOf(config, current)) : agentApi.create(config);
}
