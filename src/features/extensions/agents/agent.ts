import type { Agent, AgentConfig, AgentShare, RuntimeLimits, ThinkingMode } from '@/api/agents';
import { agentApi } from '@/api/agents';

/** 共享对象在多选框中以 { value: 用户 ID, label: 用户名 } 表示。 */
export interface ShareOption {
  value: number;
  label: string;
}

/** 编辑抽屉的表单值：数值输入框清空时为 null，对应“不限制”或“由模型服务决定”。 */
export interface AgentValues {
  name: string;
  description?: string;
  system_prompt: string;
  welcome_message?: string;
  default_model_id: number;
  enabled: boolean;
  skill_ids: number[];
  tool_ids: number[];
  shares: ShareOption[];
  thinking_mode: ThinkingMode;
  temperature: number;
  max_output_tokens: number | null;
  model_timeout_seconds: number | null;
  tool_timeout_seconds: number;
  max_model_calls: number | null;
  max_tool_calls: number | null;
  max_total_tokens: number | null;
}

/** 我的 AI员工及其共享对象。 */
export interface MyAgent {
  agent: Agent;
  shares: AgentShare[];
}

export const shareOptions = (shares: AgentShare[]): ShareOption[] =>
  shares.map((s) => ({ value: s.user_id, label: s.username }));

/** 编辑时取当前配置（不可用的技能、工具由调用方剔除）；创建时使用平台默认值。 */
export function agentValuesOf(
  current: MyAgent | undefined,
  defaults: { modelId?: number; limits: RuntimeLimits },
): Partial<AgentValues> & Pick<AgentValues, 'skill_ids' | 'tool_ids'> {
  if (!current) {
    return {
      default_model_id: defaults.modelId,
      enabled: true,
      skill_ids: [],
      tool_ids: [],
      shares: [],
      thinking_mode: 'auto',
      temperature: 1,
      max_output_tokens: defaults.limits.default_max_output_tokens,
      model_timeout_seconds: defaults.limits.default_model_timeout_seconds,
      tool_timeout_seconds: defaults.limits.default_tool_timeout_seconds,
      max_model_calls: null,
      max_tool_calls: null,
      max_total_tokens: null,
    };
  }
  const { agent, shares } = current;
  return {
    name: agent.name,
    description: agent.description ?? undefined,
    system_prompt: agent.system_prompt,
    welcome_message: agent.welcome_message ?? undefined,
    default_model_id: agent.default_model_id,
    enabled: agent.enabled,
    skill_ids: agent.skill_ids,
    tool_ids: agent.tool_ids,
    shares: shareOptions(shares),
    thinking_mode: agent.thinking_mode,
    temperature: Number(agent.temperature),
    max_output_tokens: agent.max_output_tokens,
    model_timeout_seconds: agent.model_timeout_seconds,
    tool_timeout_seconds: agent.tool_timeout_seconds,
    max_model_calls: agent.max_model_calls,
    max_tool_calls: agent.max_tool_calls,
    max_total_tokens: agent.max_total_tokens,
  };
}

const text = (value?: string) => value?.trim() || null;

/** 表单值转为接口配置。技能与工具总是一并提交，保存时按其当前版本重新固定。 */
export const agentConfigOf = (values: AgentValues): AgentConfig => ({
  name: values.name.trim(),
  description: text(values.description),
  system_prompt: values.system_prompt.trim(),
  welcome_message: text(values.welcome_message),
  default_model_id: values.default_model_id,
  enabled: values.enabled,
  skill_ids: values.skill_ids,
  tool_ids: values.tool_ids,
  thinking_mode: values.thinking_mode,
  temperature: values.temperature.toFixed(2),
  max_output_tokens: values.max_output_tokens,
  model_timeout_seconds: values.model_timeout_seconds,
  tool_timeout_seconds: values.tool_timeout_seconds,
  max_model_calls: values.max_model_calls,
  max_tool_calls: values.max_tool_calls,
  max_total_tokens: values.max_total_tokens,
});

/** 只提交与当前配置不同的项；技能与工具始终提交，以便更新到最新版本。 */
function changesOf(config: AgentConfig, agent: Agent): Partial<AgentConfig> {
  const changes: Partial<AgentConfig> = { skill_ids: config.skill_ids, tool_ids: config.tool_ids };
  for (const key of Object.keys(config) as (keyof AgentConfig)[]) {
    if (config[key] !== agent[key] && key !== 'skill_ids' && key !== 'tool_ids') {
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
export async function saveAgent(values: AgentValues, current?: MyAgent) {
  const config = agentConfigOf(values);
  const saved = current
    ? await agentApi.update(current.agent, changesOf(config, current.agent))
    : await agentApi.create(config);
  await syncShares(saved.id, current?.shares ?? [], values.shares);
  return saved;
}
