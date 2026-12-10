import type { Agent, AgentDraft, DelegationCard } from "@/lib/api";
import type { RuntimeLimits } from "@/lib/runtime-limits";

export const DEFAULT_DELEGATION_CARD: DelegationCard = {
  delegation_mode: "auto_routable",
  when_to_use: null,
  non_goals: null,
  input_hint: null,
  output_contract: null,
  max_model_calls_override: null,
  max_tool_calls_override: null,
  workspace_mode: "shared",
};

export const PROMPT_VARIABLE_OPTIONS = [
  { key: "current_date", label: "当前日期", token: "{{current_date}}" },
  { key: "user_name", label: "当前用户名", token: "{{user_name}}" },
  { key: "agent_name", label: "智能体名称", token: "{{agent_name}}" },
] as const;

export const studioSections = {
  basic: { label: "基本信息", description: "设置 Agent 的身份、分类、标签、可见范围与欢迎语。", fields: {
    name: "名称", description: "描述", category: "分类", tags: "标签", visibility: "可见范围",
    welcome_message: "欢迎语", enabled: "启用状态",
  } },
  model: { label: "模型策略", description: "配置默认模型、摘要模型、备选回退链与生成参数。", fields: {
    default_model_id: "默认模型", summary_model_id: "摘要模型", fallback_model_ids: "备选模型",
    temperature: "生成温度", max_output_tokens: "最大输出 Token", thinking_mode: "思考模式",
  } },
  prompt: { label: "系统指令", description: "编写指令、启用安全模板变量，并查看或回滚修订版本。", fields: {
    system_prompt: "系统指令", prompt_variables: "运行时模板变量",
  } },
  tools: { label: "Tools", description: "绑定内置能力与自定义脚本工具。", fields: { builtin_capabilities: "内置能力", tool_ids: "脚本工具" } },
  mcp: { label: "MCP Servers", description: "关联 MCP 连接，默认全部工具或指定白名单。", fields: { mcp_connections: "MCP 连接" } },
  skills: { label: "Skills", description: "按需为 Agent 添加已发布的技能。", fields: { skill_ids: "Skill 绑定" } },
  delegation: { label: "协作委派", description: "配置主控智能体自动路由条件、边界与子代理工作区模式。", fields: {
    delegation_card: "委派契约",
  } },
  runtime: { label: "运行设置", description: "配置单次调用超时和每轮执行预算。", fields: {
    model_timeout_seconds: "模型超时", tool_timeout_seconds: "工具超时", max_model_calls: "模型调用上限",
    max_tool_calls: "工具调用上限", max_total_tokens: "总 Token 上限",
  } },
} satisfies Record<string, { label: string; description: string; fields: Partial<Record<keyof AgentDraft, string>> }>;

export type StudioSection = keyof typeof studioSections;
export const sectionKeys = Object.keys(studioSections) as StudioSection[];
const fieldLabels: Partial<Record<keyof AgentDraft, string>> = Object.assign({}, ...sectionKeys.map(key => studioSections[key].fields));
const fields = Object.keys(fieldLabels) as (keyof AgentDraft)[];

export function labelForField(field: keyof AgentDraft) {
  return fieldLabels[field] || field;
}

export function sectionForField(field: unknown) {
  return typeof field === "string" ? sectionKeys.find(key => field in studioSections[key].fields) : undefined;
}

export function normalizeDelegationCard(card?: Partial<DelegationCard> | null): DelegationCard {
  return {
    delegation_mode: card?.delegation_mode ?? DEFAULT_DELEGATION_CARD.delegation_mode,
    when_to_use: card?.when_to_use?.trim() || null,
    non_goals: card?.non_goals?.trim() || null,
    input_hint: card?.input_hint?.trim() || null,
    output_contract: card?.output_contract?.trim() || null,
    max_model_calls_override: card?.max_model_calls_override ?? null,
    max_tool_calls_override: card?.max_tool_calls_override ?? null,
    workspace_mode: card?.workspace_mode ?? DEFAULT_DELEGATION_CARD.workspace_mode,
  };
}

export function studioDraft(agent: Agent | null, limits: RuntimeLimits): AgentDraft {
  return {
    name: agent?.name ?? "",
    description: agent?.description ?? null,
    category: agent?.category ?? null,
    tags: agent?.tags ?? [],
    visibility: agent?.visibility ?? "private",
    system_prompt: agent?.system_prompt ?? "",
    prompt_variables: agent?.prompt_variables ?? [],
    welcome_message: agent?.welcome_message ?? null,
    default_model_id: agent?.default_model_id,
    summary_model_id: agent?.summary_model_id ?? null,
    fallback_model_ids: agent?.fallback_model_ids ?? [],
    temperature: agent?.temperature ?? "1",
    max_output_tokens: agent?.max_output_tokens ?? null,
    thinking_mode: agent?.thinking_mode ?? "auto",
    model_timeout_seconds: agent ? agent.model_timeout_seconds ?? null : limits.default_model_timeout_seconds,
    tool_timeout_seconds: agent?.tool_timeout_seconds ?? limits.default_tool_timeout_seconds,
    max_model_calls: agent?.max_model_calls ?? null,
    max_tool_calls: agent?.max_tool_calls ?? null,
    max_total_tokens: agent?.max_total_tokens ?? null,
    enabled: agent?.enabled ?? true,
    builtin_capabilities: agent?.builtin_capabilities ?? ["code_execution", "subagent_delegation"],
    delegation_card: normalizeDelegationCard(agent?.delegation_card),
    skill_ids: agent?.skill_ids ?? [],
    tool_ids: agent?.tool_ids ?? [],
    mcp_connections: agent?.mcp_connections ?? [],
  };
}

export function normalizeDraft(draft: AgentDraft): AgentDraft {
  return {
    ...draft,
    name: draft.name.trim(),
    description: draft.description || null,
    category: draft.category?.trim() || null,
    tags: [...new Set((draft.tags ?? []).map(tag => tag.trim()).filter(Boolean))],
    visibility: draft.visibility ?? "private",
    prompt_variables: [...new Set(draft.prompt_variables ?? [])],
    welcome_message: draft.welcome_message || null,
    default_model_id: draft.default_model_id ?? null,
    summary_model_id: draft.summary_model_id ?? null,
    fallback_model_ids: [...new Set(draft.fallback_model_ids ?? [])],
    builtin_capabilities: [...new Set(draft.builtin_capabilities ?? [])],
    delegation_card: normalizeDelegationCard(draft.delegation_card),
    max_output_tokens: draft.max_output_tokens ?? null,
    model_timeout_seconds: draft.model_timeout_seconds ?? null,
    max_model_calls: draft.max_model_calls ?? null,
    max_tool_calls: draft.max_tool_calls ?? null,
    max_total_tokens: draft.max_total_tokens ?? null,
  };
}

function sameField(field: keyof AgentDraft, left: AgentDraft, right: AgentDraft) {
  const a = left[field], b = right[field];
  if (field === "temperature") {
    return (a == null ? null : Number(a)) === (b == null ? null : Number(b));
  }
  return JSON.stringify(a) === JSON.stringify(b);
}

export function changedFields(draft: AgentDraft, baseline: AgentDraft) {
  return fields.filter(field => !sameField(field, draft, baseline));
}

export function conflictingFields(draft: AgentDraft, baseline: AgentDraft, latest: AgentDraft) {
  return changedFields(draft, baseline).filter(field =>
    !sameField(field, baseline, latest) && !sameField(field, draft, latest));
}

export function pickChanges(draft: AgentDraft, selected: (keyof AgentDraft)[]): Partial<AgentDraft> {
  return Object.fromEntries(selected.map(field => [field, draft[field]]));
}
