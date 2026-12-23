import type { ThinkingMode } from '@/api/agents';
import type { SessionModelOption } from '@/api/chat';

export const THINKING_MODES: readonly ThinkingMode[] = [
  'auto',
  'enabled',
  'disabled',
  'low',
  'medium',
  'high',
];

/** 表单与完整列表展示文案（涵盖全部 6 档枚举）。 */
export const thinkingModeLabels: Record<ThinkingMode, string> = {
  auto: '跟随默认（自动）',
  disabled: '关闭思考',
  enabled: '开启思考',
  low: '轻度思考',
  medium: '标准思考',
  high: '深度思考',
};

/** 对话底部选择器按钮标签与「推理等级」子菜单紧凑文案。 */
export const reasoningLabels: Record<ThinkingMode, string> = {
  auto: '自动',
  disabled: '关闭',
  enabled: '开启',
  low: '低',
  medium: '中',
  high: '高',
};

export interface ModelThinkingCapabilities {
  supportsReasoning: boolean;
  supportsReasoningEffort: boolean;
}

export const FULL_THINKING_CAPABILITIES: ModelThinkingCapabilities = {
  supportsReasoning: true,
  supportsReasoningEffort: true,
};

/** 提取模型的推理开关与强度调节支持状态。 */
export function modelThinkingCapabilities(
  model:
    Pick<SessionModelOption, 'effective_capabilities' | 'supports_reasoning_effort'> | undefined,
): ModelThinkingCapabilities {
  const supportsReasoning = Boolean(model?.effective_capabilities.includes('reasoning'));
  return {
    supportsReasoning,
    supportsReasoningEffort: Boolean(supportsReasoning && model?.supports_reasoning_effort),
  };
}

/** 解析协作空间路由模型（支持 null 自动跟随）的推理能力；自动跟随提供完整档位可选。 */
export function routerThinkingCapabilities(
  models: readonly Pick<
    SessionModelOption,
    'id' | 'effective_capabilities' | 'supports_reasoning_effort'
  >[],
  routerModelId: number | null | undefined,
): ModelThinkingCapabilities {
  if (routerModelId == null) return FULL_THINKING_CAPABILITIES;
  return modelThinkingCapabilities(models.find((m) => m.id === routerModelId));
}

/** 根据当前模型能力归一化已选思考模式，避免切模型后残留不支持的强度档位。 */
export function normalizeThinkingMode(
  mode: ThinkingMode,
  caps: ModelThinkingCapabilities,
): ThinkingMode {
  if (!caps.supportsReasoning) return 'auto';
  if (!caps.supportsReasoningEffort && (mode === 'low' || mode === 'medium' || mode === 'high')) {
    return 'enabled';
  }
  return mode;
}

/** 转为接口提交参数：跟随默认（auto）不覆盖（null），其余显式传入。 */
export function toRunThinkingMode(
  mode: ThinkingMode,
  caps: ModelThinkingCapabilities,
): ThinkingMode | null {
  const normalized = normalizeThinkingMode(mode, caps);
  return normalized === 'auto' ? null : normalized;
}
