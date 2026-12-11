import { useQueryClient } from '@tanstack/react-query';
import { agentApi, type ThinkingMode } from '@/api/agents';
import { useUiStore, type ReasoningStrength } from '@/layouts/uiStore';
import { chatKeys, useDefaultAgent } from './queries';

export type ReasoningLevel = 'auto' | 'off' | ReasoningStrength;

export const reasoningLabels: Record<ReasoningLevel, string> = {
  auto: '自动',
  off: '关闭',
  low: '低',
  medium: '中',
  high: '高',
};

const modeOf = (level: ReasoningLevel): ThinkingMode =>
  level === 'auto' ? 'auto' : level === 'off' ? 'disabled' : 'enabled';

/**
 * 推理等级：读取系统默认主控助手的 thinking_mode；管理员可持久化更新，普通用户只读展示。
 */
export function useReasoning() {
  const client = useQueryClient();
  const { data: defaultAgent } = useDefaultAgent();
  const agentId = defaultAgent?.id ?? 0;
  const strength = useUiStore((s) => s.reasoningStrength[agentId] ?? 'high');
  const setStrength = useUiStore((s) => s.setReasoningStrength);
  const config = defaultAgent?.config;

  const level: ReasoningLevel | undefined = config
    ? { auto: 'auto' as const, disabled: 'off' as const, enabled: strength }[config.thinking_mode]
    : undefined;

  const change = async (next: ReasoningLevel) => {
    if (!defaultAgent?.can_edit || !config) return;
    if (next !== 'auto' && next !== 'off') setStrength(agentId, next);
    if (modeOf(next) === config.thinking_mode) return;
    const updated = await agentApi.updateDefaultAgent(defaultAgent.version ?? 1, {
      thinking_mode: modeOf(next),
    });
    client.setQueryData(chatKeys.defaultAgent, {
      ...defaultAgent,
      version: updated.version,
      config: updated,
    });
  };

  return { level, editable: Boolean(defaultAgent?.can_edit && config), change };
}
