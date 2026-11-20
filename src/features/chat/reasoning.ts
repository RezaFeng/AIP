import { useQueryClient } from '@tanstack/react-query';
import { agentApi, type ThinkingMode } from '@/api/agents';
import { useUiStore, type ReasoningStrength } from '@/layouts/uiStore';
import { chatKeys, useAgentDetail, type AgentSummary } from './queries';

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
 * 推理等级：y-point 只在智能体上提供 自动 / 开启 / 关闭。
 * 强度（低/中/高）暂为前端偏好，选择任一强度即对应“开启”。共享来的智能体只读。
 */
export function useReasoning(agent: AgentSummary) {
  const client = useQueryClient();
  const { data: detail } = useAgentDetail(agent);
  const strength = useUiStore((s) => s.reasoningStrength[agent.id] ?? 'high');
  const setStrength = useUiStore((s) => s.setReasoningStrength);

  const level: ReasoningLevel | undefined = detail
    ? { auto: 'auto' as const, disabled: 'off' as const, enabled: strength }[detail.thinking_mode]
    : undefined;

  const change = async (next: ReasoningLevel) => {
    if (!detail) return;
    if (next !== 'auto' && next !== 'off') setStrength(agent.id, next);
    if (modeOf(next) === detail.thinking_mode) return;
    client.setQueryData(
      chatKeys.agent(agent.id),
      await agentApi.update(detail, { thinking_mode: modeOf(next) }),
    );
  };

  return { level, editable: Boolean(detail), change };
}
