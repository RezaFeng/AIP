import type { Callability } from '@/api/extensions';
import { Badge } from '@/components/ui/badge';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

const labels = {
  direct: {
    text: '可直接调用',
    className: 'border-[var(--nw-success-border)] bg-background text-[var(--nw-success)]',
  },
  approval_required: {
    text: '需审批',
    className: 'border-[var(--nw-primary-border)] bg-background text-[var(--nw-type-accent)]',
  },
  blocked: {
    text: '不可调用',
    className: 'border-[var(--nw-error-border)] bg-background text-[var(--nw-error)]',
  },
} as const;

/** 强制审批的原因：这些情况下即使连接设为“自动审批”，调用前仍需人工审批。 */
const constraintHints: Record<string, string> = {
  untrusted_shared_tool: '跨用户借用静态凭据时受安全底线约束，写操作调用前需人工审批',
  caller_requires_approval: '本轮要求每次调用前确认',
  deployment_requires_approval: '平台要求所有工具调用前审批',
};

/** 悬停说明：不可调用时为原因与处理建议；需审批时为强制审批的原因（若有）。 */
function hintOf(callability: Callability) {
  if (callability.status === 'blocked') {
    return [callability.message, callability.action].filter(Boolean).join('；');
  }
  if (callability.status === 'approval_required') {
    return callability.policy?.constraints.map((c) => constraintHints[c] ?? c).join('；');
  }
  return undefined;
}

/** 工具对当前用户的可调用状态，悬停说明原因。 */
export function CallabilityTag({ callability }: { callability: Callability }) {
  const { text, className } = labels[callability.status];
  const hint = hintOf(callability);
  const tag = (
    <Badge variant="outline" className={cn('font-normal', hint && 'cursor-help', className)}>
      {text}
    </Badge>
  );
  if (!hint) return tag;

  return (
    <Tooltip>
      <TooltipTrigger render={tag} />
      <TooltipContent className="max-w-xs">{hint}</TooltipContent>
    </Tooltip>
  );
}
