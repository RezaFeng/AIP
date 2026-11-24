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

/** 强制审批的原因：这些情况下审批方式选“无需审批”也不生效。 */
const constraintHints: Record<string, string> = {
  non_idempotent_write:
    '写操作每次调用前都需审批，审批方式不生效；未声明只读的工具按写操作处理，只读工具可在“…”中确认为只读',
  untrusted_read_declaration: '只读由他人确认，调用前需审批',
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
      <TooltipTrigger asChild>{tag}</TooltipTrigger>
      <TooltipContent className="max-w-xs">{hint}</TooltipContent>
    </Tooltip>
  );
}
