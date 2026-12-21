import { ArrowRightLeft } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';

interface Props {
  fromName: string;
  reason?: string;
}

/** 受控转交来源徽章，统一供个人对话与协作群消息/任务使用。 */
export function HandoffBadge({ fromName, reason }: Props) {
  const badge = (
    <Badge
      variant="outline"
      data-handoff-badge="true"
      className="gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-xs font-normal text-[var(--nw-type-accent)]"
    >
      <ArrowRightLeft aria-hidden="true" className="size-3 shrink-0" />
      <span>由 {fromName} 转交</span>
    </Badge>
  );
  if (!reason) return badge;
  return (
    <Tooltip>
      <TooltipTrigger render={<span className="inline-flex shrink-0" />}>{badge}</TooltipTrigger>
      <TooltipContent>{reason}</TooltipContent>
    </Tooltip>
  );
}
