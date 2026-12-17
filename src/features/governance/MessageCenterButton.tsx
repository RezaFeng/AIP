import { Bell } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { useAutomationInboxSummary } from '@/features/automations/queries';
import { cn } from '@/lib/utils';
import { useMessageCenterStore } from './messageCenterStore';
import { usePendingReviewCount } from './queries';

interface Props {
  tooltipSide?: 'top' | 'right' | 'bottom' | 'left';
  className?: string;
}

/** 全局「消息中心」铃铛入口：聚合待审工单数与自动任务未读数，展开/收起侧栏及移动端均可用。 */
export function MessageCenterButton({ tooltipSide = 'right', className }: Props) {
  const { user, canReviewApproval } = usePermissions();
  const openCenter = useMessageCenterStore((s) => s.openCenter);
  const { data: pendingReviewCount = 0 } = usePendingReviewCount(
    Boolean(user) && canReviewApproval,
  );
  const { data: inboxSummary } = useAutomationInboxSummary(Boolean(user));

  const taskUnreadCount = inboxSummary?.unread_count ?? 0;
  const totalCount = pendingReviewCount + taskUnreadCount;
  const label = totalCount > 0 ? `消息中心（${totalCount} 条待处理）` : '消息中心';

  const handleOpen = () => {
    const defaultTab =
      pendingReviewCount > 0 ? 'approvals' : taskUnreadCount > 0 ? 'tasks' : 'approvals';
    openCenter({ tab: defaultTab });
  };

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            aria-label={label}
            data-message-center-trigger
            onClick={handleOpen}
            className={cn(
              'relative size-7 text-muted-foreground hover:text-foreground',
              totalCount > 0 && 'text-foreground',
              className,
            )}
          />
        }
      >
        <Bell className="size-4" />
        {totalCount > 0 && (
          <span
            data-message-center-badge
            aria-hidden="true"
            className="absolute -top-0.5 -right-0.5 inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-[var(--nw-error)] px-1 text-[10px] leading-none font-semibold text-primary-foreground tabular-nums"
          >
            {totalCount > 99 ? '99+' : totalCount}
          </span>
        )}
      </TooltipTrigger>
      <TooltipContent side={tooltipSide} sideOffset={8}>
        {label}
      </TooltipContent>
    </Tooltip>
  );
}
