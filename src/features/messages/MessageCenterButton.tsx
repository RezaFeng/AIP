import { Bell } from 'lucide-react';
import { useLocation, useNavigate } from 'react-router';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { useAutomationInboxSummary } from '@/features/automations/queries';
import { usePendingReviewCount } from '@/features/governance/queries';
import { cn } from '@/lib/utils';
import { buildMessageCenterPath } from './messageCenterStore';

interface Props {
  tooltipSide?: 'top' | 'right' | 'bottom' | 'left';
  className?: string;
}

/** 全局「消息中心」铃铛入口：聚合待审工单数与自动任务未读数，点击跳转 /messages 页面并联动激活态。 */
export function MessageCenterButton({ tooltipSide = 'right', className }: Props) {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const { user, canReviewApproval } = usePermissions();
  const { data: pendingReviewCount = 0 } = usePendingReviewCount(
    Boolean(user) && canReviewApproval,
  );
  const { data: inboxSummary } = useAutomationInboxSummary(Boolean(user));

  const taskUnreadCount = inboxSummary?.unread_count ?? 0;
  const totalCount = pendingReviewCount + taskUnreadCount;
  const isActive = pathname === '/messages' || pathname.startsWith('/messages/');
  const label = totalCount > 0 ? `消息中心（${totalCount} 条待处理）` : '消息中心';

  const handleOpen = () => {
    if (isActive) return;
    const defaultTab =
      pendingReviewCount > 0 ? 'approvals' : taskUnreadCount > 0 ? 'tasks' : 'approvals';
    void navigate(buildMessageCenterPath({ tab: defaultTab }));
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
            aria-current={isActive ? 'page' : undefined}
            data-message-center-trigger
            data-active={isActive ? 'true' : undefined}
            onClick={handleOpen}
            className={cn(
              'relative size-7 text-muted-foreground hover:text-foreground',
              totalCount > 0 && !isActive && 'text-foreground',
              isActive &&
                'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-nav-active-bg)] hover:text-[var(--nw-type-accent)]',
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
