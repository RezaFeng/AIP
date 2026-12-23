import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Bell, BellOff, BellRing, CheckCheck } from 'lucide-react';
import { useCallback } from 'react';
import { useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { automationApi } from '@/api/automations';
import { breakpoints } from '@/app/breakpoints';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { automationKeys, useAutomationInboxSummary } from '@/features/automations/queries';
import { usePendingReviewCount } from '@/features/governance/queries';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import { useDesktopNotifyControl } from '@/layouts/DesktopNotifyControl';
import { ApprovalCenterPanel } from './ApprovalCenterPanel';
import type { MessageCenterTab } from './messageCenterStore';
import { TaskNotificationsPanel } from './TaskNotificationsPanel';

const tabKeys = ['approvals', 'tasks'] as const;

/** 消息中心与审批中心统一页面入口（/messages）。 */
export function MessageCenterPage() {
  const [params, setParams] = useSearchParams();
  const queryClient = useQueryClient();
  const { user, canReviewApproval } = usePermissions();
  const desktopNotify = useDesktopNotifyControl();
  const isLaptopUp = useMinWidth(breakpoints.laptop);

  const activeTab: MessageCenterTab = params.get('tab') === 'tasks' ? 'tasks' : 'approvals';
  const selectedTicketId = params.get('ticket');

  const { data: pendingReviewCount = 0 } = usePendingReviewCount(
    Boolean(user) && canReviewApproval,
  );
  const { data: inboxSummary } = useAutomationInboxSummary(Boolean(user));
  const taskUnreadCount = inboxSummary?.unread_count ?? 0;

  const markAllReadMutation = useMutation({
    mutationFn: () => automationApi.markAllInboxRead(),
    onSuccess: async () => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: automationKeys.inboxes() }),
        queryClient.invalidateQueries({ queryKey: automationKeys.inboxSummary() }),
      ]);
      toast.success('已全部标为已读');
    },
    onError: (error) => toast.error(error.message),
  });

  const NotifyIcon =
    desktopNotify.status === 'denied' ||
    desktopNotify.status === 'insecure' ||
    desktopNotify.status === 'unsupported'
      ? BellOff
      : desktopNotify.isActive
        ? BellRing
        : Bell;

  const handleTabChange = useCallback(
    (next: string) => {
      const nextTab: MessageCenterTab = next === 'tasks' ? 'tasks' : 'approvals';
      if (nextTab === 'tasks') {
        setParams({ tab: 'tasks' }, { replace: true });
      } else {
        setParams({}, { replace: true });
      }
    },
    [setParams],
  );

  const tabIndex = tabKeys.indexOf(activeTab);
  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: !isLaptopUp,
    onSwipeLeft:
      tabIndex >= 0 && tabIndex < tabKeys.length - 1
        ? () => handleTabChange(tabKeys[tabIndex + 1])
        : undefined,
    onSwipeRight: tabIndex > 0 ? () => handleTabChange(tabKeys[tabIndex - 1]) : undefined,
  });

  const handleSelectTicket = useCallback(
    (ticketId: string | null) => {
      setParams(
        (prev) => {
          const next = new URLSearchParams(prev);
          next.delete('tab');
          if (ticketId) {
            next.set('ticket', ticketId);
          } else {
            next.delete('ticket');
          }
          return next;
        },
        { replace: true },
      );
    },
    [setParams],
  );

  return (
    <PageShell className="min-h-full touch-pan-y" {...swipeHandlers}>
      <PageHeader
        title="消息中心"
        actions={
          <div className="flex items-center gap-2">
            {activeTab === 'tasks' && (
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={taskUnreadCount === 0}
                loading={markAllReadMutation.isPending}
                onClick={() => markAllReadMutation.mutate()}
              >
                <CheckCheck className="size-4" />
                <span>全部已读</span>
              </Button>
            )}
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    aria-pressed={desktopNotify.isActive}
                    onClick={() => void desktopNotify.toggle()}
                  />
                }
              >
                <NotifyIcon className="size-4" />
                <span>{desktopNotify.isActive ? '桌面提醒已开' : '开启桌面提醒'}</span>
              </TooltipTrigger>
              <TooltipContent>{desktopNotify.tooltip}</TooltipContent>
            </Tooltip>
          </div>
        }
      />

      <Tabs value={activeTab} onValueChange={handleTabChange} className="gap-4">
        <TabsList variant="line">
          <TabsTrigger value="approvals" className="gap-2">
            <span>审批中心</span>
            {pendingReviewCount > 0 && (
              <span className="inline-flex h-5 min-w-5 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-xs font-medium text-[var(--nw-warning-strong)] tabular-nums">
                {pendingReviewCount > 99 ? '99+' : pendingReviewCount}
              </span>
            )}
          </TabsTrigger>
          <TabsTrigger value="tasks" className="gap-2">
            <span>任务通知</span>
            {taskUnreadCount > 0 && (
              <span className="inline-flex h-5 min-w-5 items-center justify-center rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums">
                {taskUnreadCount > 99 ? '99+' : taskUnreadCount}
              </span>
            )}
          </TabsTrigger>
        </TabsList>

        <TabsContent value="approvals" className="flex flex-col gap-4">
          <ApprovalCenterPanel
            selectedTicketId={selectedTicketId}
            onSelectTicket={handleSelectTicket}
          />
        </TabsContent>

        <TabsContent value="tasks" className="flex flex-col gap-4">
          <TaskNotificationsPanel />
        </TabsContent>
      </Tabs>
    </PageShell>
  );
}
