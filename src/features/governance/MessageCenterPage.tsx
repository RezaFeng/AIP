import { Bell, BellOff, BellRing } from 'lucide-react';
import { useCallback } from 'react';
import { useSearchParams } from 'react-router';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { useAutomationInboxSummary } from '@/features/automations/queries';
import { useDesktopNotifyControl } from '@/layouts/DesktopNotifyControl';
import { ApprovalCenterPanel } from './ApprovalCenterPanel';
import type { MessageCenterTab } from './messageCenterStore';
import { usePendingReviewCount } from './queries';
import { TaskNotificationsPanel } from './TaskNotificationsPanel';

/** 消息中心与审批中心统一页面入口（/messages）。 */
export function MessageCenterPage() {
  const [params, setParams] = useSearchParams();
  const { user, canReviewApproval } = usePermissions();
  const desktopNotify = useDesktopNotifyControl();

  const activeTab: MessageCenterTab = params.get('tab') === 'tasks' ? 'tasks' : 'approvals';
  const selectedTicketId = params.get('ticket');

  const { data: pendingReviewCount = 0 } = usePendingReviewCount(
    Boolean(user) && canReviewApproval,
  );
  const { data: inboxSummary } = useAutomationInboxSummary(Boolean(user));
  const taskUnreadCount = inboxSummary?.unread_count ?? 0;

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
    <PageShell>
      <PageHeader
        title="消息中心"
        actions={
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
