import { Bell, BellOff, BellRing } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { useAutomationInboxSummary } from '@/features/automations/queries';
import { useDesktopNotifyControl } from '@/layouts/DesktopNotifyControl';
import { ApprovalCenterPanel } from './ApprovalCenterPanel';
import { useMessageCenterStore, type MessageCenterTab } from './messageCenterStore';
import { usePendingReviewCount } from './queries';
import { TaskNotificationsPanel } from './TaskNotificationsPanel';

/** 全局「消息中心」宽弹窗（与 MemoryCenterDialog 同款视觉规格），承载审批待办与任务通知。 */
export function MessageCenterDialog() {
  const open = useMessageCenterStore((s) => s.open);
  const activeTab = useMessageCenterStore((s) => s.activeTab);
  const setOpen = useMessageCenterStore((s) => s.setOpen);
  const closeCenter = useMessageCenterStore((s) => s.closeCenter);
  const setActiveTab = useMessageCenterStore((s) => s.setActiveTab);

  const { user, canReviewApproval } = usePermissions();
  const desktopNotify = useDesktopNotifyControl();
  const { data: pendingReviewCount = 0 } = usePendingReviewCount(
    open && Boolean(user) && canReviewApproval,
  );
  const { data: inboxSummary } = useAutomationInboxSummary(open && Boolean(user));
  const taskUnreadCount = inboxSummary?.unread_count ?? 0;

  const NotifyIcon =
    desktopNotify.status === 'denied' ||
    desktopNotify.status === 'insecure' ||
    desktopNotify.status === 'unsupported'
      ? BellOff
      : desktopNotify.isActive
        ? BellRing
        : Bell;

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent className="flex h-[min(86vh,740px)] flex-col gap-0 overflow-hidden p-0 sm:max-w-5xl">
        <DialogHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-3">
              <span className="inline-flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
                <Bell className="size-5" />
              </span>
              <div className="flex flex-wrap items-center gap-2">
                <DialogTitle className="text-base font-semibold">消息中心</DialogTitle>
                <DialogDescription className="sr-only">
                  处理资产发布审批待办与自动任务运行通知
                </DialogDescription>
                {pendingReviewCount > 0 && (
                  <Badge
                    variant="outline"
                    className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)] tabular-nums"
                  >
                    待审批 {pendingReviewCount}
                  </Badge>
                )}
                {taskUnreadCount > 0 && (
                  <Badge
                    variant="outline"
                    className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)] tabular-nums"
                  >
                    未读通知 {taskUnreadCount}
                  </Badge>
                )}
              </div>
            </div>

            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    aria-pressed={desktopNotify.isActive}
                    onClick={() => void desktopNotify.toggle()}
                  />
                }
              >
                <NotifyIcon className="size-3.5" />
                <span>{desktopNotify.isActive ? '桌面提醒已开' : '开启桌面提醒'}</span>
              </TooltipTrigger>
              <TooltipContent>{desktopNotify.tooltip}</TooltipContent>
            </Tooltip>
          </div>
        </DialogHeader>

        <div className="shrink-0 border-b border-border px-6">
          <Tabs value={activeTab} onValueChange={(next) => setActiveTab(next as MessageCenterTab)}>
            <TabsList variant="line">
              <TabsTrigger value="approvals" className="gap-1.5">
                <span>审批</span>
                {pendingReviewCount > 0 && (
                  <span className="inline-flex h-4.5 min-w-4.5 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1 text-[11px] font-medium text-[var(--nw-warning-strong)] tabular-nums">
                    {pendingReviewCount > 99 ? '99+' : pendingReviewCount}
                  </span>
                )}
              </TabsTrigger>
              <TabsTrigger value="tasks" className="gap-1.5">
                <span>任务通知</span>
                {taskUnreadCount > 0 && (
                  <span className="inline-flex h-4.5 min-w-4.5 items-center justify-center rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1 text-[11px] font-medium text-[var(--nw-type-accent)] tabular-nums">
                    {taskUnreadCount > 99 ? '99+' : taskUnreadCount}
                  </span>
                )}
              </TabsTrigger>
            </TabsList>
          </Tabs>
        </div>

        {activeTab === 'approvals' ? (
          <ApprovalCenterPanel enabled={open} />
        ) : (
          <TaskNotificationsPanel enabled={open} onNavigateClose={closeCenter} />
        )}
      </DialogContent>
    </Dialog>
  );
}
