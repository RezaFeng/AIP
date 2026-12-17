import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Bell, CheckCheck } from 'lucide-react';
import { useState } from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import { automationApi, type InboxFilter } from '@/api/automations';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { DispatchCard } from '@/features/automations/DispatchCard';
import {
  automationKeys,
  useAutomationInbox,
  useAutomationInboxSummary,
} from '@/features/automations/queries';

const PAGE_SIZE = 20;

const FILTER_OPTIONS: SegmentedOption<InboxFilter>[] = [
  { value: 'all', label: '全部' },
  { value: 'unread', label: '未读' },
  { value: 'waiting_approval', label: '待确认' },
  { value: 'failed', label: '失败' },
];

/** 消息中心内嵌「任务通知」面板：聚合自动任务运行收件箱（/automations/inbox）。 */
export function TaskNotificationsPanel({
  enabled,
  onNavigateClose,
}: {
  enabled: boolean;
  onNavigateClose: () => void;
}) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [filter, setFilter] = useState<InboxFilter>('all');
  const [page, setPage] = useState(1);

  const summaryQuery = useAutomationInboxSummary(enabled);
  const inboxQuery = useAutomationInbox({ filter, page, page_size: PAGE_SIZE }, enabled);

  const invalidateInbox = () =>
    Promise.all([
      queryClient.invalidateQueries({ queryKey: automationKeys.inboxes() }),
      queryClient.invalidateQueries({ queryKey: automationKeys.inboxSummary() }),
    ]);

  const markReadMutation = useMutation({
    mutationFn: (dispatchId: string) => automationApi.markDispatchRead(dispatchId),
    onSuccess: invalidateInbox,
    onError: (error) => toast.error(error.message),
  });

  const markAllMutation = useMutation({
    mutationFn: () => automationApi.markAllInboxRead(),
    onSuccess: async () => {
      await invalidateInbox();
      toast.success('已全部标为已读');
    },
    onError: (error) => toast.error(error.message),
  });

  const items = inboxQuery.data?.items ?? [];
  const total = inboxQuery.data?.total ?? 0;
  const unreadCount = summaryQuery.data?.unread_count ?? 0;

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-3 border-b border-border px-5 py-3">
        <SegmentedControl<InboxFilter>
          value={filter}
          onChange={(next) => {
            setFilter(next);
            setPage(1);
          }}
          aria-label="任务通知筛选"
          options={FILTER_OPTIONS}
        />

        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={unreadCount === 0}
          loading={markAllMutation.isPending}
          onClick={() => markAllMutation.mutate()}
        >
          <CheckCheck className="size-3.5" />
          全部标为已读
        </Button>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto px-5 py-4">
        {inboxQuery.isPending ? (
          <div className="flex flex-col gap-3">
            <Skeleton className="h-24 w-full rounded-lg" />
            <Skeleton className="h-24 w-full rounded-lg" />
            <Skeleton className="h-24 w-full rounded-lg" />
          </div>
        ) : items.length === 0 ? (
          <div className="py-12">
            <EmptyState
              compact
              icon={<Bell className="size-6" />}
              description={
                filter === 'unread'
                  ? '暂无未读任务通知'
                  : filter === 'waiting_approval'
                    ? '暂无待确认的任务通知'
                    : filter === 'failed'
                      ? '暂无运行失败的任务通知'
                      : '暂无自动任务运行通知'
              }
            />
          </div>
        ) : (
          <div className="flex flex-col gap-3">
            {items.map((dispatch) => (
              <DispatchCard
                key={dispatch.id}
                dispatch={dispatch}
                showAutomationName
                markingRead={
                  markReadMutation.isPending && markReadMutation.variables === dispatch.id
                }
                onMarkRead={(id) => markReadMutation.mutate(id)}
                onSelectAutomation={(automationId) => {
                  onNavigateClose();
                  void navigate(`/automation/${automationId}`);
                }}
                onNavigate={onNavigateClose}
              />
            ))}
            <PaginationBar
              align="end"
              current={page}
              pageSize={PAGE_SIZE}
              total={total}
              onChange={(nextPage) => setPage(nextPage)}
              hideOnSinglePage
            />
          </div>
        )}
      </div>
    </div>
  );
}
