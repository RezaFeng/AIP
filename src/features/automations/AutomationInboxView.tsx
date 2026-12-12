import { CheckCheck, Inbox } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { automationApi, type InboxFilter } from '@/api/automations';
import { EmptyState } from '@/components/EmptyState';
import { PageFilters } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { useAction } from '@/hooks/useAction';
import { DispatchCard } from './DispatchCard';
import { useAutomationInbox, useRefreshAutomations } from './queries';

const PAGE_SIZE = 20;

interface Props {
  active: boolean;
  onSelectAutomation: (automationId: string) => void;
}

export function AutomationInboxView({ active, onSelectAutomation }: Props) {
  const [filter, setFilter] = useState<InboxFilter>('all');
  const [page, setPage] = useState(1);

  const inboxQuery = useAutomationInbox({ filter, page, page_size: PAGE_SIZE }, active);
  const refresh = useRefreshAutomations();
  const { run, pending } = useAction(refresh);

  const data = inboxQuery.data;
  const unreadCount = data?.unread_count ?? 0;
  const waitingCount = data?.waiting_approval_count ?? 0;

  const handleMarkRead = async (dispatchId: string) => {
    try {
      await automationApi.markDispatchRead(dispatchId);
      await refresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '标记已读失败');
    }
  };

  return (
    <div className="flex flex-col gap-4">
      <PageFilters className="justify-between">
        <SegmentedControl<InboxFilter>
          aria-label="收件箱筛选"
          value={filter}
          onChange={(next) => {
            setFilter(next);
            setPage(1);
          }}
          options={[
            { value: 'all', label: '全部' },
            { value: 'unread', label: unreadCount > 0 ? `未读 (${unreadCount})` : '未读' },
            {
              value: 'waiting_approval',
              label: waitingCount > 0 ? `待审批 (${waitingCount})` : '待审批',
            },
            { value: 'failed', label: '异常' },
          ]}
        />

        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={unreadCount === 0 || pending}
          onClick={() => void run(automationApi.markAllInboxRead, '已全部标为已读')}
        >
          <CheckCheck className="size-4" />
          全部标为已读
        </Button>
      </PageFilters>

      {inboxQuery.isLoading ? (
        <div className="flex flex-col gap-3">
          <Skeleton className="h-28 w-full" />
          <Skeleton className="h-28 w-full" />
          <Skeleton className="h-28 w-full" />
        </div>
      ) : (data?.items.length ?? 0) === 0 ? (
        <EmptyState
          icon={<Inbox className="size-6" />}
          title={filter === 'all' ? '暂无运行记录' : '当前筛选下无记录'}
          action={
            filter !== 'all' ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => {
                  setFilter('all');
                  setPage(1);
                }}
              >
                查看全部
              </Button>
            ) : undefined
          }
        />
      ) : (
        <div className="flex flex-col gap-3">
          {data!.items.map((dispatch) => (
            <DispatchCard
              key={dispatch.id}
              dispatch={dispatch}
              showAutomationName
              onSelectAutomation={onSelectAutomation}
              onMarkRead={(id) => void handleMarkRead(id)}
            />
          ))}
          <PaginationBar
            className="pt-2"
            hideOnSinglePage
            current={page}
            pageSize={PAGE_SIZE}
            total={data!.total}
            onChange={(nextPage) => setPage(nextPage)}
          />
        </div>
      )}
    </div>
  );
}
