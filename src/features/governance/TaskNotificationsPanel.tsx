import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Bell, Check, Loader2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import { automationApi, type AutomationDispatch, type InboxFilter } from '@/api/automations';
import { EmptyState } from '@/components/EmptyState';
import { PageFilters } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import {
  automationKeys,
  useAutomationInbox,
  useAutomationInboxSummary,
} from '@/features/automations/queries';
import {
  DISPATCH_REASON_LABELS,
  DISPATCH_STATE_META,
  TRIGGER_SOURCE_LABELS,
} from '@/features/automations/schedule';
import { cn } from '@/lib/utils';
import { formatDuration, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';

const PAGE_SIZE = 20;

type DateGroupKey = 'today' | 'yesterday' | 'earlier';

const DATE_GROUP_LABELS: Record<DateGroupKey, string> = {
  today: '今天',
  yesterday: '昨天',
  earlier: '更早',
};

const DATE_GROUP_ORDER: readonly DateGroupKey[] = ['today', 'yesterday', 'earlier'];

/** 消息中心「任务通知」面板：展示自动任务运行状态、自然日期分组与恢复/跳转入口。 */
export function TaskNotificationsPanel() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [filter, setFilter] = useState<InboxFilter>('all');
  const [keyword, setKeyword] = useState('');
  const [page, setPage] = useState(1);

  const summaryQuery = useAutomationInboxSummary(true);
  const allCountQuery = useAutomationInbox({ filter: 'all', page: 1, page_size: 1 }, true);
  const failedCountQuery = useAutomationInbox({ filter: 'failed', page: 1, page_size: 1 }, true);
  const inboxQuery = useAutomationInbox({ filter, page, page_size: PAGE_SIZE }, true);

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

  const rawItems = inboxQuery.data?.items;
  const total = inboxQuery.data?.total ?? 0;

  const filterOptions: SegmentedOption<InboxFilter>[] = [
    {
      value: 'all',
      label: renderFilterLabel('全部', allCountQuery.data?.total),
    },
    {
      value: 'unread',
      label: renderFilterLabel('未读', summaryQuery.data?.unread_count),
    },
    {
      value: 'waiting_approval',
      label: renderFilterLabel('待确认', summaryQuery.data?.waiting_approval_count),
    },
    {
      value: 'failed',
      label: renderFilterLabel('失败', failedCountQuery.data?.total),
    },
  ];

  const items = useMemo(() => {
    const list = rawItems ?? [];
    if (!keyword.trim()) return list;
    return list.filter((dispatch) =>
      matchesKeyword(
        keyword,
        dispatch.automation_name,
        dispatch.project_name,
        dispatch.result_summary,
        dispatch.error_message,
      ),
    );
  }, [rawItems, keyword]);

  const groupedItems = useMemo(() => groupDispatchesByDate(items), [items]);

  const handleOpenRoute = (dispatch: AutomationDispatch, path: string) => {
    if (!dispatch.is_read) {
      markReadMutation.mutate(dispatch.id);
    }
    void navigate(path);
  };

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        <SegmentedControl<InboxFilter>
          value={filter}
          onChange={(next) => {
            setFilter(next);
            setPage(1);
          }}
          aria-label="任务通知筛选"
          options={filterOptions}
        />

        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索任务名称或结果摘要"
          className="w-full sm:w-64"
        />
      </PageFilters>

      {inboxQuery.isPending ? (
        <div className="flex flex-col gap-3">
          <Skeleton className="h-24 w-full rounded-xl" />
          <Skeleton className="h-24 w-full rounded-xl" />
          <Skeleton className="h-24 w-full rounded-xl" />
        </div>
      ) : items.length === 0 ? (
        <div className="rounded-xl border border-border bg-card py-16">
          <EmptyState
            compact
            icon={<Bell className="size-6" />}
            description={
              keyword.trim()
                ? '没有匹配的任务通知'
                : filter === 'unread'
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
        <div className="flex flex-col gap-6">
          {groupedItems.map((group) => (
            <section key={group.key} className="flex flex-col gap-3">
              <h3 className="text-xs font-medium text-muted-foreground">{group.label}</h3>
              <div className="flex flex-col gap-3">
                {group.items.map((dispatch) => (
                  <TaskNotificationCard
                    key={dispatch.id}
                    dispatch={dispatch}
                    markingRead={
                      markReadMutation.isPending && markReadMutation.variables === dispatch.id
                    }
                    onMarkRead={(id) => markReadMutation.mutate(id)}
                    onOpenAutomation={() =>
                      handleOpenRoute(dispatch, `/automation/${dispatch.automation_id}`)
                    }
                    onOpenSession={() => {
                      if (dispatch.session_id) {
                        handleOpenRoute(dispatch, `/chat/${dispatch.session_id}`);
                      }
                    }}
                  />
                ))}
              </div>
            </section>
          ))}

          <PaginationBar
            align="end"
            current={page}
            pageSize={PAGE_SIZE}
            total={total}
            onChange={setPage}
            hideOnSinglePage
          />
        </div>
      )}
    </div>
  );
}

function renderFilterLabel(label: string, count?: number) {
  return (
    <span className="inline-flex items-center gap-1.5">
      <span>{label}</span>
      {count !== undefined && (
        <span className="text-xs text-muted-foreground tabular-nums">{count}</span>
      )}
    </span>
  );
}

function classifyLocalDateGroup(isoTime: string, now: Date): DateGroupKey {
  const date = new Date(isoTime);
  if (Number.isNaN(date.getTime())) return 'earlier';

  const startOfToday = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
  const startOfYesterday = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1).getTime();
  const targetDay = new Date(date.getFullYear(), date.getMonth(), date.getDate()).getTime();

  if (targetDay >= startOfToday) return 'today';
  if (targetDay >= startOfYesterday) return 'yesterday';
  return 'earlier';
}

function groupDispatchesByDate(items: AutomationDispatch[]) {
  const now = new Date();
  const buckets: Record<DateGroupKey, AutomationDispatch[]> = {
    today: [],
    yesterday: [],
    earlier: [],
  };

  for (const item of items) {
    buckets[classifyLocalDateGroup(item.triggered_at, now)].push(item);
  }

  return DATE_GROUP_ORDER.filter((key) => buckets[key].length > 0).map((key) => ({
    key,
    label: DATE_GROUP_LABELS[key],
    items: buckets[key],
  }));
}

interface NotificationCardProps {
  dispatch: AutomationDispatch;
  markingRead: boolean;
  onMarkRead: (id: string) => void;
  onOpenAutomation: () => void;
  onOpenSession: () => void;
}

function TaskNotificationCard({
  dispatch,
  markingRead,
  onMarkRead,
  onOpenAutomation,
  onOpenSession,
}: NotificationCardProps) {
  const stateMeta = DISPATCH_STATE_META[dispatch.dispatch_state];
  const durationLabel = formatDispatchDuration(dispatch.triggered_at, dispatch.finished_at);

  const bodyText =
    dispatch.result_summary ||
    dispatch.error_message ||
    (dispatch.reason_code
      ? (DISPATCH_REASON_LABELS[dispatch.reason_code] ?? dispatch.reason_code)
      : null);

  const isErrorTone =
    !dispatch.result_summary &&
    (dispatch.dispatch_state === 'failed' || dispatch.dispatch_state === 'missed');

  const isWaitingApproval = dispatch.dispatch_state === 'waiting_approval';
  const isFailureLike =
    dispatch.dispatch_state === 'failed' || dispatch.dispatch_state === 'missed';

  return (
    <article
      className={cn(
        'flex flex-col gap-3 rounded-xl border border-border bg-card p-4 transition-colors hover:border-[var(--nw-primary-border)]',
        !dispatch.is_read && 'border-[var(--nw-primary-border)] bg-[var(--nw-surface-muted)]',
      )}
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {!dispatch.is_read && (
            <span
              className="size-2 shrink-0 rounded-full bg-primary"
              aria-label="未读"
              title="未读"
            />
          )}
          <button
            type="button"
            onClick={onOpenAutomation}
            className="max-w-72 cursor-pointer truncate text-sm font-medium text-foreground transition-colors hover:text-primary focus-visible:underline focus-visible:outline-none"
          >
            {dispatch.automation_name}
          </button>
          <Badge variant="secondary" className="font-normal text-muted-foreground">
            {TRIGGER_SOURCE_LABELS[dispatch.trigger_source]}
          </Badge>
          {dispatch.project_name && (
            <Badge variant="outline" className="border-border font-normal text-muted-foreground">
              {dispatch.project_name}
            </Badge>
          )}
        </div>

        <Badge variant="outline" className={cn('shrink-0', stateMeta.badgeClass)}>
          {stateMeta.active && (
            <Loader2 className="size-3 animate-spin motion-reduce:animate-none" />
          )}
          {stateMeta.label}
        </Badge>
      </div>

      {bodyText && (
        <p
          className={cn(
            'line-clamp-3 text-ui leading-relaxed break-words',
            isErrorTone ? 'text-[var(--nw-error)]' : 'text-muted-foreground',
          )}
        >
          {bodyText}
        </p>
      )}

      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3 text-xs text-[var(--nw-text-tertiary)] tabular-nums">
          <span>{formatTime(dispatch.triggered_at)}</span>
          {durationLabel && <span>{durationLabel}</span>}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {!dispatch.is_read && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              disabled={markingRead}
              onClick={() => onMarkRead(dispatch.id)}
            >
              <Check className="size-3.5" />
              标为已读
            </Button>
          )}

          {isWaitingApproval ? (
            <>
              <Button type="button" variant="outline" size="xs" onClick={onOpenAutomation}>
                查看任务
              </Button>
              {dispatch.session_id && (
                <Button type="button" size="xs" onClick={onOpenSession}>
                  {dispatch.pending_interrupt_kind === 'tool_approval'
                    ? '处理授权'
                    : dispatch.pending_interrupt_kind === 'tool_reconciliation'
                      ? '前往核对'
                      : '前往确认'}
                </Button>
              )}
            </>
          ) : isFailureLike ? (
            <>
              {dispatch.session_id && (
                <Button type="button" variant="outline" size="xs" onClick={onOpenSession}>
                  查看对话
                </Button>
              )}
              <Button type="button" size="xs" onClick={onOpenAutomation}>
                检查并恢复
              </Button>
            </>
          ) : (
            <>
              <Button type="button" variant="outline" size="xs" onClick={onOpenAutomation}>
                查看任务
              </Button>
              {dispatch.session_id && (
                <Button type="button" variant="outline" size="xs" onClick={onOpenSession}>
                  查看结果
                </Button>
              )}
            </>
          )}
        </div>
      </div>
    </article>
  );
}

function formatDispatchDuration(startedAt: string, finishedAt?: string | null): string {
  if (!finishedAt) return '进行中';
  const ms = new Date(finishedAt).getTime() - new Date(startedAt).getTime();
  if (!Number.isFinite(ms) || ms < 0) return '';
  return `耗时 ${formatDuration(ms)}`;
}
