import {
  AlertTriangle,
  CalendarClock,
  CheckCircle2,
  Clock,
  ExternalLink,
  PauseCircle,
  Plus,
  Repeat,
  Users,
  Webhook,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import type { Automation, AutomationState, AutomationTriggerType } from '@/api/automations';
import { breakpoints } from '@/app/breakpoints';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PageFilters, PageHeader } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { SpaceAutomationDetailTab } from '@/features/chat/collab/SpaceAutomationDetailTab';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { AutomationDetailPanel } from './AutomationDetailPanel';
import { AutomationInboxView } from './AutomationInboxView';
import { CreateAutomationSheet } from './CreateAutomationSheet';
import { useAutomationInboxSummary, useAutomationsList } from './queries';
import { AUTOMATION_STATE_META, TRIGGER_TYPE_LABELS } from './schedule';
import { WebhookSecretDialog, type WebhookSecretPayload } from './WebhookSecretDialog';

type AutomationsView = 'personal' | 'space' | 'inbox';
type StateFilter = 'all' | AutomationState;
type TriggerFilter = 'all' | AutomationTriggerType;

const PAGE_SIZE = 20;

const STATE_OPTIONS: { value: StateFilter; label: string }[] = [
  { value: 'active', label: '已开启' },
  { value: 'paused', label: '已暂停' },
  { value: 'completed', label: '已结束' },
  { value: 'all', label: '全部' },
];

const TRIGGER_FILTER_OPTIONS: { value: TriggerFilter; label: string }[] = [
  { value: 'all', label: '全部触发' },
  { value: 'cron', label: TRIGGER_TYPE_LABELS.cron },
  { value: 'interval', label: TRIGGER_TYPE_LABELS.interval },
  { value: 'once', label: TRIGGER_TYPE_LABELS.once },
  { value: 'webhook', label: TRIGGER_TYPE_LABELS.webhook },
];

function formatItemSummary(item: Automation): string {
  const parts: string[] = [item.schedule_summary];
  if (item.state === 'active' && item.next_run_at) {
    parts.push(`下次运行：${formatTime(item.next_run_at)}`);
  } else if (item.state === 'completed' && item.last_triggered_at) {
    parts.push(`已于 ${formatTime(item.last_triggered_at)} 完成`);
  } else if (item.last_triggered_at) {
    parts.push(`最近运行：${formatTime(item.last_triggered_at)}`);
  }
  if (item.agent_name) {
    parts.push(item.agent_name);
  }
  if (item.owner_name) {
    parts.push(item.owner_name);
  }
  return parts.join(' · ');
}

function AutomationRowIcon({ item }: { item: Automation }) {
  if (item.waiting_approval_count > 0 || item.pause_reason === 'agent_deleted') {
    return <AlertTriangle className="size-4 shrink-0 text-[var(--nw-warning)]" />;
  }
  if (item.pause_reason === 'consecutive_failures') {
    return <AlertTriangle className="size-4 shrink-0 text-[var(--nw-error)]" />;
  }
  if (item.state === 'paused') {
    return <PauseCircle className="size-4 shrink-0 text-muted-foreground" />;
  }
  if (item.state === 'completed') {
    return <CheckCircle2 className="size-4 shrink-0 text-muted-foreground" />;
  }
  if (item.trigger_type === 'webhook') {
    return <Webhook className="size-4 shrink-0 text-primary" />;
  }
  if (item.trigger_type === 'interval') {
    return <Repeat className="size-4 shrink-0 text-primary" />;
  }
  if (item.trigger_type === 'once') {
    return <CalendarClock className="size-4 shrink-0 text-primary" />;
  }
  return <Clock className="size-4 shrink-0 text-primary" />;
}

export function AutomationsPage() {
  const navigate = useNavigate();
  const { automationId } = useParams<{ automationId?: string }>();
  const isLaptopUp = useMinWidth(breakpoints.laptop);

  const [view, setView] = useState<AutomationsView>('personal');
  const [selectedSpaceItem, setSelectedSpaceItem] = useState<{
    id: string;
    spaceId: string;
    title: string;
    item?: Automation;
  } | null>(null);
  const [stateFilter, setStateFilter] = useState<StateFilter>('all');
  const [triggerFilter, setTriggerFilter] = useState<TriggerFilter>('all');
  const [keyword, setKeyword] = useState('');
  const [debouncedKeyword, setDebouncedKeyword] = useState('');
  const [page, setPage] = useState(1);

  const [createOpen, setCreateOpen] = useState(false);
  const [createKey, setCreateKey] = useState(0);
  const [secretPayload, setSecretPayload] = useState<WebhookSecretPayload | null>(null);
  const [detailDirty, setDetailDirty] = useState(false);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
      setPage(1);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const listQuery = useAutomationsList({
    scope: view === 'space' ? 'space' : 'personal',
    state: stateFilter === 'all' ? undefined : stateFilter,
    trigger_type: triggerFilter === 'all' ? undefined : triggerFilter,
    q: debouncedKeyword || undefined,
    page,
    page_size: PAGE_SIZE,
  });

  const inboxSummaryQuery = useAutomationInboxSummary();
  const attentionCount = inboxSummaryQuery.data?.attention_count ?? 0;

  const confirmDiscardIfDirty = async () => {
    if (!detailDirty) return true;
    const ok = await confirmDialog({
      title: '放弃未保存的修改？',
      description: '当前规则有尚未保存的更改，离开后将丢失这些修改。',
      confirmText: '放弃修改',
      destructive: true,
    });
    if (ok) setDetailDirty(false);
    return ok;
  };

  const selectAutomation = async (id: string) => {
    if (id === automationId && view === 'personal') return;
    if (!(await confirmDiscardIfDirty())) return;
    setSelectedSpaceItem(null);
    setView('personal');
    void navigate(`/automation/${id}`);
  };

  const closeDetail = async () => {
    if (view === 'space') {
      setSelectedSpaceItem(null);
      return;
    }
    if (!automationId) return;
    if (!(await confirmDiscardIfDirty())) return;
    void navigate('/automation');
  };

  const hasFilters = stateFilter !== 'all' || triggerFilter !== 'all' || Boolean(keyword.trim());
  const isListView = view === 'personal' || view === 'space';
  const showPersonalDetail = view === 'personal' && Boolean(automationId);
  const showSpaceDetail = view === 'space' && Boolean(selectedSpaceItem);
  const hasActiveDetail = showPersonalDetail || showSpaceDetail;

  return (
    <div className="relative flex h-full min-h-0 w-full overflow-hidden">
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <div className="mx-auto flex w-full max-w-[1440px] shrink-0 flex-col gap-4 px-4 pt-4 md:px-8 md:pt-8">
          <PageHeader
            title="自动任务"
            actions={
              view !== 'space' ? (
                <Button
                  type="button"
                  onClick={() => {
                    setCreateKey((k) => k + 1);
                    setCreateOpen(true);
                  }}
                >
                  <Plus className="size-4" />
                  新建
                </Button>
              ) : undefined
            }
          />

          <Tabs
            value={view}
            onValueChange={(next) => {
              const target = next as AutomationsView;
              if (target === view) return;
              void (async () => {
                if (!(await confirmDiscardIfDirty())) return;
                setView(target);
                setPage(1);
                if (target === 'space') {
                  if (automationId) void navigate('/automation');
                } else {
                  setSelectedSpaceItem(null);
                }
              })();
            }}
          >
            <TabsList variant="line">
              <TabsTrigger value="personal">个人任务</TabsTrigger>
              <TabsTrigger value="space">协作群任务</TabsTrigger>
              <TabsTrigger value="inbox">
                运行收件箱
                {attentionCount > 0 && (
                  <Badge
                    variant="outline"
                    className={cn(
                      'ml-0.5 h-5 min-w-5 px-1.5 text-xs',
                      (inboxSummaryQuery.data?.waiting_approval_count ?? 0) > 0
                        ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                        : 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
                    )}
                  >
                    {attentionCount}
                  </Badge>
                )}
              </TabsTrigger>
            </TabsList>
          </Tabs>
        </div>

        <div className="min-h-0 flex-1 overflow-y-auto">
          <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-4 px-4 py-4 md:px-8 md:py-5">
            {isListView ? (
              <>
                <PageFilters>
                  <SegmentedControl<StateFilter>
                    aria-label="任务状态筛选"
                    value={stateFilter}
                    options={STATE_OPTIONS}
                    onChange={(next) => {
                      setStateFilter(next);
                      setPage(1);
                    }}
                  />

                  <Select
                    value={triggerFilter}
                    items={TRIGGER_FILTER_OPTIONS}
                    onValueChange={(val) => {
                      if (!val) return;
                      setTriggerFilter(val as TriggerFilter);
                      setPage(1);
                    }}
                  >
                    <SelectTrigger size="sm" aria-label="触发方式筛选" className="w-[132px]">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent align="start">
                      {TRIGGER_FILTER_OPTIONS.map((opt) => (
                        <SelectItem key={opt.value} value={opt.value}>
                          {opt.label}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>

                  <SearchInput
                    value={keyword}
                    onChange={setKeyword}
                    placeholder={view === 'space' ? '搜索协作群自动任务' : '搜索自动任务'}
                    className="min-w-[200px] flex-1"
                  />
                </PageFilters>

                {listQuery.isLoading ? (
                  <div className="flex flex-col gap-2">
                    <Skeleton className="h-[72px] w-full rounded-lg" />
                    <Skeleton className="h-[72px] w-full rounded-lg" />
                    <Skeleton className="h-[72px] w-full rounded-lg" />
                  </div>
                ) : (listQuery.data?.items.length ?? 0) === 0 ? (
                  <EmptyState
                    icon={
                      view === 'space' ? <Users className="size-6" /> : <Clock className="size-6" />
                    }
                    title={
                      hasFilters
                        ? view === 'space'
                          ? '没有匹配的协作群自动任务'
                          : '没有匹配的自动任务'
                        : view === 'space'
                          ? '还没有协作群自动任务'
                          : '还没有自动任务'
                    }
                    description={
                      hasFilters
                        ? '可调整状态、触发方式或搜索关键词重试。'
                        : view === 'space'
                          ? '在协作群的「自动任务」面板中创建后，可在此统一查看与管理。'
                          : '创建定时或 Webhook 触发任务，让 AI员工自动按计划完成工作。'
                    }
                    action={
                      hasFilters ? (
                        <Button
                          type="button"
                          variant="outline"
                          onClick={() => {
                            setStateFilter('all');
                            setTriggerFilter('all');
                            setKeyword('');
                            setPage(1);
                          }}
                        >
                          重置筛选
                        </Button>
                      ) : view === 'space' ? (
                        <Button
                          type="button"
                          variant="outline"
                          onClick={() => void navigate('/chat')}
                        >
                          前往对话协作
                        </Button>
                      ) : (
                        <Button
                          type="button"
                          onClick={() => {
                            setCreateKey((k) => k + 1);
                            setCreateOpen(true);
                          }}
                        >
                          <Plus className="size-4" />
                          新建自动任务
                        </Button>
                      )
                    }
                  />
                ) : (
                  <>
                    <div className="flex flex-col gap-1">
                      {listQuery.data!.items.map((item) => {
                        const isSpaceRow = view === 'space' || item.scope === 'space';
                        const selected = isSpaceRow
                          ? selectedSpaceItem?.id === item.id
                          : item.id === automationId;
                        const stateMeta = AUTOMATION_STATE_META[item.state];

                        const handleSelectRow = () => {
                          if (isSpaceRow && item.space_id) {
                            setSelectedSpaceItem({
                              id: item.id,
                              spaceId: item.space_id,
                              title: item.name,
                              item,
                            });
                            return;
                          }
                          void selectAutomation(item.id);
                        };

                        return (
                          <div
                            key={item.id}
                            className={cn(
                              'flex w-full items-center gap-2 rounded-lg transition-colors',
                              selected
                                ? 'bg-[var(--nw-nav-active-bg)]'
                                : 'hover:bg-[var(--nw-surface-muted)]',
                            )}
                          >
                            <button
                              type="button"
                              onClick={handleSelectRow}
                              aria-current={selected ? 'true' : undefined}
                              className="flex min-w-0 flex-1 cursor-pointer items-center justify-between gap-4 rounded-lg px-4 py-3.5 text-left focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                            >
                              <div className="flex min-w-0 flex-1 items-start gap-3">
                                <div className="mt-0.5">
                                  <AutomationRowIcon item={item} />
                                </div>
                                <div className="flex min-w-0 flex-1 flex-col gap-1">
                                  <div className="flex flex-wrap items-center gap-2">
                                    <span className="truncate text-sm font-medium text-foreground">
                                      {item.name}
                                    </span>
                                    {isSpaceRow && item.space_title && (
                                      <Badge
                                        variant="outline"
                                        className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                                      >
                                        {item.space_title}
                                      </Badge>
                                    )}
                                    {item.active_run_id && (
                                      <Badge
                                        variant="outline"
                                        className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
                                      >
                                        运行中
                                      </Badge>
                                    )}
                                    {item.waiting_approval_count > 0 && (
                                      <Badge
                                        variant="outline"
                                        className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                                      >
                                        待审批 {item.waiting_approval_count}
                                      </Badge>
                                    )}
                                    {item.pause_reason === 'consecutive_failures' && (
                                      <Badge
                                        variant="outline"
                                        className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]"
                                      >
                                        连续失败暂停
                                      </Badge>
                                    )}
                                    {item.pause_reason === 'agent_deleted' && (
                                      <Badge
                                        variant="outline"
                                        className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                                      >
                                        AI员工已删除
                                      </Badge>
                                    )}
                                    {item.unread_count > 0 && item.waiting_approval_count === 0 && (
                                      <span
                                        className="size-2 shrink-0 rounded-full bg-primary"
                                        title={`${item.unread_count} 条未读运行记录`}
                                      />
                                    )}
                                  </div>
                                  <span className="truncate text-xs text-muted-foreground">
                                    {formatItemSummary(item)}
                                  </span>
                                </div>
                              </div>

                              <span
                                className={cn(
                                  'shrink-0 text-xs font-medium',
                                  item.pause_reason === 'consecutive_failures'
                                    ? 'text-[var(--nw-error)]'
                                    : stateMeta.textClass,
                                )}
                              >
                                {stateMeta.label}
                              </span>
                            </button>

                            {isSpaceRow && item.space_id && (
                              <Button
                                type="button"
                                variant="ghost"
                                size="xs"
                                onClick={() => void navigate(`/chat/spaces/${item.space_id}`)}
                                className="mr-3 shrink-0 gap-1 text-muted-foreground hover:text-[var(--nw-type-accent)]"
                              >
                                进入协作群
                                <ExternalLink className="size-3" />
                              </Button>
                            )}
                          </div>
                        );
                      })}
                    </div>

                    <PaginationBar
                      className="pt-2"
                      hideOnSinglePage
                      current={page}
                      pageSize={PAGE_SIZE}
                      total={listQuery.data!.total}
                      onChange={(nextPage) => setPage(nextPage)}
                    />
                  </>
                )}
              </>
            ) : (
              <AutomationInboxView
                active={view === 'inbox'}
                onSelectAutomation={(id) => void selectAutomation(id)}
              />
            )}
          </div>
        </div>
      </div>

      {isLaptopUp && hasActiveDetail && (
        <aside className="h-full min-h-0 w-[500px] shrink-0 overflow-hidden border-l border-border bg-background xl:w-[540px]">
          {showSpaceDetail && selectedSpaceItem ? (
            <SpaceAutomationDetailTab
              key={selectedSpaceItem.id}
              spaceId={selectedSpaceItem.spaceId}
              automationId={selectedSpaceItem.id}
              automation={selectedSpaceItem.item}
              fallbackTitle={selectedSpaceItem.title}
              onBack={() => setSelectedSpaceItem(null)}
              onDeleted={() => setSelectedSpaceItem(null)}
              onEnterSpace={(sid) => void navigate(`/chat/spaces/${sid}`)}
            />
          ) : (
            automationId && (
              <AutomationDetailPanel
                key={automationId}
                automationId={automationId}
                onClose={() => void closeDetail()}
                onDeleted={() => void navigate('/automation', { replace: true })}
                onWebhookSecret={setSecretPayload}
                onDirtyChange={setDetailDirty}
              />
            )
          )}
        </aside>
      )}

      {!isLaptopUp && (
        <Sheet
          open={hasActiveDetail}
          onOpenChange={(open) => {
            if (!open) void closeDetail();
          }}
        >
          <SheetContent
            side="right"
            showCloseButton={false}
            className="w-full gap-0 p-0 sm:max-w-[540px]"
          >
            <SheetTitle className="sr-only">自动任务详情</SheetTitle>
            <SheetDescription className="sr-only">编辑自动任务规则与查看运行记录</SheetDescription>
            {showSpaceDetail && selectedSpaceItem ? (
              <SpaceAutomationDetailTab
                key={selectedSpaceItem.id}
                spaceId={selectedSpaceItem.spaceId}
                automationId={selectedSpaceItem.id}
                automation={selectedSpaceItem.item}
                fallbackTitle={selectedSpaceItem.title}
                onBack={() => setSelectedSpaceItem(null)}
                onDeleted={() => setSelectedSpaceItem(null)}
                onEnterSpace={(sid) => void navigate(`/chat/spaces/${sid}`)}
              />
            ) : (
              automationId && (
                <AutomationDetailPanel
                  key={automationId}
                  automationId={automationId}
                  onClose={() => void closeDetail()}
                  onDeleted={() => void navigate('/automation', { replace: true })}
                  onWebhookSecret={setSecretPayload}
                  onDirtyChange={setDetailDirty}
                />
              )
            )}
          </SheetContent>
        </Sheet>
      )}

      <CreateAutomationSheet
        open={createOpen}
        sessionKey={createKey}
        onOpenChange={setCreateOpen}
        onCreated={(created) => {
          setSelectedSpaceItem(null);
          setView('personal');
          void navigate(`/automation/${created.id}`);
          if (created.webhook_secret && created.webhook) {
            setSecretPayload({
              automationName: created.name,
              webhook: created.webhook,
              secret: created.webhook_secret,
            });
          }
        }}
      />

      <WebhookSecretDialog payload={secretPayload} onClose={() => setSecretPayload(null)} />
    </div>
  );
}
