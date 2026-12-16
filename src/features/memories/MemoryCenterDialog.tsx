import { Brain, Plus, Search, Sparkles } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { MemoryFormDialog, type MemoryFormState } from './MemoryFormDialog';
import {
  buildMemoryKindOptions,
  MemoryItemCard,
  resolveMemoryEmptyCopy,
  type MemoryKindFilter,
} from './MemoryItemCard';
import { MemoryRecallPreview } from './MemoryRecallPreview';
import { MemoryScopePolicyPopover } from './MemoryScopePolicyPopover';
import { MemoryScopeRail } from './MemoryScopeRail';
import { useMemoryList, useMemorySearch, useMemorySettings } from './queries';
import { EMPTY_DIMENSION_TITLES, useMemoryScopeNavigation } from './useMemoryScopeNavigation';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

type StateFilter = 'active' | 'pending_review';

const PAGE_SIZE = 50;
const SEARCH_DEBOUNCE_MS = 280;

export function MemoryCenterDialog({ open, onOpenChange }: Props) {
  const [stateFilter, setStateFilter] = useState<StateFilter>('active');
  const [kindFilter, setKindFilter] = useState<MemoryKindFilter>('all');
  const [searchText, setSearchText] = useState('');
  const [debouncedQuery, setDebouncedQuery] = useState('');
  const [recallMode, setRecallMode] = useState(false);
  const [page, setPage] = useState(1);
  const [formState, setFormState] = useState<MemoryFormState | null>(null);

  useEffect(() => {
    const timer = window.setTimeout(() => setDebouncedQuery(searchText.trim()), SEARCH_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [searchText]);

  const resetScopeFilters = useCallback(() => {
    setPage(1);
    setKindFilter('all');
  }, []);

  const nav = useMemoryScopeNavigation({ open, onScopeChanged: resetScopeFilters });
  const { overview, resolvedScope, scopeQuery } = nav;
  const canManage = resolvedScope?.canManage ?? false;
  const effectiveState: StateFilter = canManage ? stateFilter : 'active';

  const listParams = useMemo(() => {
    if (!scopeQuery) return null;
    return {
      ...scopeQuery,
      state: effectiveState,
      kind: kindFilter === 'all' ? undefined : kindFilter,
      q: debouncedQuery || undefined,
      page,
      page_size: PAGE_SIZE,
    };
  }, [debouncedQuery, effectiveState, kindFilter, page, scopeQuery]);

  const effectiveRecallQuery = recallMode ? debouncedQuery : '';
  const searchParams = useMemo(() => {
    if (!scopeQuery || !recallMode || !effectiveRecallQuery) return null;
    return { ...scopeQuery, q: effectiveRecallQuery };
  }, [effectiveRecallQuery, recallMode, scopeQuery]);

  const listQuery = useMemoryList(listParams, open && !recallMode);
  const searchQuery = useMemorySearch(searchParams, open && recallMode);
  const settingsQuery = useMemorySettings(resolvedScope?.target ?? null, open);

  const items = listQuery.data?.items ?? [];
  const totalItems = listQuery.data?.total ?? 0;
  const activeCount = resolvedScope?.overviewItem?.active_count ?? 0;
  const pendingCount = canManage ? (resolvedScope?.overviewItem?.pending_review_count ?? 0) : 0;
  const kindOptions = useMemo(
    () =>
      buildMemoryKindOptions(
        effectiveState,
        debouncedQuery,
        resolvedScope?.overviewItem?.by_kind,
        pendingCount,
      ),
    [debouncedQuery, effectiveState, pendingCount, resolvedScope?.overviewItem?.by_kind],
  );

  const hasFilterQuery = Boolean(debouncedQuery || searchText.trim());
  const emptyCopy = resolveMemoryEmptyCopy(hasFilterQuery, effectiveState, canManage);

  const openCreateForm = () => {
    if (!resolvedScope) return;
    setFormState({
      mode: 'create',
      scope: resolvedScope.target,
      scopeLabel: resolvedScope.label,
      defaultKind: kindFilter === 'all' ? 'preference' : kindFilter,
    });
  };

  const stateTabs = canManage
    ? [
        { key: 'active' as const, label: '生效中', count: activeCount, warn: false },
        {
          key: 'pending_review' as const,
          label: '待确认',
          count: pendingCount,
          warn: pendingCount > 0,
        },
      ]
    : [{ key: 'active' as const, label: '生效中', count: activeCount, warn: false }];

  return (
    <>
      <Dialog open={open} onOpenChange={onOpenChange}>
        <DialogContent className="flex h-[min(86vh,740px)] flex-col gap-0 overflow-hidden p-0 sm:max-w-4xl">
          <DialogHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="flex items-center gap-3">
                <span className="inline-flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
                  <Brain className="size-5" />
                </span>
                <div>
                  <DialogTitle className="text-base font-semibold">记忆管理</DialogTitle>
                  <DialogDescription className="sr-only">
                    按个人、AI员工、项目工作区与协作群管理长期记忆与召回策略
                  </DialogDescription>
                </div>
              </div>
              {overview && (
                <div className="flex flex-wrap items-center gap-2 text-xs">
                  <Badge variant="secondary" className="tabular-nums">
                    生效 {overview.total_active}
                  </Badge>
                  <Badge variant="outline" className="tabular-nums">
                    常驻 {overview.total_pinned}
                  </Badge>
                  {overview.total_pending_review > 0 && (
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)] tabular-nums"
                    >
                      待确认 {overview.total_pending_review}
                    </Badge>
                  )}
                </div>
              )}
            </div>
          </DialogHeader>

          <div className="flex min-h-0 flex-1 flex-col md:flex-row">
            <MemoryScopeRail navigation={nav} />

            <div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
              {!resolvedScope ? (
                <div className="flex flex-1 items-center justify-center p-6">
                  <EmptyState
                    compact
                    icon={<Brain className="size-6" />}
                    title={EMPTY_DIMENSION_TITLES[nav.dimension]}
                    description="切换到其他归属维度查看或新增长期记忆"
                  />
                </div>
              ) : (
                <>
                  <div className="shrink-0 space-y-3 border-b border-border px-5 py-3.5">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex min-w-0 flex-wrap items-center gap-2">
                        <h3 className="truncate text-sm font-semibold text-foreground">
                          {resolvedScope.label}
                        </h3>
                        {!canManage && (
                          <Badge variant="outline" className="text-muted-foreground">
                            只读
                          </Badge>
                        )}
                        {settingsQuery.data && !settingsQuery.data.enabled && (
                          <Badge
                            variant="outline"
                            className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                          >
                            已停用读取
                          </Badge>
                        )}
                        {nav.dimension === 'project' && nav.activeProjectGroup && (
                          <Select
                            value={
                              nav.selectedProjectAgentId == null
                                ? 'all'
                                : String(nav.selectedProjectAgentId)
                            }
                            items={nav.projectAgentOptions}
                            onValueChange={(next) =>
                              nav.selectProjectAgent(!next || next === 'all' ? null : Number(next))
                            }
                          >
                            <SelectTrigger
                              size="sm"
                              aria-label="按 AI员工筛选项目记忆"
                              className="h-7 min-w-36 text-xs"
                            >
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent align="start">
                              {nav.projectAgentOptions.map((opt) => (
                                <SelectItem key={opt.value} value={opt.value}>
                                  {opt.label}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        )}
                      </div>

                      <div className="flex shrink-0 items-center gap-2">
                        <MemoryScopePolicyPopover
                          scope={resolvedScope.target}
                          canManage={canManage}
                          settings={settingsQuery.data}
                          loading={settingsQuery.isLoading}
                        />
                        {canManage && (
                          <Button size="sm" onClick={openCreateForm}>
                            <Plus className="size-4" />
                            新增记忆
                          </Button>
                        )}
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      {!recallMode && (
                        <div className="inline-flex items-center gap-1 rounded-lg bg-muted p-0.5">
                          {stateTabs.map((tab) => (
                            <button
                              key={tab.key}
                              type="button"
                              onClick={() => {
                                setStateFilter(tab.key);
                                setPage(1);
                              }}
                              className={cn(
                                'inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-md px-2.5 text-xs transition-colors',
                                effectiveState === tab.key
                                  ? 'bg-card font-medium text-foreground shadow-xs'
                                  : 'text-muted-foreground hover:text-foreground',
                              )}
                            >
                              <span>{tab.label}</span>
                              <span
                                className={cn(
                                  'tabular-nums',
                                  tab.warn
                                    ? 'inline-flex h-4 min-w-4 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1 text-[11px] font-medium text-[var(--nw-warning-strong)]'
                                    : 'text-[var(--nw-text-tertiary)]',
                                )}
                              >
                                {tab.count}
                              </span>
                            </button>
                          ))}
                        </div>
                      )}

                      <SearchInput
                        value={searchText}
                        onChange={(next) => {
                          setSearchText(next);
                          setPage(1);
                        }}
                        placeholder={
                          recallMode ? '输入对话问题，预览召回命中与得分...' : '检索主题或内容...'
                        }
                        className="min-w-44 flex-1"
                      />

                      <Button
                        type="button"
                        size="sm"
                        variant={recallMode ? 'default' : 'outline'}
                        onClick={() => setRecallMode((prev) => !prev)}
                      >
                        <Sparkles className="size-3.5" />
                        召回预览
                      </Button>
                    </div>

                    {!recallMode && (
                      <div className="no-scrollbar overflow-x-auto">
                        <SegmentedControl
                          size="sm"
                          value={kindFilter}
                          onChange={(next) => {
                            setKindFilter(next);
                            setPage(1);
                          }}
                          options={kindOptions}
                          aria-label="按记忆类别筛选"
                        />
                      </div>
                    )}
                  </div>

                  <div className="min-h-0 flex-1 overflow-y-auto px-5 py-4">
                    {recallMode ? (
                      <MemoryRecallPreview
                        query={searchText}
                        debouncedQuery={effectiveRecallQuery}
                        loading={searchQuery.isFetching}
                        result={searchQuery.data}
                        error={searchQuery.error}
                      />
                    ) : listQuery.isLoading ? (
                      <div className="space-y-3">
                        {[1, 2, 3].map((i) => (
                          <Skeleton key={i} className="h-28 w-full rounded-xl" />
                        ))}
                      </div>
                    ) : items.length === 0 ? (
                      <EmptyState
                        compact
                        icon={
                          hasFilterQuery ? (
                            <Search className="size-6" />
                          ) : (
                            <Brain className="size-6" />
                          )
                        }
                        title={emptyCopy.title}
                        description={emptyCopy.description}
                        action={
                          canManage &&
                          effectiveState === 'active' &&
                          !hasFilterQuery && (
                            <Button size="sm" onClick={openCreateForm}>
                              <Plus className="size-4" />
                              新增记忆
                            </Button>
                          )
                        }
                      />
                    ) : (
                      <div className="space-y-3">
                        {items.map((item) => (
                          <MemoryItemCard
                            key={item.id}
                            item={item}
                            scopeLabel={resolvedScope.label}
                            canManage={canManage}
                            onOpenForm={setFormState}
                          />
                        ))}
                        <PaginationBar
                          current={page}
                          pageSize={PAGE_SIZE}
                          total={totalItems}
                          hideOnSinglePage
                          size="sm"
                          onChange={setPage}
                          className="pt-2"
                        />
                      </div>
                    )}
                  </div>
                </>
              )}
            </div>
          </div>
        </DialogContent>
      </Dialog>

      <MemoryFormDialog state={formState} onClose={() => setFormState(null)} />
    </>
  );
}
