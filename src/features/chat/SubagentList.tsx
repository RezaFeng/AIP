import { Bot, ChevronRight } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { terminalStates, type BlackboardSnapshot, type FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { blackboardIndicatorDotClass, BlackboardPanelView } from './PinnedBlackboard';
import {
  aggregateSubagentStatus,
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentThreadView,
  type SubagentTone,
} from './subagentStatus';
import type { SubagentTabTarget } from './Workspace';

type SubagentFilter = 'all' | 'warning' | 'running' | 'error' | 'success';
type SubagentPanelTab = SubagentFilter | 'blackboard';

const SUBAGENT_BATCH_SIZE = 20;

interface Props {
  threads: SubagentThreadView[];
  selectedThreadId?: string;
  onOpenSubagent: (target: SubagentTabTarget) => void;
  blackboard?: BlackboardSnapshot | null;
  isProjectSession?: boolean;
  onOpenSession?: (sessionId: string) => void;
  onOpenFile?: (file: FileRef) => void;
}

const CARD_TONE_CLASS: Record<SubagentTone, string> = {
  warning: 'border-[var(--nw-warning-border)] bg-card hover:bg-[var(--nw-warning-bg)]/40',
  running: 'border-[var(--nw-primary-border)] bg-card hover:bg-[var(--nw-primary-subtle)]/30',
  error: 'border-[var(--nw-error-border)] bg-card hover:bg-[var(--nw-error-bg)]/30',
  success: 'border-border bg-card hover:bg-muted/40',
  muted: 'border-border bg-card hover:bg-muted/40',
};

const ICON_TONE_CLASS: Record<SubagentTone, string> = {
  warning: 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]',
  running: 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-primary',
  error: 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
  success: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  muted: 'border-border bg-muted text-muted-foreground',
};

const CTA_TONE_CLASS: Record<SubagentTone, string> = {
  warning: 'text-[var(--nw-warning)]',
  running: 'text-primary',
  error: 'text-[var(--nw-error)]',
  success: 'text-muted-foreground',
  muted: 'text-muted-foreground',
};

function ctaText(tone: SubagentTone) {
  if (tone === 'warning') return '进入处理';
  if (tone === 'running') return '查看进度';
  return '查看对话';
}

/** 个人/项目对话右侧「协作成员」抽屉：标准线型 Tabs 筛选（含协作黑板分项）、白色卡片布局与窗口滚动加载。 */
export function SubagentList({
  threads,
  selectedThreadId,
  onOpenSubagent,
  blackboard,
  isProjectSession = false,
  onOpenSession,
  onOpenFile,
}: Props) {
  const [activeTab, setActiveTab] = useState<SubagentPanelTab>('all');
  const [filter, setFilter] = useState<SubagentFilter>('all');
  const [batch, setBatch] = useState<{ filter: SubagentFilter; limit: number }>({
    filter: 'all',
    limit: SUBAGENT_BATCH_SIZE,
  });

  const scrollRef = useRef<HTMLDivElement>(null);
  const sentinelRef = useRef<HTMLDivElement>(null);

  const agg = useMemo(() => aggregateSubagentStatus(threads), [threads]);

  const filtered = useMemo(() => {
    if (filter === 'all') return threads;
    return threads.filter(
      (thread) => subagentStateTone(thread.latest_state, thread.interrupt_kind) === filter,
    );
  }, [filter, threads]);

  const visibleLimit = batch.filter === filter ? batch.limit : SUBAGENT_BATCH_SIZE;
  const visible = useMemo(() => filtered.slice(0, visibleLimit), [filtered, visibleLimit]);
  const hasMore = visible.length < filtered.length;

  useEffect(() => {
    if (activeTab === 'blackboard') return;
    const root = scrollRef.current;
    const target = sentinelRef.current;
    if (!root || !target || !hasMore) return;

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          setBatch((prev) => {
            const current = prev.filter === filter ? prev.limit : SUBAGENT_BATCH_SIZE;
            return {
              filter,
              limit: Math.min(filtered.length, current + SUBAGENT_BATCH_SIZE),
            };
          });
        }
      },
      { root, rootMargin: '120px' },
    );
    observer.observe(target);
    return () => observer.disconnect();
  }, [activeTab, filter, filtered.length, hasMore, visible.length]);

  const blackboardDotClass = useMemo(() => blackboardIndicatorDotClass(blackboard), [blackboard]);

  const tabItems: Array<{ key: SubagentPanelTab; label: string; dotClass?: string }> = [
    { key: 'all', label: `全部 ${threads.length}` },
    {
      key: 'warning',
      label: `待确认 ${agg.waitingCount}`,
      dotClass: agg.waitingCount > 0 ? 'bg-[var(--nw-warning)]' : undefined,
    },
    { key: 'running', label: `运行中 ${agg.runningCount}` },
    { key: 'error', label: `异常 ${agg.failedCount}` },
    { key: 'success', label: `已完成 ${agg.completedCount}` },
    {
      key: 'blackboard',
      label: '协作黑板',
      dotClass: blackboardDotClass,
    },
  ];

  const handleSelectTab = (next: SubagentPanelTab) => {
    setActiveTab(next);
    if (next !== 'blackboard') {
      setFilter(next);
    }
  };

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-[var(--nw-surface-muted)]">
      <Tabs
        value={activeTab}
        onValueChange={(value) => handleSelectTab(value as SubagentPanelTab)}
        className="shrink-0 gap-0 border-b border-border bg-background"
      >
        <TabsList variant="line" className="no-scrollbar h-9 gap-4 overflow-x-auto px-4">
          {tabItems.map((item) => (
            <TabsTrigger key={item.key} value={item.key} className="text-xs tabular-nums">
              {item.dotClass && (
                <span
                  aria-hidden="true"
                  className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)}
                />
              )}
              <span>{item.label}</span>
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <div ref={scrollRef} className="min-h-0 flex-1 overflow-y-auto overscroll-contain p-3">
        {activeTab === 'blackboard' ? (
          <BlackboardPanelView
            blackboard={blackboard}
            fallbackScopeKind={isProjectSession ? 'project' : 'session'}
            onOpenSubagent={onOpenSubagent}
            onOpenSession={onOpenSession}
            onOpenFile={onOpenFile}
          />
        ) : visible.length > 0 ? (
          <div data-subagent-list className="flex flex-col gap-3">
            {visible.map((thread) => {
              const tone = subagentStateTone(thread.latest_state, thread.interrupt_kind);
              const needsHuman = isHumanInterrupt(thread.latest_state, thread.interrupt_kind);
              const title = thread.display_name || thread.agent_name || 'AI员工';
              const roleName =
                thread.agent_name && thread.agent_name !== title ? thread.agent_name : undefined;
              const selected = thread.thread_id === selectedThreadId;
              const summaryText = needsHuman
                ? '等待人工确认后继续执行'
                : thread.latest_answer?.trim() ||
                  (tone === 'running' ? '正在执行委派任务…' : '暂无回复摘要');
              const isBackgroundActive =
                thread.execution_mode === 'background' && !terminalStates.has(thread.latest_state);
              const pendingSync = terminalStates.has(thread.latest_state)
                ? (thread.pending_main_sync_count ?? 0)
                : 0;

              return (
                <button
                  key={thread.thread_id}
                  type="button"
                  data-subagent-card={thread.thread_id}
                  onClick={() => onOpenSubagent({ threadId: thread.thread_id, title })}
                  className={cn(
                    'flex w-full cursor-pointer flex-col gap-2 rounded-xl border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    CARD_TONE_CLASS[tone],
                    selected && 'ring-2 ring-ring/30',
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2">
                      <span
                        aria-hidden="true"
                        className={cn(
                          'inline-flex size-7 shrink-0 items-center justify-center rounded-lg border',
                          ICON_TONE_CLASS[tone],
                        )}
                      >
                        <Bot className="size-3.5" />
                      </span>
                      <span
                        className="truncate text-sm font-semibold text-foreground"
                        title={title}
                      >
                        {title}
                      </span>
                      {roleName && (
                        <Badge
                          variant="outline"
                          className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground"
                        >
                          {roleName}
                        </Badge>
                      )}
                    </div>

                    <div className="flex shrink-0 items-center gap-1">
                      {isBackgroundActive && (
                        <Badge
                          variant="outline"
                          className="shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-normal text-[var(--nw-type-accent)]"
                        >
                          后台运行
                        </Badge>
                      )}
                      {pendingSync > 0 && (
                        <Badge
                          variant="outline"
                          title="有新增结果，后续主对话将自动参考"
                          className="shrink-0 rounded-md border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 py-0 text-xs font-normal text-[var(--nw-warning)]"
                        >
                          有新进展
                        </Badge>
                      )}
                      <Badge
                        variant="outline"
                        className={cn(
                          'shrink-0 gap-1.5 px-2 py-0 text-xs font-medium',
                          TONE_BADGE_CLASS[tone],
                        )}
                      >
                        <span
                          aria-hidden="true"
                          className={cn(
                            'size-1.5 rounded-full',
                            TONE_DOT_CLASS[tone],
                            (tone === 'running' || tone === 'warning') &&
                              'animate-pulse motion-reduce:animate-none',
                          )}
                        />
                        {subagentStateLabel(thread.latest_state, thread.interrupt_kind)}
                      </Badge>
                    </div>
                  </div>

                  <p
                    className={cn(
                      'line-clamp-2 text-xs leading-relaxed',
                      needsHuman ? 'text-[var(--nw-warning-strong)]' : 'text-muted-foreground',
                    )}
                  >
                    {summaryText}
                  </p>

                  <div className="flex items-center justify-between gap-2 text-xs">
                    <div className="flex min-w-0 flex-wrap items-center gap-2">
                      <Badge
                        variant="outline"
                        className="shrink-0 rounded-md border-transparent bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                      >
                        {thread.turn_count}轮
                      </Badge>
                      {thread.user_turn_count > 0 && (
                        <Badge
                          variant="outline"
                          className="shrink-0 rounded-md border-transparent bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-normal text-[var(--nw-type-accent)] tabular-nums"
                        >
                          已补充 {thread.user_turn_count}轮
                        </Badge>
                      )}
                      {thread.liveCallCount ? (
                        <Badge
                          variant="outline"
                          className="shrink-0 rounded-md border-transparent bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                        >
                          {thread.liveCallCount}次调用
                        </Badge>
                      ) : null}
                      {thread.updated_at && (
                        <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
                          {formatTime(thread.updated_at)}
                        </span>
                      )}
                    </div>
                    <span
                      className={cn(
                        'inline-flex shrink-0 items-center gap-0.5 font-medium',
                        CTA_TONE_CLASS[tone],
                      )}
                    >
                      {ctaText(tone)}
                      <ChevronRight className="size-3.5" />
                    </span>
                  </div>
                </button>
              );
            })}

            {hasMore && (
              <div ref={sentinelRef} className="flex justify-center py-2">
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() =>
                    setBatch({
                      filter,
                      limit: Math.min(filtered.length, visibleLimit + SUBAGENT_BATCH_SIZE),
                    })
                  }
                  className="text-xs text-muted-foreground tabular-nums hover:text-foreground"
                >
                  加载更多（已显示 {visible.length} / {filtered.length}）
                </Button>
              </div>
            )}
          </div>
        ) : (
          <EmptyState
            compact
            title="暂无协作成员"
            description="主控委派的协作 AI员工会显示在这里"
          />
        )}
      </div>
    </div>
  );
}
