import { Bot, ChevronRight, RefreshCw } from 'lucide-react';
import { terminalStates } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  aggregateSubagentStatus,
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  workspaceModeLabel,
  type SubagentThreadView,
  type SubagentTone,
} from './subagentStatus';
import type { SubagentTabTarget } from './Workspace';

interface Props {
  threads: SubagentThreadView[];
  selectedThreadId?: string;
  refreshing: boolean;
  onRefresh: () => void;
  onOpenSubagent: (target: SubagentTabTarget) => void;
}

const CARD_TONE_CLASS: Record<SubagentTone, string> = {
  warning:
    'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/55 hover:bg-[var(--nw-warning-bg)]',
  running: 'border-[var(--nw-primary-border)] bg-card hover:bg-[var(--nw-primary-subtle)]/35',
  error:
    'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]/45 hover:bg-[var(--nw-error-bg)]/70',
  success: 'border-border bg-card hover:bg-accent/50',
  muted: 'border-border bg-card hover:bg-accent/50',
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
  if (tone === 'running') return '打开标签页';
  return '查看对话';
}

/** 工作区“协作成员”标签页：按关注优先级列出所有委派 AI员工，点击在新标签页打开完整对话。 */
export function SubagentList({
  threads,
  selectedThreadId,
  refreshing,
  onRefresh,
  onOpenSubagent,
}: Props) {
  const agg = aggregateSubagentStatus(threads);
  const summaryParts = [
    agg.waitingCount > 0 ? `${agg.waitingCount} 待确认` : null,
    agg.runningCount > 0 ? `${agg.runningCount} 运行中` : null,
    agg.failedCount > 0 ? `${agg.failedCount} 异常` : null,
    agg.completedCount > 0 ? `${agg.completedCount} 已完成` : null,
  ].filter(Boolean);

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex items-center gap-2 border-b border-border px-3 py-2">
        <span className="min-w-0 flex-1 truncate text-xs text-muted-foreground tabular-nums">
          {summaryParts.length > 0 ? summaryParts.join(' · ') : '暂无协作成员'}
        </span>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                loading={refreshing}
                onClick={onRefresh}
                aria-label="刷新协作成员"
              />
            }
          >
            {!refreshing && <RefreshCw className="size-3.5" />}
          </TooltipTrigger>
          <TooltipContent>刷新</TooltipContent>
        </Tooltip>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {threads.length > 0 ? (
          <div className="flex flex-col gap-3">
            {threads.map((thread) => {
              const tone = subagentStateTone(thread.latest_state, thread.interrupt_kind);
              const needsHuman = isHumanInterrupt(thread.latest_state, thread.interrupt_kind);
              const title = thread.display_name || thread.agent_name || 'AI员工';
              const roleName =
                thread.agent_name && thread.agent_name !== title ? thread.agent_name : undefined;
              const subtitle = [roleName, workspaceModeLabel(thread.workspace_mode)]
                .filter(Boolean)
                .join(' · ');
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
              const metaParts = [
                thread.user_turn_count > 0 ? `已补充 ${thread.user_turn_count} 轮` : '主控委派',
                `${thread.turn_count} 轮`,
                pendingSync > 1 ? `${pendingSync} 轮新进展` : null,
                thread.liveCallCount ? `${thread.liveCallCount} 次调用` : null,
                thread.updated_at ? formatTime(thread.updated_at) : null,
              ].filter(Boolean);

              return (
                <button
                  key={thread.thread_id}
                  type="button"
                  onClick={() => onOpenSubagent({ threadId: thread.thread_id, title })}
                  className={cn(
                    'flex w-full cursor-pointer flex-col gap-2 rounded-xl border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    CARD_TONE_CLASS[tone],
                    selected && 'ring-2 ring-ring/30',
                  )}
                >
                  <div className="flex items-start gap-2.5">
                    <span
                      aria-hidden="true"
                      className={cn(
                        'flex size-7 shrink-0 items-center justify-center rounded-lg border',
                        ICON_TONE_CLASS[tone],
                      )}
                    >
                      <Bot className="size-4" />
                    </span>
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-sm font-semibold text-foreground" title={title}>
                        {title}
                      </div>
                      <div className="truncate text-xs text-muted-foreground">{subtitle}</div>
                    </div>
                    <div className="flex shrink-0 flex-wrap items-center justify-end gap-1">
                      {isBackgroundActive && (
                        <Badge
                          variant="outline"
                          className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                        >
                          后台运行
                        </Badge>
                      )}
                      {pendingSync > 0 && (
                        <Badge
                          variant="outline"
                          title="有新增结果，后续主对话将自动参考"
                          className="shrink-0 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning)]"
                        >
                          有新进展
                        </Badge>
                      )}
                      <Badge
                        variant="outline"
                        className={cn('shrink-0 gap-1.5 font-normal', TONE_BADGE_CLASS[tone])}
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
                    <span className="min-w-0 truncate text-[var(--nw-text-tertiary)] tabular-nums">
                      {metaParts.join(' · ')}
                    </span>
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
          </div>
        ) : (
          <EmptyState compact description="主控委派的协作 AI员工会显示在这里" />
        )}
      </div>
    </div>
  );
}
