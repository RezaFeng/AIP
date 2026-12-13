import { Bot, ChevronRight, CircleAlert, RefreshCw } from 'lucide-react';
import { useMemo, useState } from 'react';
import { terminalStates } from '@/api/chat';
import type { SpaceMessage, SpaceRunSummary } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { failureLabel } from '../labels';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';

type TaskFilter = 'all' | 'approval' | 'running' | 'failed' | 'completed';

interface Props {
  runs: SpaceRunSummary[];
  messagesBySeq: Map<number, SpaceMessage>;
  refreshing?: boolean;
  onRefresh: () => void;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
}

export function deriveRunTitle(
  run: SpaceRunSummary,
  messagesBySeq: Map<number, SpaceMessage>,
): string {
  const triggerMsg =
    run.trigger_message_seq !== null && run.trigger_message_seq !== undefined
      ? messagesBySeq.get(run.trigger_message_seq)
      : undefined;
  const snippet = triggerMsg?.content?.trim().replace(/\s+/g, ' ');
  if (snippet) {
    return snippet.length > 32 ? `${snippet.slice(0, 32)}…` : snippet;
  }
  return `${run.agent_name} 任务`;
}

function parseTimeMs(iso?: string | null): number {
  if (!iso) return 0;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : 0;
}

function sortRunsByTimeDesc(runs: SpaceRunSummary[]): SpaceRunSummary[] {
  return [...runs].sort((a, b) => {
    const updatedDiff =
      parseTimeMs(b.updated_at || b.created_at) - parseTimeMs(a.updated_at || a.created_at);
    if (updatedDiff !== 0) return updatedDiff;
    const createdDiff = parseTimeMs(b.created_at) - parseTimeMs(a.created_at);
    if (createdDiff !== 0) return createdDiff;
    return b.run_id.localeCompare(a.run_id);
  });
}

/** 协作群右侧「任务」根标签：按最新时间倒序展示全部 AI员工任务，并支持按状态筛选。 */
export function SpaceTasksPanel({ runs, messagesBySeq, refreshing, onRefresh, onOpenTask }: Props) {
  const [filter, setFilter] = useState<TaskFilter>('all');

  const counts = useMemo(() => {
    let approval = 0;
    let running = 0;
    let failed = 0;
    let completed = 0;
    for (const run of runs) {
      if (isHumanInterrupt(run.state, run.interrupt_kind)) approval += 1;
      else if (!terminalStates.has(run.state)) running += 1;
      else if (run.state === 'failed' || run.state === 'timed_out') failed += 1;
      else if (run.state === 'completed') completed += 1;
    }
    return { all: runs.length, approval, running, failed, completed };
  }, [runs]);

  const visible = useMemo(() => {
    const filtered =
      filter === 'all'
        ? runs
        : runs.filter((run) => {
            if (filter === 'approval') return isHumanInterrupt(run.state, run.interrupt_kind);
            if (filter === 'running') {
              return (
                !terminalStates.has(run.state) && !isHumanInterrupt(run.state, run.interrupt_kind)
              );
            }
            if (filter === 'failed') return run.state === 'failed' || run.state === 'timed_out';
            return run.state === 'completed';
          });
    return sortRunsByTimeDesc(filtered);
  }, [filter, runs]);

  const filterItems: Array<{ key: TaskFilter; label: string }> = [
    { key: 'all', label: `全部 ${counts.all}` },
    { key: 'approval', label: `待确认 ${counts.approval}` },
    { key: 'running', label: `运行中 ${counts.running}` },
    { key: 'failed', label: `异常 ${counts.failed}` },
    { key: 'completed', label: `已完成 ${counts.completed}` },
  ];

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <div className="flex flex-wrap items-center gap-1.5">
          {filterItems.map((item) => {
            const active = filter === item.key;
            return (
              <button
                key={item.key}
                type="button"
                onClick={() => setFilter(item.key)}
                className={cn(
                  'cursor-pointer rounded-md px-2 py-1 text-xs transition-colors',
                  active
                    ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                    : 'bg-muted text-muted-foreground hover:text-foreground',
                )}
              >
                {item.label}
              </button>
            );
          })}
        </div>
        <Button
          type="button"
          variant="ghost"
          size="icon-xs"
          onClick={onRefresh}
          aria-label="刷新任务"
          className="text-muted-foreground hover:text-foreground"
        >
          <RefreshCw
            className={cn('size-3.5', refreshing && 'animate-spin motion-reduce:animate-none')}
          />
        </Button>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {visible.length === 0 ? (
          <EmptyState
            compact
            title="暂无任务"
            description="在群聊中 @AI员工 后将在此显示任务状态"
          />
        ) : (
          <div className="flex flex-col gap-3">
            {visible.map((run) => {
              const tone = subagentStateTone(run.state, run.interrupt_kind);
              const needsApproval = isHumanInterrupt(run.state, run.interrupt_kind);
              const title = deriveRunTitle(run, messagesBySeq);
              const actionText = needsApproval
                ? '进入审批'
                : !terminalStates.has(run.state)
                  ? '打开标签页'
                  : '查看详情';
              const metaParts = [
                run.agent_name,
                run.triggered_by_name ? `${run.triggered_by_name}发起` : '自动任务触发',
                run.execution_identity,
              ].filter(Boolean);
              const artifactCount = run.artifact_count ?? 0;
              const footLeft = needsApproval
                ? `${formatTime(run.updated_at)}${artifactCount > 0 ? ` · ${artifactCount} 份交付物` : ''}`
                : `${formatTime(run.updated_at)}${artifactCount > 0 ? ` · ${artifactCount} 份交付物` : ''}`;

              return (
                <button
                  key={run.run_id}
                  type="button"
                  onClick={() => onOpenTask(run.run_id, title, tone)}
                  className={cn(
                    'flex w-full cursor-pointer flex-col gap-2 rounded-xl border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    tone === 'warning'
                      ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/50 hover:bg-[var(--nw-warning-bg)]'
                      : tone === 'error'
                        ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]/40 hover:bg-[var(--nw-error-bg)]/70'
                        : tone === 'running'
                          ? 'border-[var(--nw-primary-border)] bg-card hover:bg-[var(--nw-primary-subtle)]/30'
                          : 'border-border bg-card hover:bg-muted/40',
                  )}
                >
                  <div className="flex w-full items-start justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2">
                      <span
                        className={cn(
                          'inline-flex size-7 shrink-0 items-center justify-center rounded-lg border',
                          TONE_BADGE_CLASS[tone],
                        )}
                      >
                        <Bot className="size-3.5" />
                      </span>
                      <div className="flex min-w-0 flex-col">
                        <span className="truncate text-sm font-semibold text-foreground">
                          {title}
                        </span>
                        <span className="truncate text-xs text-muted-foreground">
                          {metaParts.join(' · ')}
                        </span>
                      </div>
                    </div>

                    <Badge
                      variant="outline"
                      className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[tone])}
                    >
                      <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])} />
                      {subagentStateLabel(run.state, run.interrupt_kind)}
                    </Badge>
                  </div>

                  {tone === 'error' && (
                    <p className="flex items-start gap-1.5 text-xs leading-relaxed text-[var(--nw-error)]">
                      <CircleAlert className="mt-0.5 size-3.5 shrink-0" />
                      <span className="line-clamp-2">{failureLabel(run.failure_code ?? null)}</span>
                    </p>
                  )}

                  <div className="flex w-full items-center justify-between gap-2 text-xs">
                    <span className="truncate text-[var(--nw-text-tertiary)]">{footLeft}</span>
                    <span
                      className={cn(
                        'inline-flex shrink-0 items-center gap-0.5 font-medium',
                        tone === 'warning'
                          ? 'text-[var(--nw-warning-strong)]'
                          : tone === 'error'
                            ? 'text-[var(--nw-error)]'
                            : 'text-[var(--nw-type-accent)]',
                      )}
                    >
                      {actionText}
                      <ChevronRight className="size-3.5" />
                    </span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}
