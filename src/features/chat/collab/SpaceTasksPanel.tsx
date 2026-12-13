import { Bot, ChevronRight, CircleAlert, RefreshCw } from 'lucide-react';
import { useMemo, useState } from 'react';
import { terminalStates } from '@/api/chat';
import type { SpaceAgent, SpaceMessage, SpaceRunSummary } from '@/api/spaces';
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

export interface SpaceAgentTaskGroup {
  key: string;
  agentId: number | null;
  agentName: string;
  agent?: SpaceAgent;
  runs: SpaceRunSummary[];
  focusRun?: SpaceRunSummary;
  latestRun?: SpaceRunSummary;
  approvalCount: number;
  runningCount: number;
  queuedCount: number;
  totalArtifacts: number;
  tone: SubagentTone;
  statusLabel: string;
  hasActive: boolean;
}

interface Props {
  agents: SpaceAgent[];
  runs: SpaceRunSummary[];
  messagesBySeq: Map<number, SpaceMessage>;
  refreshing?: boolean;
  onRefresh: () => void;
  onOpenAgent: (
    agentId: number,
    agentName: string,
    tone: SubagentTone,
    focusRunId?: string,
  ) => void;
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

export function sortSpaceRunsByTimeDesc(runs: SpaceRunSummary[]): SpaceRunSummary[] {
  return [...runs].sort((a, b) => {
    const updatedDiff =
      parseTimeMs(b.updated_at || b.created_at) - parseTimeMs(a.updated_at || a.created_at);
    if (updatedDiff !== 0) return updatedDiff;
    const createdDiff = parseTimeMs(b.created_at) - parseTimeMs(a.created_at);
    if (createdDiff !== 0) return createdDiff;
    return b.run_id.localeCompare(a.run_id);
  });
}

function buildAgentGroup(
  key: string,
  agentId: number | null,
  agentName: string,
  agent: SpaceAgent | undefined,
  rawRuns: SpaceRunSummary[],
): SpaceAgentTaskGroup {
  const sorted = sortSpaceRunsByTimeDesc(rawRuns);
  const approvalRuns = sorted.filter((r) => isHumanInterrupt(r.state, r.interrupt_kind));
  const runningRuns = sorted.filter(
    (r) =>
      r.state === 'running' ||
      r.state === 'cancel_requested' ||
      (r.state === 'interrupted' && r.interrupt_kind === 'delegation'),
  );
  const queuedRuns = sorted.filter((r) => r.state === 'queued');
  const latestRun = sorted[0];
  const focusRun = approvalRuns[0] ?? runningRuns[0] ?? queuedRuns[0] ?? latestRun;
  const totalArtifacts = sorted.reduce((acc, r) => acc + (r.artifact_count ?? 0), 0);

  let tone: SubagentTone = 'muted';
  let statusLabel = '空闲';
  if (approvalRuns.length > 0) {
    tone = 'warning';
    statusLabel = approvalRuns[0].can_current_user_approve ? '待你审批' : '待审批';
  } else if (runningRuns.length > 0) {
    tone = 'running';
    statusLabel = '运行中';
  } else if (queuedRuns.length > 0) {
    tone = 'running';
    statusLabel = '排队中';
  } else if (latestRun) {
    tone = subagentStateTone(latestRun.state, latestRun.interrupt_kind);
    statusLabel = subagentStateLabel(latestRun.state, latestRun.interrupt_kind);
  }

  return {
    key,
    agentId,
    agentName,
    agent,
    runs: sorted,
    focusRun,
    latestRun,
    approvalCount: approvalRuns.length,
    runningCount: runningRuns.length,
    queuedCount: queuedRuns.length,
    totalArtifacts,
    tone,
    statusLabel,
    hasActive: approvalRuns.length > 0 || runningRuns.length > 0 || queuedRuns.length > 0,
  };
}

/** 按群内入驻 AI员工聚合任务：同员工多轮次收敛为单张卡片，突出待确认/运行/排队与最近结果。 */
export function aggregateSpaceAgentTasks(
  agents: SpaceAgent[],
  runs: SpaceRunSummary[],
): SpaceAgentTaskGroup[] {
  const runsByAgentId = new Map<number, SpaceRunSummary[]>();
  const orphanRuns: SpaceRunSummary[] = [];

  for (const run of runs) {
    if (run.agent_id !== null && run.agent_id !== undefined) {
      const list = runsByAgentId.get(run.agent_id);
      if (list) list.push(run);
      else runsByAgentId.set(run.agent_id, [run]);
    } else {
      orphanRuns.push(run);
    }
  }

  const groups: SpaceAgentTaskGroup[] = [];
  const seenAgentIds = new Set<number>();

  for (const agent of agents) {
    seenAgentIds.add(agent.agent_id);
    groups.push(
      buildAgentGroup(
        `agent:${agent.agent_id}`,
        agent.agent_id,
        agent.name,
        agent,
        runsByAgentId.get(agent.agent_id) ?? [],
      ),
    );
  }

  for (const [agentId, list] of runsByAgentId) {
    if (seenAgentIds.has(agentId)) continue;
    const latest = sortSpaceRunsByTimeDesc(list)[0];
    groups.push(
      buildAgentGroup(
        `agent:${agentId}`,
        agentId,
        latest?.agent_name ?? `AI员工 #${agentId}`,
        undefined,
        list,
      ),
    );
  }

  for (const run of sortSpaceRunsByTimeDesc(orphanRuns)) {
    groups.push(buildAgentGroup(`run:${run.run_id}`, null, run.agent_name, undefined, [run]));
  }

  return groups.sort((a, b) => {
    const rankOf = (g: SpaceAgentTaskGroup) => (g.hasActive ? 0 : g.latestRun ? 1 : 2);
    const rankDiff = rankOf(a) - rankOf(b);
    if (rankDiff !== 0) return rankDiff;
    const timeA = parseTimeMs(a.latestRun?.updated_at || a.latestRun?.created_at);
    const timeB = parseTimeMs(b.latestRun?.updated_at || b.latestRun?.created_at);
    if (timeA !== timeB) return timeB - timeA;
    return a.agentName.localeCompare(b.agentName, 'zh-CN');
  });
}

/** 协作群右侧「任务」根标签：按群内 AI员工聚合展示常驻主线程状态、排队数量与最近一轮执行摘要。 */
export function SpaceTasksPanel({
  agents,
  runs,
  messagesBySeq,
  refreshing,
  onRefresh,
  onOpenAgent,
  onOpenTask,
}: Props) {
  const [filter, setFilter] = useState<TaskFilter>('all');

  const groups = useMemo(() => aggregateSpaceAgentTasks(agents, runs), [agents, runs]);

  const counts = useMemo(() => {
    let approval = 0;
    let running = 0;
    let failed = 0;
    let completed = 0;
    for (const group of groups) {
      if (group.approvalCount > 0) approval += 1;
      else if (group.runningCount > 0 || group.queuedCount > 0) running += 1;
      else if (group.tone === 'error') failed += 1;
      else if (group.tone === 'success') completed += 1;
    }
    return { all: groups.length, approval, running, failed, completed };
  }, [groups]);

  const visible = useMemo(() => {
    if (filter === 'all') return groups;
    return groups.filter((group) => {
      if (filter === 'approval') return group.approvalCount > 0;
      if (filter === 'running') return group.runningCount > 0 || group.queuedCount > 0;
      if (filter === 'failed') return group.tone === 'error';
      return group.tone === 'success';
    });
  }, [filter, groups]);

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
            description="在群聊中 @AI员工 后将在此展示各员工的协作状态与轮次记录"
          />
        ) : (
          <div className="flex flex-col gap-3">
            {visible.map((group) => {
              const focus = group.focusRun;
              const tone = group.tone;
              const isFocusFailed =
                focus !== undefined && (focus.state === 'failed' || focus.state === 'timed_out');
              const failureText = isFocusFailed
                ? focus.failure_message?.trim() || failureLabel(focus.failure_code ?? null)
                : undefined;
              const summaryTitle = focus
                ? deriveRunTitle(focus, messagesBySeq)
                : group.agent?.description?.trim() || '在群聊中 @该 AI员工 即可发起协作';
              const metaParts = focus
                ? [
                    focus.triggered_by_name ? `${focus.triggered_by_name}发起` : '自动任务触发',
                    focus.execution_identity,
                  ].filter(Boolean)
                : [];
              const footLeft = focus
                ? `${formatTime(focus.updated_at)}${group.totalArtifacts > 0 ? ` · ${group.totalArtifacts} 份交付物` : ''}`
                : '暂无运行记录';
              const actionText =
                group.approvalCount > 0
                  ? '进入审批'
                  : focus && !terminalStates.has(focus.state)
                    ? '查看进度'
                    : group.runs.length > 0
                      ? '查看记录'
                      : '查看详情';

              return (
                <button
                  key={group.key}
                  type="button"
                  data-space-agent-card={group.agentId ?? group.key}
                  onClick={() => {
                    if (group.agentId !== null) {
                      onOpenAgent(group.agentId, group.agentName, tone, focus?.run_id);
                    } else if (focus) {
                      onOpenTask(focus.run_id, summaryTitle, tone);
                    }
                  }}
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
                        <div className="flex items-center gap-1.5">
                          <span className="truncate text-sm font-semibold text-foreground">
                            {group.agentName}
                          </span>
                          {group.runs.length > 0 && (
                            <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                              共 {group.runs.length} 轮
                            </span>
                          )}
                        </div>
                        <span className="truncate text-xs text-muted-foreground">
                          {summaryTitle}
                        </span>
                      </div>
                    </div>

                    <div className="flex shrink-0 items-center gap-1.5">
                      {group.queuedCount > 0 && (
                        <Badge
                          variant="outline"
                          className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)] tabular-nums"
                        >
                          排队 {group.queuedCount}
                        </Badge>
                      )}
                      <Badge
                        variant="outline"
                        className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS[tone])}
                      >
                        <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])} />
                        {group.statusLabel}
                      </Badge>
                    </div>
                  </div>

                  {metaParts.length > 0 && (
                    <span className="truncate text-xs text-muted-foreground">
                      {metaParts.join(' · ')}
                    </span>
                  )}

                  {failureText && (
                    <p className="flex items-start gap-1.5 text-xs leading-relaxed text-[var(--nw-error)]">
                      <CircleAlert className="mt-0.5 size-3.5 shrink-0" />
                      <span className="line-clamp-2">{failureText}</span>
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
