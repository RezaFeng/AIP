import {
  ArrowUpRight,
  BellRing,
  ChevronUp,
  FileText,
  Layers,
  MessageSquare,
  Sparkles,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import type {
  BlackboardRelatedTopic,
  BlackboardSharedFile,
  BlackboardSnapshot,
  BlackboardTaskItem,
  FileRef,
} from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import { formatBytes, formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from './subagentStatus';
import type { SubagentTabTarget } from './Workspace';

const SCOPE_TITLES: Record<BlackboardSnapshot['scope_kind'], string> = {
  session: '协作黑板',
  project: '项目黑板',
  space: '群协作黑板',
};

const SIGNAL_STATE_LABELS: Record<string, string> = {
  pending: '待汇入',
  claimed: '处理中',
  consumed: '已汇入',
  expired: '已过期',
};

const ACTIVE_STATUS_KINDS = new Set<BlackboardTaskItem['status_kind']>([
  'running',
  'queued',
  'coordinating_subagents',
  'sleeping',
]);

function toneFromStatusKind(kind: BlackboardTaskItem['status_kind']): SubagentTone {
  if (kind === 'waiting_human') return 'warning';
  if (ACTIVE_STATUS_KINDS.has(kind)) return 'running';
  if (kind === 'completed') return 'success';
  if (kind === 'failed') return 'error';
  return 'muted';
}

function toneFromBusyState(busyState: string): SubagentTone {
  if (busyState === 'waiting_human') return 'warning';
  if (
    busyState === 'running' ||
    busyState === 'queued' ||
    busyState === 'coordinating_subagents' ||
    busyState === 'sleeping'
  ) {
    return 'running';
  }
  return 'muted';
}

function sharedFileToFileRef(file: BlackboardSharedFile): FileRef {
  return {
    artifact_id: file.artifact_id,
    filename: file.filename,
    media_type: file.media_type,
    byte_size: file.byte_size,
    available: true,
    producer_name: file.producer_name,
    producer_thread_id: file.producer_thread_id ?? null,
    version_count: file.version_no,
  };
}

function summarizeBlackboard(blackboard: BlackboardSnapshot) {
  const digest = blackboard.topic_digest;
  const hasDigest = Boolean(
    digest &&
    (digest.goal.trim() ||
      digest.latest_conclusion.trim() ||
      (digest.key_artifacts?.length ?? 0) > 0),
  );
  const activeTasks = blackboard.active_tasks ?? [];
  const pendingSignals = blackboard.pending_signals ?? [];
  const relatedTopics = blackboard.related_topics ?? [];
  const sharedFiles = blackboard.shared_files ?? [];

  let runningCount = 0;
  let waitingCount = 0;
  for (const task of activeTasks) {
    if (task.status_kind === 'waiting_human') waitingCount += 1;
    else if (ACTIVE_STATUS_KINDS.has(task.status_kind)) runningCount += 1;
  }

  const pendingSignalCount = Math.max(
    blackboard.pending_inbox_count ?? 0,
    pendingSignals.filter((item) => item.state === 'pending').length,
  );
  const totalFileCount = sharedFiles.length + (blackboard.files_overflow_count ?? 0);
  const totalTopicCount = relatedTopics.length + (blackboard.topics_overflow_count ?? 0);

  const statParts = [
    runningCount > 0 ? `${runningCount} 项进行中` : null,
    waitingCount > 0 ? `${waitingCount} 项待确认` : null,
    pendingSignalCount > 0 ? `${pendingSignalCount} 条待汇入信号` : null,
    totalFileCount > 0 ? `${totalFileCount} 份共享文件` : null,
  ].filter((part): part is string => Boolean(part));

  const idlePreview =
    digest?.latest_conclusion?.trim() ||
    digest?.goal?.trim() ||
    (totalTopicCount > 0 ? `${totalTopicCount} 个关联话题` : '');

  return {
    digest,
    hasDigest,
    activeTasks,
    pendingSignals,
    relatedTopics,
    sharedFiles,
    runningCount,
    waitingCount,
    pendingSignalCount,
    totalFileCount,
    totalTopicCount,
    statParts,
    summaryText: statParts.length > 0 ? statParts.join(' · ') : idlePreview,
  };
}

export function isBlackboardEmpty(blackboard?: BlackboardSnapshot | null): boolean {
  if (!blackboard) return true;
  const { hasDigest, activeTasks, pendingSignals, relatedTopics, sharedFiles } =
    summarizeBlackboard(blackboard);
  return (
    !hasDigest &&
    activeTasks.length === 0 &&
    pendingSignals.length === 0 &&
    relatedTopics.length === 0 &&
    sharedFiles.length === 0
  );
}

/** 计算协作黑板分项菜单状态指示灯颜色（待确认优先警告色，进行中或待汇入信号用主色）。 */
export function blackboardIndicatorDotClass(
  blackboard?: BlackboardSnapshot | null,
): string | undefined {
  if (!blackboard) return undefined;
  const { waitingCount, runningCount, pendingSignalCount } = summarizeBlackboard(blackboard);
  if (waitingCount > 0) return 'bg-[var(--nw-warning)]';
  if (runningCount > 0 || pendingSignalCount > 0) return 'bg-primary';
  return undefined;
}

interface BlackboardSectionsProps {
  blackboard: BlackboardSnapshot;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenTask?: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenFile?: (file: FileRef) => void;
}

function BlackboardSections({
  blackboard,
  onOpenSubagent,
  onOpenSession,
  onOpenTask,
  onOpenFile,
}: BlackboardSectionsProps) {
  const {
    digest,
    hasDigest,
    activeTasks,
    pendingSignals,
    relatedTopics,
    sharedFiles,
    pendingSignalCount,
  } = summarizeBlackboard(blackboard);
  const sharedFilesByName = new Map(sharedFiles.map((file) => [file.filename, file]));

  const handleTaskClick = (task: BlackboardTaskItem) => {
    const tone = toneFromStatusKind(task.status_kind);
    if (task.relation === 'subagent' && onOpenSubagent) {
      onOpenSubagent({
        threadId: task.thread_id,
        runId: task.run_id,
        title: task.actor_name || task.title,
      });
      return;
    }
    if (task.relation === 'peer_project' && task.session_id && onOpenSession) {
      onOpenSession(task.session_id);
      return;
    }
    if (task.relation === 'space_task' && onOpenTask) {
      onOpenTask(task.run_id, task.actor_name || task.title, tone);
    }
  };

  const canNavigateTask = (task: BlackboardTaskItem): boolean => {
    if (task.relation === 'subagent') return Boolean(onOpenSubagent);
    if (task.relation === 'peer_project') return Boolean(task.session_id && onOpenSession);
    if (task.relation === 'space_task') return Boolean(onOpenTask);
    return false;
  };

  const canNavigateTopic = (topic: BlackboardRelatedTopic): boolean =>
    Boolean(topic.session_id && onOpenSession);

  return (
    <div className="flex flex-col gap-3 text-xs">
      {hasDigest && digest && (
        <section className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1 font-medium text-foreground">
              <Sparkles className="size-3.5 text-primary" />
              当前话题态势
            </span>
            {digest.updated_at && (
              <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                {formatTime(digest.updated_at)}
              </span>
            )}
          </div>
          <div className="flex flex-col gap-1 rounded-lg bg-[var(--nw-surface-muted)] px-2.5 py-2">
            {digest.goal.trim() && (
              <p className="leading-relaxed break-words text-foreground">
                <span className="font-medium text-muted-foreground">目标：</span>
                {digest.goal.trim()}
              </p>
            )}
            {digest.latest_conclusion.trim() && (
              <p className="leading-relaxed break-words text-muted-foreground">
                <span className="font-medium text-foreground">最新结论：</span>
                {digest.latest_conclusion.trim()}
              </p>
            )}
            {(digest.key_artifacts?.length ?? 0) > 0 && (
              <div className="mt-1 flex flex-wrap items-center gap-1.5">
                {digest.key_artifacts!.map((name) => {
                  const matched = sharedFilesByName.get(name);
                  if (matched && onOpenFile) {
                    return (
                      <button
                        key={name}
                        type="button"
                        onClick={() => onOpenFile(sharedFileToFileRef(matched))}
                        className="inline-flex max-w-full cursor-pointer items-center gap-1 rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 py-0.5 text-xs text-[var(--nw-type-accent)] transition-colors hover:bg-[var(--nw-primary-subtle)]/80"
                      >
                        <FileText className="size-3 shrink-0" />
                        <span className="truncate">{name}</span>
                      </button>
                    );
                  }
                  return (
                    <Badge
                      key={name}
                      variant="outline"
                      className="max-w-full gap-1 bg-card font-normal text-muted-foreground"
                    >
                      <FileText className="size-3 shrink-0" />
                      <span className="truncate">{name}</span>
                    </Badge>
                  );
                })}
              </div>
            )}
          </div>
        </section>
      )}

      {(activeTasks.length > 0 || pendingSignals.length > 0) && (
        <section className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1 font-medium text-foreground">
              <BellRing className="size-3.5 text-primary" />
              {activeTasks.length > 0 && pendingSignals.length > 0
                ? '动态任务与待汇入信号'
                : activeTasks.length > 0
                  ? '动态任务'
                  : '待汇入信号'}
            </span>
            {pendingSignalCount > 0 && (
              <span className="text-[var(--nw-type-accent)] tabular-nums">
                {pendingSignalCount} 条待汇入
              </span>
            )}
          </div>

          {activeTasks.length > 0 && (
            <ul className="flex flex-col gap-1">
              {activeTasks.map((task) => {
                const tone = toneFromStatusKind(task.status_kind);
                const clickable = canNavigateTask(task);
                const content = (
                  <>
                    <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="shrink-0 font-medium text-foreground">
                          {task.actor_name}
                        </span>
                        <span className="min-w-0 flex-1 truncate text-muted-foreground">
                          {task.title}
                        </span>
                      </div>
                      {task.progress_summary && (
                        <span className="truncate text-[var(--nw-text-tertiary)]">
                          {task.progress_summary}
                        </span>
                      )}
                    </div>
                    <div className="flex shrink-0 items-center gap-1.5">
                      {task.pending_sync && (
                        <Badge
                          variant="outline"
                          className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-normal text-[var(--nw-type-accent)]"
                        >
                          有新进展待汇入
                        </Badge>
                      )}
                      <Badge
                        variant="outline"
                        className={cn(
                          'gap-1 px-1.5 py-0 text-xs font-normal',
                          TONE_BADGE_CLASS[tone],
                        )}
                      >
                        <span
                          aria-hidden="true"
                          className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])}
                        />
                        {task.status_label}
                      </Badge>
                      {clickable && <ArrowUpRight className="size-3.5 text-muted-foreground" />}
                    </div>
                  </>
                );

                return (
                  <li key={task.run_id}>
                    {clickable ? (
                      <button
                        type="button"
                        onClick={() => handleTaskClick(task)}
                        className="flex w-full cursor-pointer items-center gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5 text-left transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-surface-muted)] focus-visible:ring-2 focus-visible:ring-ring"
                      >
                        {content}
                      </button>
                    ) : (
                      <div className="flex items-center gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5">
                        {content}
                      </div>
                    )}
                  </li>
                );
              })}
            </ul>
          )}

          {pendingSignals.length > 0 && (
            <ul className="flex flex-col gap-1">
              {pendingSignals.map((signal) => {
                const isPending = signal.state === 'pending';
                return (
                  <li
                    key={signal.id}
                    className={cn(
                      'flex items-start justify-between gap-2 rounded-lg px-2.5 py-1.5',
                      isPending
                        ? 'border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/60'
                        : 'bg-[var(--nw-surface-muted)]',
                    )}
                  >
                    <span className="min-w-0 flex-1 break-words text-foreground">
                      {signal.summary}
                    </span>
                    <span className="flex shrink-0 items-center gap-1.5 text-[var(--nw-text-tertiary)] tabular-nums">
                      <span className={cn(isPending && 'font-medium text-[var(--nw-type-accent)]')}>
                        {SIGNAL_STATE_LABELS[signal.state] ?? signal.state}
                      </span>
                      <span>{formatTime(signal.created_at)}</span>
                    </span>
                  </li>
                );
              })}
            </ul>
          )}
        </section>
      )}

      {relatedTopics.length > 0 && (
        <section className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1 font-medium text-foreground">
              <MessageSquare className="size-3.5 text-primary" />
              关联话题动态
            </span>
            {(blackboard.topics_overflow_count ?? 0) > 0 && (
              <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                另有 {blackboard.topics_overflow_count} 个未展开
              </span>
            )}
          </div>
          <ul className="flex flex-col gap-1">
            {relatedTopics.map((topic) => {
              const tone = toneFromBusyState(topic.busy_state);
              const clickable = canNavigateTopic(topic);
              const detail = topic.progress_summary || topic.latest_conclusion;
              const body = (
                <>
                  <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                    <div className="flex items-center gap-1.5">
                      <span className="truncate font-medium text-foreground">{topic.title}</span>
                      <span className="shrink-0 text-[var(--nw-text-tertiary)]">
                        · {topic.actor_name}
                      </span>
                    </div>
                    {detail && <span className="truncate text-muted-foreground">{detail}</span>}
                  </div>
                  <div className="flex shrink-0 items-center gap-1.5">
                    <Badge
                      variant="outline"
                      className={cn(
                        'gap-1 px-1.5 py-0 text-xs font-normal',
                        TONE_BADGE_CLASS[tone],
                      )}
                    >
                      <span
                        aria-hidden="true"
                        className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])}
                      />
                      {topic.status_label}
                    </Badge>
                    {clickable && <ArrowUpRight className="size-3.5 text-muted-foreground" />}
                  </div>
                </>
              );

              return (
                <li key={topic.session_id}>
                  {clickable ? (
                    <button
                      type="button"
                      onClick={() => onOpenSession?.(topic.session_id)}
                      className="flex w-full cursor-pointer items-center gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5 text-left transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-surface-muted)] focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {body}
                    </button>
                  ) : (
                    <div className="flex items-center gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5">
                      {body}
                    </div>
                  )}
                </li>
              );
            })}
          </ul>
        </section>
      )}

      {sharedFiles.length > 0 && (
        <section className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1 font-medium text-foreground">
              <FileText className="size-3.5 text-primary" />
              共享文件摘要
            </span>
            {(blackboard.files_overflow_count ?? 0) > 0 && (
              <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                另有 {blackboard.files_overflow_count} 份未展开
              </span>
            )}
          </div>
          <ul className="flex flex-col gap-1">
            {sharedFiles.map((file) => {
              const ref = sharedFileToFileRef(file);
              const row = (
                <>
                  <FileText className="mt-0.5 size-3.5 shrink-0 text-primary" />
                  <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="truncate font-medium text-foreground">{file.filename}</span>
                      <Badge
                        variant="outline"
                        className="bg-muted px-1.5 py-0 font-mono text-xs font-normal text-muted-foreground"
                      >
                        v{file.version_no}
                      </Badge>
                      <span className="truncate text-[var(--nw-text-tertiary)]">
                        {file.producer_name}
                        {file.byte_size > 0 ? ` · ${formatBytes(file.byte_size)}` : ''}
                      </span>
                    </div>
                    {file.change_summary?.trim() && (
                      <p className="line-clamp-2 leading-relaxed break-words text-muted-foreground">
                        {file.change_summary.trim()}
                      </p>
                    )}
                  </div>
                  {onOpenFile && (
                    <ArrowUpRight className="mt-0.5 size-3.5 shrink-0 text-muted-foreground" />
                  )}
                </>
              );

              return (
                <li key={`${file.artifact_id}-${file.version_no}`}>
                  {onOpenFile ? (
                    <button
                      type="button"
                      onClick={() => onOpenFile(ref)}
                      className="flex w-full cursor-pointer items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5 text-left transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-surface-muted)] focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {row}
                    </button>
                  ) : (
                    <div className="flex items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-1.5">
                      {row}
                    </div>
                  )}
                </li>
              );
            })}
          </ul>
        </section>
      )}
    </div>
  );
}

interface Props {
  blackboard?: BlackboardSnapshot | null;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenTask?: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenFile?: (file: FileRef) => void;
  defaultOpen?: boolean;
  className?: string;
}

/**
 * 实时动态协作黑板：位于个人/项目对话任务清单正上方，默认折叠，支持展开查看话题态势、活跃任务、反应式信号、关联话题与共享文件变更摘要。
 */
export function PinnedBlackboard({
  blackboard,
  onOpenSubagent,
  onOpenSession,
  onOpenTask,
  onOpenFile,
  defaultOpen = false,
  className,
}: Props) {
  const [open, setOpen] = useState(defaultOpen);
  const [pulseState, setPulseState] = useState<{ fp?: string; active: boolean }>(() => ({
    fp: blackboard?.fingerprint,
    active: false,
  }));

  const currentFp = blackboard?.fingerprint;
  if (currentFp && currentFp !== pulseState.fp) {
    setPulseState({ fp: currentFp, active: Boolean(pulseState.fp) });
  }

  useEffect(() => {
    if (!pulseState.active) return;
    const timer = setTimeout(() => {
      setPulseState((prev) => (prev.active ? { ...prev, active: false } : prev));
    }, 2500);
    return () => clearTimeout(timer);
  }, [pulseState.active, pulseState.fp]);

  const recentlyUpdated = pulseState.active;

  if (!blackboard || isBlackboardEmpty(blackboard)) return null;

  const { runningCount, waitingCount, pendingSignalCount, summaryText } =
    summarizeBlackboard(blackboard);
  const hasPulse =
    runningCount > 0 || waitingCount > 0 || pendingSignalCount > 0 || recentlyUpdated;
  const pulseDotClass = waitingCount > 0 ? 'bg-[var(--nw-warning)]' : 'bg-primary';
  const title = SCOPE_TITLES[blackboard.scope_kind] ?? '协作黑板';

  return (
    <Collapsible
      open={open}
      onOpenChange={setOpen}
      data-slot="pinned-blackboard"
      className={cn(
        'mx-2 mb-2 overflow-hidden rounded-xl border border-border bg-card shadow-xs',
        className,
      )}
    >
      <CollapsibleTrigger
        render={
          <button
            type="button"
            aria-label={title}
            className="flex w-full cursor-pointer items-center gap-2 px-3.5 py-2.5 text-left transition-colors outline-none hover:bg-accent/40 focus-visible:ring-2 focus-visible:ring-ring"
          />
        }
      >
        <span className="relative inline-flex shrink-0 items-center justify-center text-muted-foreground">
          <Layers className="size-4" />
          {hasPulse && (
            <span className="absolute -top-0.5 -right-0.5 flex size-2">
              <span
                aria-hidden="true"
                className={cn(
                  'absolute inline-flex size-full animate-ping rounded-full opacity-75 motion-reduce:animate-none',
                  pulseDotClass,
                )}
              />
              <span
                aria-hidden="true"
                className={cn('relative inline-flex size-2 rounded-full', pulseDotClass)}
              />
            </span>
          )}
        </span>
        <span className="shrink-0 text-sm font-medium text-foreground">{title}</span>
        {summaryText && (
          <span className="min-w-0 flex-1 truncate text-xs text-muted-foreground tabular-nums">
            {summaryText}
          </span>
        )}
        <ChevronUp
          className={cn(
            'size-4 shrink-0 text-muted-foreground transition-transform duration-200',
            open && 'rotate-180',
          )}
        />
      </CollapsibleTrigger>

      <CollapsibleContent>
        <div className="max-h-64 overflow-y-auto border-t border-border/60 px-3 py-2.5">
          <BlackboardSections
            blackboard={blackboard}
            onOpenSubagent={onOpenSubagent}
            onOpenSession={onOpenSession}
            onOpenTask={onOpenTask}
            onOpenFile={onOpenFile}
          />
        </div>
      </CollapsibleContent>
    </Collapsible>
  );
}

interface SpaceBlackboardViewProps {
  blackboard?: BlackboardSnapshot | null;
  onOpenTask?: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenFile?: (file: FileRef) => void;
}

/** 协作群任务清单「协作黑板」分项视图：平铺展示群实时态势、动态任务、关联话题与共享文件摘要。 */
export function SpaceBlackboardView({
  blackboard,
  onOpenTask,
  onOpenSession,
  onOpenFile,
}: SpaceBlackboardViewProps) {
  if (!blackboard || isBlackboardEmpty(blackboard)) {
    return (
      <EmptyState
        compact
        title="暂无黑板动态"
        description="当群内 AI员工开展任务、沉淀话题进展或产出共享文件时，将在此实时汇总群协作态势"
      />
    );
  }

  const { runningCount, waitingCount, pendingSignalCount, summaryText } =
    summarizeBlackboard(blackboard);
  const hasActive = runningCount > 0 || waitingCount > 0 || pendingSignalCount > 0;
  const dotClass =
    waitingCount > 0
      ? 'bg-[var(--nw-warning)]'
      : hasActive
        ? 'bg-primary'
        : 'bg-muted-foreground/50';

  return (
    <div data-slot="space-blackboard-view" className="flex flex-col gap-2.5">
      <div className="flex items-center justify-between gap-2 rounded-xl border border-border bg-card px-3 py-2 text-xs">
        <div className="flex min-w-0 items-center gap-2">
          <span className="relative flex size-2 shrink-0">
            {hasActive && (
              <span
                aria-hidden="true"
                className={cn(
                  'absolute inline-flex size-full animate-ping rounded-full opacity-75 motion-reduce:animate-none',
                  dotClass,
                )}
              />
            )}
            <span
              aria-hidden="true"
              className={cn('relative inline-flex size-2 rounded-full', dotClass)}
            />
          </span>
          <span className="min-w-0 truncate text-muted-foreground tabular-nums">
            {summaryText || '协作态势已同步'}
          </span>
        </div>
        {blackboard.updated_at && (
          <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
            {formatTime(blackboard.updated_at)}
          </span>
        )}
      </div>

      <div className="rounded-xl border border-border bg-card p-3">
        <BlackboardSections
          blackboard={blackboard}
          onOpenTask={onOpenTask}
          onOpenSession={onOpenSession}
          onOpenFile={onOpenFile}
        />
      </div>
    </div>
  );
}
