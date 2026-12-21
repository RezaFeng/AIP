import {
  ArrowUpRight,
  BellRing,
  Check,
  Copy,
  FileText,
  Layers,
  MessageSquare,
  Sparkles,
} from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import type {
  BlackboardRelatedTopic,
  BlackboardSharedFile,
  BlackboardSnapshot,
  BlackboardTaskItem,
  BlackboardTopicDigest,
  FileRef,
} from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { useCopyState } from '@/hooks/useCopyState';
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';
import { formatBytes, formatTime } from '@/utils/format';
import { fileRefOf } from './reply';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from './subagentStatus';
import type { SubagentTabTarget } from './Workspace';

type BlackboardViewMode = 'structured' | 'raw';

const VIEW_MODE_OPTIONS: SegmentedOption<BlackboardViewMode>[] = [
  { value: 'structured', label: '结构化' },
  { value: 'raw', label: 'Agent 原文' },
];

const SCOPE_TITLES: Record<BlackboardSnapshot['scope_kind'], string> = {
  session: '协作黑板',
  project: '项目黑板',
  space: '群协作黑板',
};

const EMPTY_DESCRIPTIONS: Record<BlackboardSnapshot['scope_kind'], string> = {
  session:
    '当主控委派后台协作成员、收到异步回流信号或子成员产出交付物时，将在此同步展示注入给 AI员工的实时协作黑板',
  project:
    '当同项目存在其他开放对话进展、并发任务或挂载至 /input 的项目共享文件时，将在此同步展示注入给 AI员工的项目黑板',
  space:
    '当群内存在在途任务、开放话题进展或挂载至 /input 的群共享文件时，将在此同步展示注入给群 AI员工的共享黑板',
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

interface BlackboardSummary {
  digest: BlackboardTopicDigest | null | undefined;
  hasDigest: boolean;
  hasStructuredContent: boolean;
  rawPrompt: string;
  activeTasks: BlackboardTaskItem[];
  pendingSignals: NonNullable<BlackboardSnapshot['pending_signals']>;
  relatedTopics: BlackboardRelatedTopic[];
  sharedFiles: BlackboardSharedFile[];
  runningCount: number;
  waitingCount: number;
  pendingSignalCount: number;
  totalFileCount: number;
  totalTopicCount: number;
  statParts: string[];
  summaryText: string;
  isEmpty: boolean;
}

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

const toSharedFileRef = (file: BlackboardSharedFile) =>
  fileRefOf({
    artifact_id: file.artifact_id,
    filename: file.filename,
    media_type: file.media_type,
    byte_size: file.byte_size,
    available: true,
    producer_name: file.producer_name,
    producer_thread_id: file.producer_thread_id ?? null,
    version_count: file.version_no,
  });

function summarizeBlackboard(blackboard: BlackboardSnapshot): BlackboardSummary {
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
    totalTopicCount > 0 ? `${totalTopicCount} 个关联话题` : null,
    totalFileCount > 0 ? `${totalFileCount} 份共享文件` : null,
  ].filter((part): part is string => Boolean(part));

  const idlePreview = digest?.latest_conclusion?.trim() || digest?.goal?.trim() || '';
  const rawPrompt = (blackboard.rendered_prompt ?? '').trim();
  const hasStructuredContent =
    hasDigest ||
    activeTasks.length > 0 ||
    pendingSignals.length > 0 ||
    relatedTopics.length > 0 ||
    sharedFiles.length > 0;

  const isEmpty = !hasStructuredContent && !rawPrompt;

  return {
    digest,
    hasDigest,
    hasStructuredContent,
    rawPrompt,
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
    isEmpty,
  };
}

/** 计算协作黑板状态指示语义色（待确认优先 warning，进行中或待汇入信号为 running）。 */
export function blackboardIndicatorTone(
  blackboard?: BlackboardSnapshot | null,
): SubagentTone | undefined {
  if (!blackboard) return undefined;
  let hasActive = (blackboard.pending_inbox_count ?? 0) > 0;
  for (const task of blackboard.active_tasks ?? []) {
    if (task.status_kind === 'waiting_human') return 'warning';
    if (ACTIVE_STATUS_KINDS.has(task.status_kind)) hasActive = true;
  }
  if (!hasActive) {
    hasActive = Boolean(blackboard.pending_signals?.some((item) => item.state === 'pending'));
  }
  return hasActive ? 'running' : undefined;
}

/** 计算协作黑板分项菜单状态指示灯样式类。 */
export function blackboardIndicatorDotClass(
  blackboard?: BlackboardSnapshot | null,
): string | undefined {
  const tone = blackboardIndicatorTone(blackboard);
  return tone ? TONE_DOT_CLASS[tone] : undefined;
}

interface BlackboardSectionsProps {
  blackboard: BlackboardSnapshot;
  summary: BlackboardSummary;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenTask?: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenFile?: (file: FileRef) => void;
}

function BlackboardSections({
  blackboard,
  summary,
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
  } = summary;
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
                        onClick={() => onOpenFile(toSharedFileRef(matched))}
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
              关联开放话题
            </span>
            {(blackboard.topics_overflow_count ?? 0) > 0 && (
              <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                另有 {blackboard.topics_overflow_count} 个未展开
              </span>
            )}
          </div>
          <ul className="flex flex-col gap-1.5">
            {relatedTopics.map((topic) => {
              const tone = toneFromBusyState(topic.busy_state);
              const clickable = canNavigateTopic(topic);
              const goalText = topic.goal?.trim() ?? '';
              const conclusionText = topic.latest_conclusion?.trim() ?? '';
              const showConclusion = Boolean(conclusionText && conclusionText !== goalText);
              const progressText = topic.progress_summary?.trim() ?? '';
              const body = (
                <>
                  <div className="flex min-w-0 flex-1 flex-col gap-1">
                    <div className="flex flex-wrap items-center gap-x-1.5 gap-y-0.5">
                      <span className="max-w-full truncate font-medium text-foreground">
                        {topic.title}
                      </span>
                      <span className="shrink-0 text-[var(--nw-text-tertiary)]">
                        · {topic.actor_name}
                      </span>
                    </div>
                    {goalText && (
                      <p className="line-clamp-2 leading-relaxed break-words text-foreground">
                        <span className="font-medium text-muted-foreground">目标：</span>
                        {goalText}
                      </p>
                    )}
                    {showConclusion && (
                      <p className="line-clamp-2 leading-relaxed break-words text-muted-foreground">
                        <span className="font-medium text-foreground">最新进展：</span>
                        {conclusionText}
                      </p>
                    )}
                    {progressText && (
                      <p className="truncate text-[var(--nw-text-tertiary)]">
                        <span className="font-medium text-muted-foreground">进度：</span>
                        {progressText}
                      </p>
                    )}
                  </div>
                  <div className="flex shrink-0 items-center gap-1.5 pt-0.5">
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
                      className="flex w-full cursor-pointer items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-2 text-left transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-surface-muted)] focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {body}
                    </button>
                  ) : (
                    <div className="flex items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-2">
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
              共享文件
            </span>
            {(blackboard.files_overflow_count ?? 0) > 0 && (
              <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                另有 {blackboard.files_overflow_count} 份未展开
              </span>
            )}
          </div>
          <ul className="flex flex-col gap-1.5">
            {sharedFiles.map((file) => {
              const ref = toSharedFileRef(file);
              const sandboxPath = file.sandbox_path?.trim() ?? '';
              const changeSummary = file.change_summary?.trim() ?? '';
              const noteText = file.note?.trim() ?? '';
              const row = (
                <>
                  <FileText className="mt-0.5 size-3.5 shrink-0 text-primary" />
                  <div className="flex min-w-0 flex-1 flex-col gap-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="max-w-full truncate font-medium text-foreground">
                        {file.filename}
                      </span>
                      <Badge
                        variant="outline"
                        className="bg-muted px-1.5 py-0 font-mono text-xs font-normal text-muted-foreground"
                      >
                        v{file.version_no}
                      </Badge>
                      {sandboxPath && (
                        <Badge
                          variant="outline"
                          title={sandboxPath}
                          className="max-w-full shrink border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/70 px-1.5 py-0 font-mono text-xs font-normal text-[var(--nw-type-accent)]"
                        >
                          <span className="truncate">{sandboxPath}</span>
                        </Badge>
                      )}
                      <span className="truncate text-[var(--nw-text-tertiary)]">
                        {file.producer_name}
                        {file.byte_size > 0 ? ` · ${formatBytes(file.byte_size)}` : ''}
                      </span>
                    </div>
                    {changeSummary && (
                      <p className="line-clamp-2 leading-relaxed break-words text-muted-foreground">
                        {changeSummary}
                      </p>
                    )}
                    {noteText && (
                      <p className="line-clamp-2 leading-relaxed break-words text-[var(--nw-text-tertiary)]">
                        <span className="font-medium text-muted-foreground">备注：</span>
                        {noteText}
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
                      className="flex w-full cursor-pointer items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-2 text-left transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-surface-muted)] focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {row}
                    </button>
                  ) : (
                    <div className="flex items-start gap-2 rounded-lg border border-border/70 bg-card px-2.5 py-2">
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

function BlackboardRawPromptView({ rawPrompt }: { rawPrompt: string }) {
  const { copied, runCopy } = useCopyState(3000);

  const handleCopy = () => {
    if (!rawPrompt) return;
    void runCopy(
      () => copyText(rawPrompt),
      () => {
        toast.success('已复制 Agent 黑板原文');
      },
    );
  };

  return (
    <div className="flex flex-col gap-2">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/60 px-3 py-2 text-xs">
        <span className="min-w-0 flex-1 leading-relaxed text-[var(--nw-type-accent)]">
          以下为后端由同一份黑板快照渲染、实际注入给 AI员工运行上下文的 Markdown 原文
        </span>
        <Button
          type="button"
          variant="outline"
          size="xs"
          onClick={handleCopy}
          className="shrink-0 bg-card text-foreground"
        >
          {copied ? (
            <Check className="size-3 text-[var(--nw-success)]" />
          ) : (
            <Copy className="size-3" />
          )}
          <span>{copied ? '已复制' : '复制原文'}</span>
        </Button>
      </div>

      <div className="rounded-xl border border-border bg-card p-3">
        <pre
          data-slot="blackboard-raw-prompt"
          className="m-0 max-w-full overflow-x-auto font-mono text-xs leading-relaxed whitespace-pre-wrap break-words text-foreground"
        >
          {rawPrompt}
        </pre>
      </div>
    </div>
  );
}

export interface BlackboardPanelViewProps {
  blackboard?: BlackboardSnapshot | null;
  fallbackScopeKind?: BlackboardSnapshot['scope_kind'];
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenTask?: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenFile?: (file: FileRef) => void;
}

/** 统一平铺式协作黑板分项视图（覆盖个人对话、项目工作区与协作群）。 */
export function BlackboardPanelView({
  blackboard,
  fallbackScopeKind = 'session',
  onOpenSubagent,
  onOpenTask,
  onOpenSession,
  onOpenFile,
}: BlackboardPanelViewProps) {
  const [viewMode, setViewMode] = useState<BlackboardViewMode>('structured');
  const scopeKind = blackboard?.scope_kind ?? fallbackScopeKind;
  const summary = blackboard ? summarizeBlackboard(blackboard) : null;

  if (!blackboard || !summary || summary.isEmpty) {
    return (
      <EmptyState
        compact
        title="暂无黑板动态"
        description={EMPTY_DESCRIPTIONS[scopeKind] ?? EMPTY_DESCRIPTIONS.session}
      />
    );
  }

  const {
    runningCount,
    waitingCount,
    pendingSignalCount,
    summaryText,
    rawPrompt,
    hasStructuredContent,
  } = summary;
  const hasRawPrompt = Boolean(rawPrompt);
  const activeMode: BlackboardViewMode =
    viewMode === 'raw' && hasRawPrompt
      ? 'raw'
      : !hasStructuredContent && hasRawPrompt
        ? 'raw'
        : 'structured';

  const hasActive = runningCount > 0 || waitingCount > 0 || pendingSignalCount > 0;
  const dotClass =
    waitingCount > 0
      ? 'bg-[var(--nw-warning)]'
      : hasActive
        ? 'bg-primary'
        : 'bg-muted-foreground/50';
  const scopeTitle = SCOPE_TITLES[blackboard.scope_kind] ?? '协作黑板';

  return (
    <div
      data-slot="blackboard-panel-view"
      data-blackboard-scope={blackboard.scope_kind}
      className="flex flex-col gap-2.5"
    >
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-border bg-card px-3 py-2 text-xs">
        <div className="flex min-w-0 flex-1 items-center gap-2">
          <span className="relative inline-flex shrink-0 items-center justify-center text-muted-foreground">
            <Layers className="size-3.5" />
            <span className="absolute -top-0.5 -right-0.5 flex size-2">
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
          </span>
          <span className="shrink-0 font-medium text-foreground">{scopeTitle}</span>
          <span className="min-w-0 truncate text-muted-foreground tabular-nums">
            {summaryText || '协作态势已同步'}
          </span>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {blackboard.updated_at && (
            <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
              {formatTime(blackboard.updated_at)}
            </span>
          )}
          {hasRawPrompt && (
            <SegmentedControl
              size="sm"
              aria-label="黑板视图模式"
              value={activeMode}
              onChange={setViewMode}
              options={VIEW_MODE_OPTIONS}
            />
          )}
        </div>
      </div>

      {activeMode === 'raw' ? (
        <BlackboardRawPromptView rawPrompt={rawPrompt} />
      ) : (
        <div className="rounded-xl border border-border bg-card p-3">
          <BlackboardSections
            blackboard={blackboard}
            summary={summary}
            onOpenSubagent={onOpenSubagent}
            onOpenTask={onOpenTask}
            onOpenSession={onOpenSession}
            onOpenFile={onOpenFile}
          />
        </div>
      )}
    </div>
  );
}
