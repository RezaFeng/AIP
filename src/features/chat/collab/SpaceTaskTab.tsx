import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  AlertCircle,
  ArrowLeft,
  ArrowRightLeft,
  ArrowUp,
  Bot,
  FolderOpen,
  MapPin,
  MessageSquarePlus,
  Paperclip,
  Pencil,
  Sparkles,
  Square,
  Timer,
  Upload,
} from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { useEffect, useMemo, useRef, useState, type ChangeEvent, type KeyboardEvent } from 'react';
import { toast } from 'sonner';
import {
  runApi,
  terminalStates,
  type Artifact,
  type FileRef,
  type RunSteerResult,
} from '@/api/chat';
import { spaceApi, type SpaceMessage, type SpaceRunSummary } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { ApprovalCard } from '../ApprovalCard';
import { FileChips } from '../FileChip';
import { failureDisplay } from '../labels';
import { Markdown } from '../Markdown';
import { PinnedTaskList } from '../PinnedTaskList';
import { filterUploadFiles, useUploadLimits } from '../uploadLimits';
import {
  answerOf,
  applyRunState,
  approvalFromInterrupt,
  emptyReply,
  processSteps,
  type Reply,
} from '../reply';
import { RunProcess } from '../RunProcess';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
} from '../subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from '../submit';
import { ThinkingIndicator } from '../ThinkingIndicator';
import { useSpaceCache } from './queries';
import {
  ensureSpaceRunObserved,
  subscribeSpaceRunCallbacks,
  useSpaceLiveRuns,
} from './spaceLiveRuns';
import { mergeTaskList } from './taskList';

interface Props {
  spaceId: string;
  runId: string;
  fallbackTitle: string;
  currentUserId?: number;
  isAdmin?: boolean;
  runSummary?: SpaceRunSummary;
  triggerMessage?: SpaceMessage;
  replyMessage?: SpaceMessage;
  onBack: () => void;
  onOpenFiles?: () => void;
  onLocateMessage?: (seq: number) => void;
}

function artifactToFileRef(item: Artifact): FileRef {
  return {
    artifact_id: item.id,
    filename: item.filename,
    media_type: item.media_type,
    byte_size: item.byte_size,
    available: true,
  };
}

export function canApproveTaskInterrupt(
  pendingInterruptCanApprove?: boolean | null,
  runSummaryCanApprove?: boolean | null,
): boolean {
  return (pendingInterruptCanApprove ?? runSummaryCanApprove ?? false) === true;
}

/** 协作群单 AI员工任务独立标签页：直接对接 v2 /runs/{runId} 全链路（详情、实时 AG-UI 流、中断审批、交付物、steer 与停止）。 */
export function SpaceTaskTab({
  spaceId,
  runId,
  fallbackTitle,
  currentUserId,
  isAdmin = false,
  runSummary,
  triggerMessage,
  replyMessage,
  onBack,
  onOpenFiles,
  onLocateMessage,
}: Props) {
  const queryClient = useQueryClient();
  const cache = useSpaceCache();
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const [input, setInput] = useState('');
  const [sending, setSending] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [steerings, setSteerings] = useState<RunSteerResult[]>([]);
  const [queuedEditOpen, setQueuedEditOpen] = useState(false);
  const [queuedDraft, setQueuedDraft] = useState('');
  const [savingQueued, setSavingQueued] = useState(false);
  const [queuedEditedText, setQueuedEditedText] = useState<string | null>(null);
  const liveEntry = useSpaceLiveRuns((s) => s.entries[runId]);

  const runQuery = useQuery({
    queryKey: ['space-run-v2', runId],
    queryFn: ({ signal }) => runApi.get(runId, signal),
  });

  const interruptsQuery = useQuery({
    queryKey: ['space-run-interrupts', runId],
    queryFn: ({ signal }) => runApi.interrupts(runId, 'pending', signal),
  });

  const artifactsQuery = useQuery({
    queryKey: ['space-run-artifacts', runId],
    queryFn: ({ signal }) => runApi.artifacts(runId, true, signal),
  });

  const initialStartedAt = useMemo(() => {
    const raw =
      runSummary?.started_at ??
      runQuery.data?.started_at ??
      runSummary?.created_at ??
      runQuery.data?.created_at;
    if (!raw) return undefined;
    const ms = Date.parse(raw);
    return Number.isFinite(ms) ? ms : undefined;
  }, [
    runQuery.data?.created_at,
    runQuery.data?.started_at,
    runSummary?.created_at,
    runSummary?.started_at,
  ]);

  useEffect(() => {
    const unsub = subscribeSpaceRunCallbacks(runId, {
      onFinish: () =>
        Promise.all([
          queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] }),
          queryClient.invalidateQueries({ queryKey: ['space-run-interrupts', runId] }),
          queryClient.invalidateQueries({ queryKey: ['space-run-artifacts', runId] }),
          cache.refreshRuns(spaceId),
          cache.refreshMessages(spaceId),
          cache.refreshFiles(spaceId),
          cache.refreshBlackboard(spaceId),
          cache.refreshList(),
        ]),
      onStateChange: () => {
        void queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] });
        void queryClient.invalidateQueries({ queryKey: ['space-run-interrupts', runId] });
        void cache.refreshRuns(spaceId);
        void cache.refreshBlackboard(spaceId);
      },
      onResource: () => {
        void queryClient.invalidateQueries({ queryKey: ['space-run-artifacts', runId] });
        void cache.refreshFiles(spaceId);
        void cache.refreshBlackboard(spaceId);
      },
    });
    ensureSpaceRunObserved(spaceId, runId, {
      allowTerminalReplay: true,
      priority: true,
      initialStartedAt,
    });
    return unsub;
  }, [cache, initialStartedAt, queryClient, runId, spaceId]);

  const run = runQuery.data;
  const effectiveReply = useMemo<Reply>(() => {
    const base = liveEntry?.reply ?? emptyReply(runId);
    const liveHasProgress =
      Boolean(liveEntry) && (base.cursor > 0 || base.state !== 'queued' || liveEntry!.settled);
    const summaryElapsedMs = runSummary?.elapsed_ms ?? undefined;
    if (!run) {
      return {
        ...base,
        state: liveHasProgress ? base.state : (runSummary?.state ?? base.state),
        failureCode: base.failureCode ?? runSummary?.failure_code ?? null,
        interruptKind: base.interruptKind ?? runSummary?.interrupt_kind ?? null,
        taskList: mergeTaskList(base.taskList, runSummary?.task_list),
        startedAt: base.startedAt ?? initialStartedAt,
        elapsedMs: base.elapsedMs ?? summaryElapsedMs,
      };
    }
    if (liveHasProgress && !terminalStates.has(run.state)) {
      return {
        ...base,
        failureCode: base.failureCode ?? run.failure_code ?? null,
        taskList: mergeTaskList(base.taskList, run.task_list, runSummary?.task_list),
        startedAt: base.startedAt ?? initialStartedAt,
        elapsedMs: base.elapsedMs ?? summaryElapsedMs,
      };
    }
    const merged = applyRunState(base, run);
    return {
      ...merged,
      taskList: mergeTaskList(run.task_list, base.taskList, runSummary?.task_list),
      startedAt: merged.startedAt ?? initialStartedAt,
      elapsedMs: merged.elapsedMs ?? summaryElapsedMs,
    };
  }, [
    initialStartedAt,
    liveEntry,
    run,
    runId,
    runSummary?.elapsed_ms,
    runSummary?.failure_code,
    runSummary?.interrupt_kind,
    runSummary?.state,
    runSummary?.task_list,
  ]);

  const pendingInterrupt = useMemo(
    () =>
      (interruptsQuery.data ?? []).find(
        (i) => i.state === 'pending' && isHumanInterrupt('interrupted', i.kind),
      ),
    [interruptsQuery.data],
  );

  const approval = useMemo(
    () => (pendingInterrupt ? approvalFromInterrupt(pendingInterrupt) : effectiveReply.approval),
    [effectiveReply.approval, pendingInterrupt],
  );

  const artifacts = useMemo<FileRef[]>(
    () => (artifactsQuery.data ?? []).map(artifactToFileRef),
    [artifactsQuery.data],
  );

  const { uploadMaxBytes, imageUploadMaxBytes, maxFiles } = useUploadLimits();

  if (runQuery.isPending && !run && !runSummary) {
    return (
      <div className="flex flex-col gap-3 p-4">
        <Skeleton className="h-8 w-2/3" />
        <Skeleton className="h-24 w-full rounded-xl" />
        <Skeleton className="h-32 w-full rounded-xl" />
      </div>
    );
  }

  if (!run && !runSummary) {
    return (
      <div className="flex h-full items-center justify-center p-4">
        <EmptyState compact title={fallbackTitle} description="未获取到该任务详情" />
      </div>
    );
  }

  const state = effectiveReply.state;
  const interruptKind =
    pendingInterrupt?.kind ??
    effectiveReply.interruptKind ??
    run?.interrupt_kind ??
    runSummary?.interrupt_kind ??
    null;
  const tone = subagentStateTone(state, interruptKind);
  const isRunning = !terminalStates.has(state);
  const hasText = input.trim().length > 0;
  const isSpaceAssistant = Boolean(
    runSummary?.is_space_assistant || (run && run.agent_id === null),
  );
  const agentName =
    runSummary?.agent_name ?? run?.display_name ?? (isSpaceAssistant ? '群助手' : 'AI员工');
  const handoffFromName =
    run?.handoff_from_agent_name?.trim() ||
    runSummary?.handoff_from_agent_name?.trim() ||
    (run?.handoff_from_run_id || runSummary?.handoff_from_run_id ? '前置 AI员工' : '');
  const handoffReason =
    run?.handoff_reason?.trim() || runSummary?.handoff_reason?.trim() || undefined;
  const runVersion = run?.version ?? runSummary?.version ?? 0;
  const canEditQueued = Boolean(
    state === 'queued' &&
    (currentUserId === undefined || isAdmin || runSummary?.triggered_by_user_id === currentUserId),
  );
  const triggerSeq = triggerMessage?.seq ?? runSummary?.trigger_message_seq ?? null;
  const answerText =
    answerOf(effectiveReply) || (state === 'completed' ? (replyMessage?.content ?? '') : '');
  const canApprove = canApproveTaskInterrupt(
    pendingInterrupt?.can_current_user_approve,
    runSummary?.can_current_user_approve,
  );
  const failureCode = effectiveReply.failureCode ?? run?.failure_code ?? runSummary?.failure_code;
  const backendFailureMessage = runSummary?.failure_message?.trim() || undefined;
  const failure = backendFailureMessage
    ? {
        title: backendFailureMessage,
        detail:
          effectiveReply.failureMessage &&
          effectiveReply.failureMessage !== backendFailureMessage &&
          effectiveReply.failureMessage !== failureCode
            ? effectiveReply.failureMessage
            : undefined,
      }
    : failureDisplay(failureCode, effectiveReply.failureMessage);
  const isFailed = state === 'failed' || state === 'timed_out';
  const isQueued = state === 'queued';
  const hasTaskList = Boolean(effectiveReply.taskList?.items?.length);
  const hasProcess =
    processSteps(effectiveReply).length > 0 || effectiveReply.subagents.length > 0 || hasTaskList;
  const showQueued =
    isQueued && !answerText && !hasProcess && !isHumanInterrupt(state, interruptKind);
  const showThinking =
    isRunning && !isQueued && !answerText && !hasProcess && !isHumanInterrupt(state, interruptKind);

  const handleSaveQueuedInput = async () => {
    const trimmed = queuedDraft.trim();
    if (!trimmed || savingQueued) return;
    setSavingQueued(true);
    try {
      await runApi.updateQueued(runId, trimmed, runVersion);
      setQueuedEditedText(trimmed);
      setQueuedEditOpen(false);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] }),
        cache.refreshRuns(spaceId),
        cache.refreshSessions(spaceId),
      ]);
      toast.success('已更新排队任务指令');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新排队任务指令失败');
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] }),
        cache.refreshRuns(spaceId),
      ]);
    } finally {
      setSavingQueued(false);
    }
  };

  const handleDecide = async (decision: ApprovalDecision) => {
    if (!approval || !canApprove) return;
    await resolveInterrupt(runId, approval.id, decision);
    ensureSpaceRunObserved(spaceId, runId, {
      allowTerminalReplay: true,
      priority: true,
      initialStartedAt,
    });
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] }),
      queryClient.invalidateQueries({ queryKey: ['space-run-interrupts', runId] }),
      cache.refreshRuns(spaceId),
      cache.refreshMessages(spaceId),
    ]);
  };

  const handleSendSteer = async () => {
    const text = input.trim();
    if (!text || sending) return;
    setSending(true);
    try {
      const result = await runApi.steer(runId, text);
      setSteerings((prev) => [...prev, result]);
      setInput('');
      toast.success('已补充上下文');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '补充上下文失败');
    } finally {
      setSending(false);
    }
  };

  const handleCancel = async () => {
    if (cancelling) return;
    setCancelling(true);
    try {
      await runApi.cancel(runId);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] }),
        cache.refreshRuns(spaceId),
      ]);
      toast.success('已请求停止任务');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '停止任务失败');
    } finally {
      setCancelling(false);
    }
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      void handleSendSteer();
    }
  };

  const handleUploadSpaceFiles = async (event: ChangeEvent<HTMLInputElement>) => {
    const selected = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (selected.length === 0 || uploading) return;
    const batch = filterUploadFiles(selected, {
      maxBytes: uploadMaxBytes,
      imageMaxBytes: imageUploadMaxBytes,
      maxFiles,
    });
    if (batch.length === 0) return;
    setUploading(true);
    try {
      await spaceApi.uploadFiles(spaceId, batch);
      await cache.refreshFiles(spaceId);
      const names = batch.map((f) => `「${f.name}」`).join('、');
      if (isRunning) {
        setInput((prev) => `${prev ? `${prev} ` : ''}请参考刚上传的群文件${names}`);
      }
      toast.success(
        batch.length === 1
          ? `已上传「${batch[0].name}」到群共享文件`
          : `已上传 ${batch.length} 个文件到群共享文件`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '上传群文件失败');
    } finally {
      setUploading(false);
    }
  };

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <div className="flex min-w-0 items-center gap-1.5">
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={onBack}
            aria-label="返回任务列表"
          >
            <ArrowLeft className="size-4" />
          </Button>
          <span className="truncate text-sm font-semibold text-foreground">{fallbackTitle}</span>
          <Badge
            variant="outline"
            className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground"
          >
            {agentName}
          </Badge>
        </div>

        <div className="flex shrink-0 items-center gap-2">
          {runSummary?.triggered_by_name && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {runSummary.triggered_by_name}发起
            </Badge>
          )}
          <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS[tone])}>
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])} />
            {subagentStateLabel(state, interruptKind)}
          </Badge>
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-4">
        <div className="flex flex-col gap-4">
          {(triggerMessage || triggerSeq !== null) && (
            <div className="flex flex-col items-end gap-1">
              <div className="flex flex-wrap items-center justify-end gap-1.5">
                {canEditQueued && (
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    onClick={() => {
                      setQueuedDraft(queuedEditedText ?? triggerMessage?.content ?? '');
                      setQueuedEditOpen(true);
                    }}
                    className="h-6 gap-1 px-2 text-xs"
                  >
                    <Pencil className="size-3" />
                    编辑排队指令
                  </Button>
                )}
                {triggerSeq !== null && onLocateMessage ? (
                  <button
                    type="button"
                    onClick={() => onLocateMessage(triggerSeq)}
                    className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-xs text-muted-foreground transition-colors hover:border-[var(--nw-primary-border)] hover:text-foreground"
                  >
                    <MapPin className="size-3" />
                    {triggerMessage
                      ? `来自群聊 · ${triggerMessage.sender_name} · ${formatTime(triggerMessage.created_at)}`
                      : `来自群聊 · 定位消息 #${triggerSeq}`}
                  </button>
                ) : (
                  triggerMessage && (
                    <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
                      来自群聊 · {triggerMessage.sender_name} ·{' '}
                      {formatTime(triggerMessage.created_at)}
                    </Badge>
                  )
                )}
              </div>
              {(queuedEditedText ?? triggerMessage?.content) && (
                <div className="max-w-[90%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-3.5 py-2.5 text-sm leading-relaxed text-foreground">
                  {queuedEditedText ?? triggerMessage?.content}
                </div>
              )}
            </div>
          )}

          <div className="flex flex-col gap-2.5">
            <div className="flex flex-wrap items-center gap-2">
              <span className="inline-flex size-6 items-center justify-center rounded-md bg-[var(--nw-primary-subtle)] text-primary">
                {isSpaceAssistant ? (
                  <Sparkles aria-hidden="true" className="size-3.5" />
                ) : (
                  <Bot aria-hidden="true" className="size-3.5" />
                )}
              </span>
              <span className="text-sm font-semibold text-foreground">{agentName}</span>
              {handoffFromName &&
                (handoffReason ? (
                  <Tooltip>
                    <TooltipTrigger render={<span className="inline-flex shrink-0" />}>
                      <Badge
                        variant="outline"
                        data-handoff-badge="true"
                        className="h-5 gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
                      >
                        <ArrowRightLeft aria-hidden="true" className="size-3 shrink-0" />
                        <span>由 {handoffFromName} 转交</span>
                      </Badge>
                    </TooltipTrigger>
                    <TooltipContent>{handoffReason}</TooltipContent>
                  </Tooltip>
                ) : (
                  <Badge
                    variant="outline"
                    data-handoff-badge="true"
                    className="h-5 gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
                  >
                    <ArrowRightLeft aria-hidden="true" className="size-3 shrink-0" />
                    <span>由 {handoffFromName} 转交</span>
                  </Badge>
                ))}
              {runSummary?.execution_identity && (
                <span className="text-xs text-[var(--nw-text-tertiary)]">
                  · {runSummary.execution_identity}
                </span>
              )}
            </div>

            {hasTaskList && effectiveReply.taskList && (
              <PinnedTaskList
                taskList={effectiveReply.taskList}
                defaultOpen
                className="mx-0 mb-0"
              />
            )}

            <RunProcess reply={effectiveReply} />

            {showQueued && (
              <div
                data-task-queued-banner
                role="status"
                className="flex items-center justify-between gap-2 rounded-lg border border-dashed border-border bg-[var(--nw-surface-muted)] px-3 py-2 text-xs text-muted-foreground"
              >
                <span className="flex min-w-0 items-center gap-2">
                  <Timer className="size-3.5 shrink-0 text-[var(--nw-text-tertiary)]" />
                  <span className="truncate">排队等待中，前方任务完成后将自动开始执行</span>
                </span>
                {canEditQueued && (
                  <button
                    type="button"
                    onClick={() => {
                      setQueuedDraft(queuedEditedText ?? triggerMessage?.content ?? '');
                      setQueuedEditOpen(true);
                    }}
                    className="inline-flex shrink-0 cursor-pointer items-center gap-1 font-medium text-primary hover:underline"
                  >
                    <Pencil className="size-3" />
                    编辑指令
                  </button>
                )}
              </div>
            )}

            {showThinking && <ThinkingIndicator />}

            {answerText && <Markdown content={answerText} streaming={isRunning && !isQueued} />}

            {isFailed && (
              <Alert
                variant="destructive"
                className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
              >
                <AlertCircle />
                <AlertTitle>{failure.title}</AlertTitle>
                {failure.detail && <AlertDescription>{failure.detail}</AlertDescription>}
              </Alert>
            )}

            {state === 'cancelled' && <p className="text-xs text-muted-foreground">已停止生成</p>}

            {artifacts.length > 0 && <FileChips files={artifacts} />}
          </div>

          {steerings.map((steer) => (
            <div
              key={steer.id}
              className="flex items-start gap-2 rounded-xl border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/70 px-3 py-2 text-xs text-[var(--nw-type-accent)]"
            >
              <MessageSquarePlus className="mt-0.5 size-3.5 shrink-0" />
              <span className="min-w-0 flex-1 leading-relaxed break-words">
                <span className="font-semibold">
                  {steer.sender_name || '成员'} · {formatTime(steer.created_at)}：
                </span>
                {steer.content}
              </span>
            </div>
          ))}
        </div>
      </div>

      <div className="shrink-0 border-t border-border bg-background p-3">
        <AnimatePresence initial={false}>
          {canApprove && approval && isHumanInterrupt(state, interruptKind) && (
            <motion.div
              key={approval.id}
              data-task-approval-dock={runId}
              initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
              animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
              exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
              transition={popTransition}
              className="relative z-10 mb-2.5 origin-bottom"
            >
              <ApprovalCard
                approval={approval}
                onDecide={handleDecide}
                headerBadge={
                  <Badge
                    variant="outline"
                    className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                  >
                    待你审批
                  </Badge>
                }
                identityNote={runSummary?.execution_identity}
              />
            </motion.div>
          )}
        </AnimatePresence>

        <div className="flex flex-col gap-2 rounded-2xl border border-border bg-card px-3 py-2.5 shadow-[var(--nw-composer-shadow)] focus-within:border-[var(--nw-primary-border)] focus-within:shadow-[var(--nw-composer-focus-shadow)]">
          <textarea
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={handleKeyDown}
            rows={2}
            disabled={!isRunning}
            aria-label="向任务补充上下文"
            placeholder={
              isQueued
                ? '排队等待中，可编辑排队指令或补充说明，Enter 发送…'
                : isRunning
                  ? '运行中可随时补充上下文或调整要求，Enter 发送…'
                  : '当前任务已结束，请在群聊中基于结果继续追问'
            }
            className="max-h-32 w-full resize-none bg-transparent text-sm leading-6 text-foreground outline-none placeholder:text-muted-foreground disabled:cursor-not-allowed disabled:opacity-60"
          />
          <div className="flex items-center justify-between gap-2">
            <input
              ref={fileInputRef}
              type="file"
              multiple
              hidden
              onChange={(event) => void handleUploadSpaceFiles(event)}
            />
            <DropdownMenu>
              <DropdownMenuTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-sm"
                    loading={uploading}
                    aria-label="添加附件"
                    className="rounded-full text-muted-foreground hover:text-foreground"
                  />
                }
              >
                {!uploading && <Paperclip className="size-4" />}
              </DropdownMenuTrigger>
              <DropdownMenuContent side="top" align="start" className="w-48">
                <DropdownMenuItem onClick={() => fileInputRef.current?.click()}>
                  <Upload className="size-4" />
                  上传本地文件到群文件
                </DropdownMenuItem>
                {onOpenFiles && (
                  <DropdownMenuItem onClick={onOpenFiles}>
                    <FolderOpen className="size-4" />
                    打开群文件目录
                  </DropdownMenuItem>
                )}
              </DropdownMenuContent>
            </DropdownMenu>

            {isRunning && !hasText ? (
              <Button
                type="button"
                variant="default"
                size="icon-sm"
                loading={cancelling}
                onClick={() => void handleCancel()}
                aria-label="停止任务"
                className="shrink-0 rounded-full"
              >
                {!cancelling && <Square className="size-3.5 fill-current" />}
              </Button>
            ) : (
              <Button
                type="button"
                variant="default"
                size="icon-sm"
                disabled={!isRunning || !hasText}
                loading={sending}
                onClick={() => void handleSendSteer()}
                aria-label="发送补充"
                className="shrink-0 rounded-full"
              >
                {!sending && <ArrowUp className="size-4" />}
              </Button>
            )}
          </div>
        </div>
      </div>

      <Dialog
        open={queuedEditOpen}
        onOpenChange={(next) => {
          if (!next && !savingQueued) setQueuedEditOpen(false);
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>编辑排队任务指令</DialogTitle>
            <DialogDescription>
              修改尚未开始执行的任务指令（版本号 v{runVersion}）。
            </DialogDescription>
          </DialogHeader>
          <Textarea
            value={queuedDraft}
            onChange={(e) => setQueuedDraft(e.target.value)}
            rows={5}
            disabled={savingQueued}
            placeholder="输入更新后的任务指令正文…"
            className="min-h-28 resize-y"
            autoFocus
          />
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setQueuedEditOpen(false)}
              disabled={savingQueued}
            >
              取消
            </Button>
            <Button
              type="button"
              loading={savingQueued}
              disabled={!queuedDraft.trim()}
              onClick={() => void handleSaveQueuedInput()}
            >
              保存修改
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
