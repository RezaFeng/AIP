import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  AlertCircle,
  ArrowLeft,
  ArrowUp,
  Bot,
  MessageSquarePlus,
  Paperclip,
  Square,
} from 'lucide-react';
import { useEffect, useMemo, useState, type KeyboardEvent } from 'react';
import { toast } from 'sonner';
import {
  runApi,
  terminalStates,
  type Artifact,
  type FileRef,
  type RunSteerResult,
} from '@/api/chat';
import type { SpaceMessage, SpaceRunSummary } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { ApprovalCard } from '../ApprovalCard';
import { FileChips } from '../FileChip';
import { failureDisplay } from '../labels';
import { Markdown } from '../Markdown';
import {
  answerOf,
  applyFrame,
  applyRunState,
  approvalFromInterrupt,
  emptyReply,
  type Reply,
} from '../reply';
import { RunProcess } from '../RunProcess';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  workspaceModeLabel,
} from '../subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from '../submit';
import { ThinkingIndicator } from '../ThinkingIndicator';
import { useSpaceCache } from './queries';

interface Props {
  spaceId: string;
  runId: string;
  fallbackTitle: string;
  runSummary?: SpaceRunSummary;
  triggerMessage?: SpaceMessage;
  onBack: () => void;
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

/** 协作群单 AI员工任务独立标签页：直接对接 v2 /runs/{runId} 全链路（详情、实时 AG-UI 流、中断审批、交付物、steer 与停止）。 */
export function SpaceTaskTab({
  spaceId,
  runId,
  fallbackTitle,
  runSummary,
  triggerMessage,
  onBack,
}: Props) {
  const queryClient = useQueryClient();
  const cache = useSpaceCache();
  const [input, setInput] = useState('');
  const [sending, setSending] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [liveReply, setLiveReply] = useState<Reply>(() => emptyReply(runId));
  const [steerings, setSteerings] = useState<RunSteerResult[]>([]);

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

  useEffect(() => {
    const abort = new AbortController();

    async function observe() {
      try {
        for await (const ev of runApi.observe(runId, 0, abort.signal, true)) {
          if (abort.signal.aborted) return;
          if (ev.kind === 'frame') {
            setLiveReply((prev) => applyFrame(prev, ev.frame));
          } else if (ev.kind === 'run-state') {
            setLiveReply((prev) => applyRunState(prev, ev.run));
          }
        }
      } catch {
        // 断流或取消时交由 runQuery / interruptsQuery 状态兜底
      } finally {
        if (!abort.signal.aborted) {
          void queryClient.invalidateQueries({ queryKey: ['space-run-v2', runId] });
          void queryClient.invalidateQueries({ queryKey: ['space-run-interrupts', runId] });
          void queryClient.invalidateQueries({ queryKey: ['space-run-artifacts', runId] });
        }
      }
    }

    void observe();
    return () => abort.abort();
  }, [queryClient, runId]);

  const run = runQuery.data;
  const effectiveReply = useMemo(() => {
    if (!run) return liveReply;
    return applyRunState(liveReply, run);
  }, [liveReply, run]);

  const pendingInterrupt = useMemo(
    () =>
      (interruptsQuery.data ?? []).find((i) => i.state === 'pending' && i.kind !== 'delegation'),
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

  const state = run?.state ?? runSummary?.state ?? effectiveReply.state;
  const interruptKind =
    pendingInterrupt?.kind ?? run?.interrupt_kind ?? runSummary?.interrupt_kind ?? null;
  const tone = subagentStateTone(state, interruptKind);
  const isRunning = !terminalStates.has(state);
  const hasText = input.trim().length > 0;
  const agentName = runSummary?.agent_name ?? run?.display_name ?? 'AI员工';
  const answerText = answerOf(effectiveReply);
  const canApprove =
    pendingInterrupt?.can_current_user_approve ?? runSummary?.can_current_user_approve ?? false;
  const approverLabel = canApprove ? '待你审批' : '仅指定审批人可确认';
  const failureCode = run?.failure_code ?? runSummary?.failure_code ?? effectiveReply.failureCode;
  const failure = failureDisplay(failureCode, effectiveReply.failureMessage);
  const isFailed = state === 'failed' || state === 'timed_out';
  const showThinking =
    isRunning &&
    !answerText &&
    effectiveReply.steps.length === 0 &&
    !isHumanInterrupt(state, interruptKind);

  const handleDecide = async (decision: ApprovalDecision) => {
    if (!approval) return;
    await resolveInterrupt(runId, approval.id, decision);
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
          <span className="truncate text-xs text-muted-foreground">· {agentName}</span>
        </div>

        <div className="flex shrink-0 items-center gap-1.5">
          {runSummary?.triggered_by_name && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {runSummary.triggered_by_name}发起
            </Badge>
          )}
          {run?.workspace_mode && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {workspaceModeLabel(run.workspace_mode)}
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
          {triggerMessage && (
            <div className="flex flex-col items-end gap-1">
              <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
                来自群聊 · {triggerMessage.sender_name} · {formatTime(triggerMessage.created_at)}
              </Badge>
              <div className="max-w-[90%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-3.5 py-2.5 text-sm leading-relaxed text-foreground">
                {triggerMessage.content}
              </div>
            </div>
          )}

          <div className="flex flex-col gap-2.5">
            <div className="flex items-center gap-2">
              <span className="inline-flex size-6 items-center justify-center rounded-md bg-[var(--nw-primary-subtle)] text-primary">
                <Bot className="size-3.5" />
              </span>
              <span className="text-sm font-semibold text-foreground">{agentName}</span>
              {runSummary?.execution_identity && (
                <span className="text-xs text-[var(--nw-text-tertiary)]">
                  · {runSummary.execution_identity}
                </span>
              )}
            </div>

            <RunProcess reply={effectiveReply} />

            {showThinking && <ThinkingIndicator />}

            {answerText && <Markdown content={answerText} streaming={isRunning} />}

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

          {approval && isHumanInterrupt(state, interruptKind) && (
            <ApprovalCard
              approval={approval}
              onDecide={handleDecide}
              headerBadge={
                <Badge
                  variant="outline"
                  className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                >
                  {approverLabel}
                </Badge>
              }
              identityNote={runSummary?.execution_identity}
              readOnlyMessage={canApprove ? undefined : approverLabel}
            />
          )}
        </div>
      </div>

      <div className="shrink-0 border-t border-border bg-background p-3">
        <div className="flex flex-col gap-2 rounded-2xl border border-border bg-card px-3 py-2.5 shadow-[var(--nw-composer-shadow)] focus-within:border-[var(--nw-primary-border)] focus-within:shadow-[var(--nw-composer-focus-shadow)]">
          <textarea
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={handleKeyDown}
            rows={2}
            disabled={!isRunning}
            aria-label="向任务补充上下文"
            placeholder={
              isRunning
                ? '运行中可随时补充上下文或调整要求，Enter 发送…'
                : '当前任务已结束，请在群聊中基于结果继续追问'
            }
            className="max-h-32 w-full resize-none bg-transparent text-sm leading-6 text-foreground outline-none placeholder:text-muted-foreground disabled:cursor-not-allowed disabled:opacity-60"
          />
          <div className="flex items-center justify-between gap-2">
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              onClick={() => toast.info('可直接在群文件上传后引用')}
              aria-label="添加附件"
              className="rounded-full text-muted-foreground hover:text-foreground"
            >
              <Paperclip className="size-4" />
            </Button>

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
    </div>
  );
}
