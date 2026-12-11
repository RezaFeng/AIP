import { useQuery } from '@tanstack/react-query';
import { AlertCircle, ArrowLeft, Bot, Paperclip, RefreshCw, Send, Square, X } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState, type KeyboardEvent } from 'react';
import { toast } from 'sonner';
import {
  artifactApi,
  runApi,
  sessionApi,
  terminalStates,
  type Artifact,
  type FileRef,
  type InterruptKind,
  type RunState,
  type RunStream,
  type SubagentThreadTurn,
} from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { ApprovalCard } from './ApprovalCard';
import { FileChips } from './FileChip';
import { failureLabel } from './labels';
import { Markdown } from './Markdown';
import { useChatCache, useSubagentDetail } from './queries';
import {
  answerOf,
  applyFrame,
  applyRunState,
  approvalFromInterrupt,
  emptyReply,
  isTerminalFrame,
  replyFromTurnFrames,
  type Reply,
  type SubagentReply,
} from './reply';
import { RunProcess } from './RunProcess';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  triggerSourceLabel,
  workspaceModeLabel,
} from './subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from './submit';

interface Props {
  sessionId: string;
  threadId: string;
  fallbackTitle: string;
  sessionArchived: boolean;
  mainRunActive: boolean;
  liveSubagent?: SubagentReply;
  onBack: () => void;
}

interface QueuedMessage {
  text: string;
  attachments: Artifact[];
}

interface OptimisticTurn {
  runId: string;
  text: string;
  attachments: Artifact[];
  createdAt: string;
}

function artifactToFileRef(item: Artifact): FileRef {
  return {
    artifact_id: item.id,
    filename: item.filename,
    media_type: item.media_type,
    byte_size: item.byte_size,
    available: true,
    included_in_context: true,
  };
}

function toFileRefs(
  items: Array<{
    artifact_id: string;
    filename: string;
    media_type?: string;
    byte_size?: number;
    available?: boolean;
    included_in_context?: boolean;
  }>,
): FileRef[] {
  return items.map((item) => ({
    artifact_id: item.artifact_id,
    filename: item.filename,
    media_type: item.media_type ?? 'application/octet-stream',
    byte_size: item.byte_size ?? 0,
    available: item.available !== false,
    included_in_context: item.included_in_context,
  }));
}

function liveSubagentToReply(sub: SubagentReply): Reply {
  return {
    runId: sub.id,
    state: sub.state,
    failureCode: sub.failureCode,
    interruptKind: sub.interruptKind,
    steps: [
      ...(sub.reasoning
        ? [{ kind: 'reasoning' as const, id: `r-${sub.id}`, text: sub.reasoning }]
        : []),
      ...sub.calls.map((call) => ({ kind: 'call' as const, id: call.toolCallId, call })),
    ],
    answerId: null,
    artifacts: sub.artifacts,
    subagents: [],
    elapsedMs: sub.elapsedMs,
    cursor: 0,
  };
}

/** 独立子智能体中断处置：拉取挂起中断并直接复用主对话 ApprovalCard。 */
function SubagentInterruptBox({ runId, onResolved }: { runId: string; onResolved: () => void }) {
  const { data: approval, isPending } = useQuery({
    queryKey: ['subagent-pending-interrupt', runId],
    queryFn: ({ signal }) =>
      runApi
        .interrupts(runId, 'pending', signal)
        .then((items) => (items[0] ? (approvalFromInterrupt(items[0]) ?? null) : null)),
  });

  const handleDecide = useCallback(
    async (decision: ApprovalDecision) => {
      if (!approval) return;
      await resolveInterrupt(runId, approval.id, decision);
      onResolved();
    },
    [approval, onResolved, runId],
  );

  if (isPending) return <Skeleton className="h-24 w-full rounded-xl" />;
  if (!approval) return null;
  return <ApprovalCard approval={approval} onDecide={handleDecide} />;
}

/** 工作区中的单个协作成员独立标签页：查看完整多轮过程、处理审批并直接补充上下文。 */
export function SubagentTab({
  sessionId,
  threadId,
  fallbackTitle,
  sessionArchived,
  mainRunActive,
  liveSubagent,
  onBack,
}: Props) {
  const cache = useChatCache();
  const detailQuery = useSubagentDetail(sessionId, threadId, true);
  const detail = detailQuery.data;

  const [inputValue, setInputValue] = useState('');
  const [attachments, setAttachments] = useState<Artifact[]>([]);
  const [uploading, setUploading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [queued, setQueued] = useState<QueuedMessage | null>(null);
  const [expandedPrompts, setExpandedPrompts] = useState<Record<string, boolean>>({});
  const [directReply, setDirectReply] = useState<Reply | null>(null);
  const [optimisticTurn, setOptimisticTurn] = useState<OptimisticTurn | null>(null);

  const streamAbortRef = useRef<AbortController | null>(null);
  const attachedRunIdRef = useRef<string | null>(null);
  const bodyRef = useRef<HTMLDivElement>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);

  const stopDirectStream = useCallback(() => {
    streamAbortRef.current?.abort();
    streamAbortRef.current = null;
    attachedRunIdRef.current = null;
  }, []);

  useEffect(() => stopDirectStream, [stopDirectStream]);

  const refreshAll = useCallback(() => {
    void Promise.all([
      cache.refreshSubagentDetail(sessionId, threadId),
      cache.refreshSubagents(sessionId),
      cache.refreshSession(sessionId),
    ]);
  }, [cache, sessionId, threadId]);

  // 主控多路复用流中该子代理状态变化时静默刷新详情
  const liveStateKey = liveSubagent ? `${liveSubagent.id}:${liveSubagent.state}` : '';
  useEffect(() => {
    if (!liveStateKey) return;
    void cache.refreshSubagentDetail(sessionId, threadId);
  }, [cache, liveStateKey, sessionId, threadId]);

  const followDirectStream = useCallback(
    async (runId: string, initialStream?: RunStream) => {
      stopDirectStream();
      const abort = new AbortController();
      streamAbortRef.current = abort;
      attachedRunIdRef.current = runId;

      let current = emptyReply(runId);
      setDirectReply(current);

      const finish = async () => {
        if (abort.signal.aborted) return;
        stopDirectStream();
        await Promise.all([
          cache.refreshSubagentDetail(sessionId, threadId),
          cache.refreshSubagents(sessionId),
          cache.refreshSession(sessionId),
        ]);
        if (!abort.signal.aborted) {
          setDirectReply(null);
          setOptimisticTurn(null);
        }
      };

      const consume = async (
        events: AsyncGenerator<
          Awaited<ReturnType<typeof runApi.observe>> extends AsyncGenerator<infer E> ? E : never
        >,
      ) => {
        for await (const event of events) {
          if (abort.signal.aborted) return true;
          if (event.kind === 'frame') {
            if (event.frame.sequence <= current.cursor) continue;
            current = applyFrame(current, event.frame);
            setDirectReply(current);
            if (isTerminalFrame(event.frame)) {
              await finish();
              return true;
            }
          } else if (event.kind === 'run-state') {
            current = applyRunState(current, event.run);
            setDirectReply(current);
            if (terminalStates.has(event.run.state)) {
              await finish();
              return true;
            }
          } else if (event.kind === 'resource') {
            void cache.refreshSubagentDetail(sessionId, threadId);
          }
        }
        return false;
      };

      try {
        if (initialStream) {
          if (initialStream.after > 0) {
            const snap = await runApi.snapshot(runId, abort.signal);
            for (const frame of snap.events) {
              if (frame.sequence > initialStream.after) break;
              current = applyFrame(current, frame);
            }
            setDirectReply(current);
          }
          const done = await consume(initialStream.events);
          if (done || abort.signal.aborted) return;
        } else {
          const snap = await runApi.snapshot(runId, abort.signal);
          if (abort.signal.aborted) return;
          for (const frame of snap.events) {
            current = applyFrame(current, frame);
          }
          current = applyRunState(current, snap.run);
          setDirectReply(current);
          if (terminalStates.has(snap.run.state)) {
            await finish();
            return;
          }
        }

        const done = await consume(runApi.observe(runId, current.cursor, abort.signal, false));
        if (!done && !abort.signal.aborted) {
          const latest = await runApi.get(runId, abort.signal).catch(() => null);
          if (latest && terminalStates.has(latest.state)) {
            await finish();
          }
        }
      } catch (error) {
        if (!abort.signal.aborted) {
          console.error('协作成员事件流中断', error);
          void cache.refreshSubagentDetail(sessionId, threadId);
        }
      }
    },
    [cache, sessionId, stopDirectStream, threadId],
  );

  // 打开标签页时，若该子智能体处于直聊运行中（非主控多路复用流），自动重连观察流
  useEffect(() => {
    if (
      !detail ||
      liveSubagent ||
      terminalStates.has(detail.latest_state) ||
      directReply?.runId === detail.latest_run_id ||
      attachedRunIdRef.current === detail.latest_run_id
    ) {
      return;
    }
    void followDirectStream(detail.latest_run_id);
  }, [detail, directReply?.runId, followDirectStream, liveSubagent]);

  const directActive = directReply && !terminalStates.has(directReply.state) ? directReply : null;
  const activeRunId =
    directActive?.runId ??
    (liveSubagent && !terminalStates.has(liveSubagent.state)
      ? liveSubagent.id
      : detail && !terminalStates.has(detail.latest_state)
        ? detail.latest_run_id
        : null);

  const activeState: RunState =
    directActive?.state ?? liveSubagent?.state ?? detail?.latest_state ?? 'completed';
  const activeInterrupt: InterruptKind | null =
    directActive?.interruptKind ?? liveSubagent?.interruptKind ?? detail?.interrupt_kind ?? null;

  const canSteer = Boolean(activeRunId && activeState !== 'cancel_requested');
  const effectiveMainActive = mainRunActive || Boolean(detail?.main_run_active);

  const dispatchDirectTurn = useCallback(
    async (text: string, files: Artifact[]) => {
      setSubmitting(true);
      try {
        const stream = await sessionApi.submitSubagentRun(sessionId, threadId, {
          input_text: text,
          require_mcp_approval: false,
          artifact_ids: files.map((f) => f.id),
          context_artifact_ids: files.map((f) => f.id),
        });
        setOptimisticTurn({
          runId: stream.runId,
          text,
          attachments: files,
          createdAt: new Date().toISOString(),
        });
        void followDirectStream(stream.runId, stream);
        requestAnimationFrame(() => {
          if (bodyRef.current) {
            bodyRef.current.scrollTop = bodyRef.current.scrollHeight;
          }
        });
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '发送补充信息失败');
      } finally {
        setSubmitting(false);
      }
    },
    [followDirectStream, sessionId, threadId],
  );

  // 主控汇总结束且成员空闲后自动发出排队消息
  useEffect(() => {
    if (!queued || sessionArchived || effectiveMainActive || canSteer || submitting) return;
    const pending = queued;
    const timer = setTimeout(() => {
      setQueued(null);
      void dispatchDirectTurn(pending.text, pending.attachments);
    }, 0);
    return () => clearTimeout(timer);
  }, [canSteer, dispatchDirectTurn, effectiveMainActive, queued, sessionArchived, submitting]);

  const handleUploadFile = async (file: File) => {
    setUploading(true);
    try {
      const [uploaded] = await artifactApi.upload([file]);
      if (uploaded) setAttachments((prev) => [...prev, uploaded]);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '上传附件失败');
    } finally {
      setUploading(false);
    }
  };

  const handleSend = async () => {
    const trimmed = inputValue.trim();
    if ((!trimmed && attachments.length === 0) || submitting || sessionArchived) return;

    if (canSteer && activeRunId) {
      if (!trimmed) {
        toast.info('运行中补充信息请输入文字内容');
        return;
      }
      setSubmitting(true);
      try {
        await runApi.steer(activeRunId, trimmed);
        setInputValue('');
        toast.success('已补充引导给运行中的 AI员工');
        void cache.refreshSubagentDetail(sessionId, threadId);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '发送补充引导失败');
      } finally {
        setSubmitting(false);
      }
      return;
    }

    const contentToSend = trimmed || '请查看我上传的附件并继续处理。';
    const filesToSend = attachments;

    if (effectiveMainActive) {
      setQueued((prev) =>
        prev
          ? {
              text: `${prev.text}\n${contentToSend}`,
              attachments: [...prev.attachments, ...filesToSend],
            }
          : { text: contentToSend, attachments: filesToSend },
      );
      setInputValue('');
      setAttachments([]);
      toast.info('已加入排队，主控本轮汇总完成后将自动发送');
      return;
    }

    setInputValue('');
    setAttachments([]);
    await dispatchDirectTurn(contentToSend, filesToSend);
  };

  const handleCancel = async () => {
    if (!activeRunId || cancelling) return;
    setCancelling(true);
    try {
      await runApi.cancel(activeRunId);
      refreshAll();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '停止运行失败');
    } finally {
      setCancelling(false);
    }
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      void handleSend();
    }
  };

  const title = detail?.display_name || detail?.agent_name || fallbackTitle;
  const roleName =
    detail?.agent_name && detail.agent_name !== title ? detail.agent_name : undefined;
  const tone = subagentStateTone(activeState, activeInterrupt);
  const showOptimistic = Boolean(
    optimisticTurn && !(detail?.turns ?? []).some((t) => t.run_id === optimisticTurn.runId),
  );

  const composerDisabled = sessionArchived;
  const sendLabel = canSteer ? '补充发送' : effectiveMainActive ? '排队发送' : '发送';
  const placeholder = sessionArchived
    ? '当前对话已归档，取消归档后可继续沟通'
    : canSteer
      ? '运行中可随时补充上下文或调整要求，Enter 发送…'
      : effectiveMainActive
        ? '主控正在汇总，发送后将自动排队并在汇总后继续…'
        : `继续向「${title}」补充上下文或提问，Enter 发送…`;

  const turnReplies = useMemo(() => {
    const map = new Map<string, Reply>();
    for (const turn of detail?.turns ?? []) {
      map.set(turn.run_id, replyFromTurnFrames(turn));
    }
    return map;
  }, [detail?.turns]);

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2">
        <div className="flex min-w-0 flex-1 items-center gap-2">
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  onClick={onBack}
                  aria-label="返回协作成员列表"
                />
              }
            >
              <ArrowLeft className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>返回协作成员列表</TooltipContent>
          </Tooltip>
          <span className="truncate text-sm font-semibold text-foreground" title={title}>
            {title}
          </span>
          {roleName && (
            <span className="hidden truncate text-xs text-muted-foreground sm:inline">
              · {roleName}
            </span>
          )}
          {detail?.workspace_mode && (
            <Badge variant="secondary" className="shrink-0 font-normal">
              {workspaceModeLabel(detail.workspace_mode)}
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
            {subagentStateLabel(activeState, activeInterrupt)}
          </Badge>
        </div>

        <span className="hidden shrink-0 items-center gap-1 text-xs text-[var(--nw-success)] md:inline-flex">
          <RefreshCw className="size-3" />
          自动同步至主对话
        </span>
      </div>

      <div ref={bodyRef} className="min-h-0 flex-1 overflow-y-auto px-4 py-3">
        {detailQuery.error && (
          <Alert
            variant="destructive"
            className="mb-3 border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
          >
            <AlertCircle />
            <AlertTitle>
              {detailQuery.error instanceof Error ? detailQuery.error.message : '加载协作记录失败'}
            </AlertTitle>
          </Alert>
        )}

        {detailQuery.isPending && !detail ? (
          <div className="flex flex-col gap-3">
            <Skeleton className="h-16 w-full rounded-lg" />
            <Skeleton className="h-28 w-full rounded-lg" />
            <Skeleton className="h-20 w-4/5 rounded-lg" />
          </div>
        ) : !detail ? (
          <EmptyState compact description="暂无该协作成员的对话记录" />
        ) : (
          <div className="flex flex-col gap-4">
            {(detail.turns ?? []).map((turn) => (
              <SubagentTurnSection
                key={turn.run_id}
                turn={turn}
                agentName={detail.agent_name || title}
                baseReply={turnReplies.get(turn.run_id)}
                directReply={directReply?.runId === turn.run_id ? directReply : undefined}
                liveSubagent={liveSubagent?.id === turn.run_id ? liveSubagent : undefined}
                promptExpanded={Boolean(expandedPrompts[turn.run_id])}
                onTogglePrompt={() =>
                  setExpandedPrompts((prev) => ({
                    ...prev,
                    [turn.run_id]: !prev[turn.run_id],
                  }))
                }
                onInterruptResolved={() => {
                  refreshAll();
                  if (!liveSubagent) void followDirectStream(turn.run_id);
                }}
              />
            ))}

            {showOptimistic && optimisticTurn && (
              <section className="flex flex-col gap-3">
                <div className="flex flex-col gap-2 rounded-lg bg-[var(--nw-primary-subtle)] px-3.5 py-2.5">
                  <div className="flex items-center gap-2 text-xs">
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-primary-border)] bg-background/80 font-normal text-[var(--nw-type-accent)]"
                    >
                      {triggerSourceLabel('user_direct')}
                    </Badge>
                    <time className="text-[var(--nw-text-tertiary)]">
                      {formatTime(optimisticTurn.createdAt)}
                    </time>
                  </div>
                  <p className="text-sm leading-relaxed whitespace-pre-wrap text-foreground">
                    {optimisticTurn.text}
                  </p>
                  {optimisticTurn.attachments.length > 0 && (
                    <FileChips files={optimisticTurn.attachments.map(artifactToFileRef)} />
                  )}
                </div>

                {directReply && (
                  <div className="flex flex-col gap-2">
                    <div className="flex items-center gap-2">
                      <Bot className="size-3.5 text-primary" />
                      <span className="text-xs font-semibold text-foreground">
                        {detail.agent_name || title}
                      </span>
                      <Badge
                        variant="outline"
                        className={cn(
                          'gap-1 font-normal',
                          TONE_BADGE_CLASS[
                            subagentStateTone(directReply.state, directReply.interruptKind)
                          ],
                        )}
                      >
                        {subagentStateLabel(directReply.state, directReply.interruptKind)}
                      </Badge>
                    </div>
                    <RunProcess reply={directReply} />
                    {answerOf(directReply) && (
                      <Markdown
                        content={answerOf(directReply)}
                        streaming={!terminalStates.has(directReply.state)}
                      />
                    )}
                  </div>
                )}
              </section>
            )}
          </div>
        )}
      </div>

      <footer className="flex shrink-0 flex-col gap-2 border-t border-border bg-background p-3">
        {queued && (
          <div
            role="status"
            className="flex items-center justify-between gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-3 py-1.5 text-xs text-[var(--nw-type-accent)]"
          >
            <span className="min-w-0 flex-1 truncate" title={queued.text}>
              已排队，待主控本轮汇总完成后自动发送：{queued.text}
            </span>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => setQueued(null)}
              className="shrink-0"
            >
              取消
            </Button>
          </div>
        )}

        <div className="flex flex-col gap-2 rounded-xl border border-[var(--nw-primary-border)] bg-background p-2.5 focus-within:ring-2 focus-within:ring-ring/20">
          {attachments.length > 0 && (
            <div className="flex flex-wrap gap-1.5">
              {attachments.map((file) => (
                <Badge key={file.id} variant="secondary" className="gap-1 pr-1 font-normal">
                  <span className="max-w-[160px] truncate">{file.filename}</span>
                  <button
                    type="button"
                    aria-label={`移除 ${file.filename}`}
                    onClick={() =>
                      setAttachments((prev) => prev.filter((item) => item.id !== file.id))
                    }
                    className="cursor-pointer rounded-xs p-0.5 hover:bg-accent"
                  >
                    <X className="size-3" />
                  </button>
                </Badge>
              ))}
            </div>
          )}

          <Textarea
            value={inputValue}
            disabled={composerDisabled}
            placeholder={placeholder}
            rows={2}
            onChange={(event) => setInputValue(event.target.value)}
            onKeyDown={handleKeyDown}
            aria-label="向协作成员补充上下文"
            className="min-h-10 resize-none border-0 bg-transparent p-0 text-sm shadow-none focus-visible:ring-0"
          />

          <div className="flex items-center justify-between gap-2">
            <div className="flex items-center gap-1">
              <input
                ref={fileInputRef}
                type="file"
                hidden
                onChange={(event) => {
                  const file = event.target.files?.[0];
                  event.target.value = '';
                  if (file) void handleUploadFile(file);
                }}
              />
              {!canSteer && (
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        loading={uploading}
                        disabled={composerDisabled}
                        aria-label="上传附件给当前协作成员"
                        onClick={() => fileInputRef.current?.click()}
                      />
                    }
                  >
                    {!uploading && <Paperclip className="size-4" />}
                  </TooltipTrigger>
                  <TooltipContent>上传补充材料</TooltipContent>
                </Tooltip>
              )}
            </div>

            <div className="flex items-center gap-2">
              {canSteer && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  loading={cancelling}
                  onClick={() => void handleCancel()}
                  className="h-7 gap-1 border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] px-2.5 text-xs text-[var(--nw-error)] hover:bg-[var(--nw-error-bg)]"
                >
                  {!cancelling && <Square className="size-3" />}
                  停止
                </Button>
              )}
              <Button
                type="button"
                size="sm"
                loading={submitting}
                disabled={composerDisabled || (!inputValue.trim() && attachments.length === 0)}
                onClick={() => void handleSend()}
                className="h-7 gap-1 px-3 text-xs"
              >
                {!submitting && <Send className="size-3" />}
                {sendLabel}
              </Button>
            </div>
          </div>
        </div>
      </footer>
    </div>
  );
}

function SubagentTurnSection({
  turn,
  agentName,
  baseReply,
  directReply,
  liveSubagent,
  promptExpanded,
  onTogglePrompt,
  onInterruptResolved,
}: {
  turn: SubagentThreadTurn;
  agentName: string;
  baseReply?: Reply;
  directReply?: Reply;
  liveSubagent?: SubagentReply;
  promptExpanded: boolean;
  onTogglePrompt: () => void;
  onInterruptResolved: () => void;
}) {
  const turnState: RunState = directReply?.state ?? liveSubagent?.state ?? turn.state;
  const turnInterrupt: InterruptKind | null =
    directReply?.interruptKind ?? liveSubagent?.interruptKind ?? turn.interrupt_kind ?? null;
  const active = !terminalStates.has(turnState);
  const needsHuman = isHumanInterrupt(turnState, turnInterrupt);
  const tone = subagentStateTone(turnState, turnInterrupt);

  const processReply = directReply
    ? directReply
    : liveSubagent
      ? liveSubagentToReply(liveSubagent)
      : baseReply;

  const answer = directReply
    ? answerOf(directReply) || turn.answer
    : liveSubagent
      ? liveSubagent.answer || turn.answer
      : turn.answer || turn.partial_content || '';

  const isDelegation = turn.trigger_source === 'delegation';
  const isLongDelegation =
    isDelegation &&
    Boolean(turn.input_text) &&
    (turn.input_text.length > 180 || turn.input_text.split('\n').length > 4);

  const inputFiles = toFileRefs(turn.attachments ?? []);
  const outputFiles = toFileRefs(turn.artifacts ?? []);

  return (
    <section className="flex flex-col gap-3">
      {(turn.input_text || inputFiles.length > 0) && (
        <div
          className={cn(
            'flex flex-col gap-2 rounded-lg px-3.5 py-2.5',
            isDelegation
              ? 'border border-border bg-[var(--nw-surface-muted)]'
              : 'bg-[var(--nw-primary-subtle)]',
          )}
        >
          <div className="flex items-center justify-between gap-2 text-xs">
            <div className="flex items-center gap-2">
              <Badge
                variant="outline"
                className={cn(
                  'font-normal',
                  isDelegation
                    ? 'border-border bg-background text-muted-foreground'
                    : 'border-[var(--nw-primary-border)] bg-background/80 text-[var(--nw-type-accent)]',
                )}
              >
                {triggerSourceLabel(turn.trigger_source)}
              </Badge>
              {turn.created_at && (
                <time className="text-[var(--nw-text-tertiary)]">
                  {formatTime(turn.created_at)}
                </time>
              )}
            </div>
            {isLongDelegation && (
              <button
                type="button"
                onClick={onTogglePrompt}
                className="cursor-pointer text-xs font-medium text-primary hover:underline"
              >
                {promptExpanded ? '收起委派指令' : '展开完整委派指令'}
              </button>
            )}
          </div>
          {turn.input_text && (
            <p
              className={cn(
                'text-xs leading-relaxed whitespace-pre-wrap',
                isDelegation ? 'text-muted-foreground' : 'text-sm text-foreground',
                isLongDelegation && !promptExpanded && 'line-clamp-3',
              )}
            >
              {turn.input_text}
            </p>
          )}
          {inputFiles.length > 0 && <FileChips files={inputFiles} />}
        </div>
      )}

      <div className="flex flex-col gap-2.5">
        <div className="flex items-center gap-2">
          <Bot className="size-3.5 text-primary" />
          <span className="text-xs font-semibold text-foreground">{agentName}</span>
          <Badge variant="outline" className={cn('gap-1.5 font-normal', TONE_BADGE_CLASS[tone])}>
            <span
              aria-hidden="true"
              className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])}
            />
            {subagentStateLabel(turnState, turnInterrupt)}
          </Badge>
        </div>

        {needsHuman && (
          <SubagentInterruptBox runId={turn.run_id} onResolved={onInterruptResolved} />
        )}

        {processReply && <RunProcess reply={processReply} />}

        {answer && <Markdown content={answer} streaming={active} />}

        {turn.failure_code && (
          <Alert
            variant="destructive"
            className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
          >
            <AlertCircle />
            <AlertTitle>{failureLabel(turn.failure_code)}</AlertTitle>
          </Alert>
        )}

        {outputFiles.length > 0 && <FileChips files={outputFiles} />}
      </div>
    </section>
  );
}
