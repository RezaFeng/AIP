import { MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  AlertCircle,
  CheckCircle2,
  ChevronRight,
  CircleAlert,
  Copy,
  Eye,
  LoaderCircle,
  MessageSquare,
  Reply,
  RotateCcw,
  ShieldAlert,
  Sparkles,
  Timer,
  Undo2,
  X,
} from 'lucide-react';
import { createContext, memo, useContext, useMemo } from 'react';
import { toast } from 'sonner';
import { terminalStates, type FileRef } from '@/api/chat';
import type { SpaceMessage, SpaceRole, SpaceRunSummary } from '@/api/spaces';
import { CopyActionButton } from '@/components/CopyActionButton';
import { MemberAvatar } from '@/components/EntityAvatar';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { buildAnnotationFallbackSummary } from '@/features/agent-runtime/annotationDraftStore';
import { ArtifactAnnotationsCard } from '@/features/agent-runtime/ArtifactAnnotationsCard';
import { useChatActions } from '@/features/agent-runtime/chatContext';
import { FileChips } from '@/features/agent-runtime/FileChip';
import { ChatMarkdownText } from '@/features/agent-runtime/Markdown';
import {
  AgentMessageHeader,
  MESSAGE_ACTION_BUTTON_CLASS,
  MESSAGE_HOVER_BAR_CLASS,
  UserMessageBubble,
} from '@/features/agent-runtime/MessagePrimitives';
import {
  answerOf,
  emptyReply,
  processSteps,
  type Reply as ChatReply,
} from '@/features/agent-runtime/reply';
import { useRunObservation } from '@/features/agent-runtime/runObserver';
import { RunProcess } from '@/features/agent-runtime/RunProcess';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '@/features/agent-runtime/subagentStatus';
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';
import { formatDuration, formatTime } from '@/utils/format';
import {
  useIsSpaceSeqHighlighted,
  useSpaceAutomationById,
  useSpaceFileRefs,
  useSpaceMember,
  useSpaceMessageBySeq,
  useSpaceQueuedAheadCount,
  useSpaceRunById,
  useSpaceSessionArchived,
} from './spaceLookupContext';
import {
  resolveEffectiveSpaceReply,
  resolveSpaceRunFailure,
  SpaceRunReplyBody,
} from './SpaceRunReplyBody';
import { cleanTopicTitle } from './SpaceTasksPanel';

const ROLE_LABELS: Record<SpaceRole, string> = {
  owner: '群主',
  admin: '管理员',
  member: '成员',
};

export interface SpaceAutomationDispatchPayload {
  kind: 'automation_dispatch';
  automation_id?: string;
  automation_name?: string;
  dispatch_id?: string;
  state?: string;
  trigger_source?: string;
  run_id?: string | null;
  interrupt_id?: string | null;
  reason_code?: string | null;
  paused_auto?: boolean;
  pause_reason?: string | null;
  files?: Array<{ file_id?: string; artifact_id: string; filename: string }>;
}

export interface SpaceOptimisticMeta {
  localId: string;
  status: 'sending' | 'failed';
  errorMessage?: string;
}

export interface SpaceMessageActions {
  currentUserId?: number;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenAutomation: (automationId: string, title: string, tone: SubagentTone) => void;
  onLocateMessage: (seq: number) => void;
  onQuoteFollowUp: (msg: SpaceMessage) => void;
  onContinueTopic: (sessionId: string, msg?: SpaceMessage) => void;
  onWithdrawMessage: (messageId: string) => Promise<void>;
  onApproveAutomation: (
    runId: string,
    interruptId: string,
    decision: 'once' | 'standing_grant' | 'reject',
  ) => Promise<void>;
  onRetryAutomation: (automationId: string) => Promise<void>;
  onRetryOptimistic?: (localId: string) => void;
  onDiscardOptimistic?: (localId: string) => void;
}

export const SpaceMessageActionsContext = createContext<SpaceMessageActions>({
  onOpenTask: () => undefined,
  onOpenAutomation: () => undefined,
  onLocateMessage: () => undefined,
  onQuoteFollowUp: () => undefined,
  onContinueTopic: () => undefined,
  onWithdrawMessage: async () => undefined,
  onApproveAutomation: async () => undefined,
  onRetryAutomation: async () => undefined,
});

function getSessionIdFromMsg(msg: SpaceMessage): string | undefined {
  const rawPayload = msg.payload as Record<string, unknown> | null | undefined;
  return (
    msg.session_id ||
    (typeof rawPayload?.session_id === 'string' ? rawPayload.session_id : undefined)
  );
}

function deriveTitleFromTrigger(run: SpaceRunSummary, triggerMsg?: SpaceMessage): string {
  const snippet = cleanTopicTitle(triggerMsg?.content);
  if (snippet) {
    return snippet.length > 32 ? `${snippet.slice(0, 32)}…` : snippet;
  }
  return `${run.agent_name} 任务`;
}

function resolveHandoffMeta(
  run?: SpaceRunSummary,
  payload?: Record<string, unknown> | null,
): { fromName: string; reason?: string } | null {
  const fromName =
    (typeof run?.handoff_from_agent_name === 'string' && run.handoff_from_agent_name.trim()) ||
    (typeof payload?.handoff_from_agent_name === 'string' &&
      payload.handoff_from_agent_name.trim()) ||
    '';
  const hasHandoffRunId = Boolean(
    run?.handoff_from_run_id ||
    (typeof payload?.handoff_from_run_id === 'string' && payload.handoff_from_run_id.trim()),
  );
  if (!fromName && !hasHandoffRunId) return null;
  const reason =
    (typeof run?.handoff_reason === 'string' && run.handoff_reason.trim()) ||
    (typeof payload?.handoff_reason === 'string' && payload.handoff_reason.trim()) ||
    undefined;
  return {
    fromName: fromName || '前置 AI员工',
    reason,
  };
}

function AutoSensedBadge({ msg }: { msg: SpaceMessage }) {
  const rawPayload = msg.payload as Record<string, unknown> | null | undefined;
  const directAutoSensed = rawPayload?.auto_sensed === true;
  const replied = useSpaceMessageBySeq(
    !directAutoSensed && msg.sender_type === 'agent' ? msg.reply_to_seq : null,
  );
  const repliedPayload = replied?.payload as Record<string, unknown> | null | undefined;
  const autoSensed =
    directAutoSensed || (msg.sender_type === 'agent' && repliedPayload?.auto_sensed === true);
  if (!autoSensed) return null;

  return (
    <Badge
      variant="outline"
      data-auto-sensed="true"
      className="h-5 gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-medium text-[var(--nw-type-accent)]"
    >
      <Sparkles className="size-3" />
      智能感知
    </Badge>
  );
}

/** AI员工回复/运行条目的原提问引用条：清晰标明回复哪位成员的哪条提问，点击定位原消息。 */
function SpaceReplyQuote({
  seq,
  message,
  fallbackSender,
  onLocate,
}: {
  seq: number;
  message?: SpaceMessage;
  fallbackSender?: string | null;
  onLocate: (seq: number) => void;
}) {
  const sender = message?.sender_name || fallbackSender || `消息 #${seq}`;
  let preview: string;
  if (!message) {
    preview = `点击定位原提问（#${seq}）`;
  } else if (message.withdrawn) {
    preview = '原消息已撤回';
  } else {
    const cleaned = cleanTopicTitle(message.content);
    if (cleaned) {
      preview = cleaned;
    } else if (message.annotations?.length) {
      preview = buildAnnotationFallbackSummary(message.annotations);
    } else if (message.artifact_ids?.length) {
      preview = `[附件 ${message.artifact_ids.length} 个]`;
    } else {
      preview = message.content.trim().replace(/\s+/g, ' ');
    }
  }

  return (
    <button
      type="button"
      data-reply-quote={seq}
      onClick={() => onLocate(seq)}
      title={preview}
      className="group/quote flex w-full max-w-full cursor-pointer items-center gap-2 rounded-r-md border-l-2 border-primary/50 bg-muted/50 px-2.5 py-1.5 text-left text-xs transition-colors hover:border-primary hover:bg-muted"
    >
      <Reply className="size-3 shrink-0 text-[var(--nw-text-tertiary)] group-hover/quote:text-primary" />
      <span className="shrink-0 font-medium text-foreground">{sender}</span>
      <span className="min-w-0 flex-1 truncate text-muted-foreground">{preview}</span>
      {message?.created_at && (
        <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
          {formatTime(message.created_at)}
        </span>
      )}
    </button>
  );
}

async function copyMessageText(text: string) {
  const ok = await copyText(text);
  if (ok) {
    toast.success('已复制');
  } else {
    toast.error('复制失败');
  }
}

/** 统一人类消息气泡（己方右对齐主蓝底白字 + 同事左对齐浅底气泡），细粒度订阅易变状态。 */
export const SpaceHumanMessage = memo(function SpaceHumanMessage({
  msg,
  isSelf,
  optimistic,
}: {
  msg: SpaceMessage;
  isSelf: boolean;
  optimistic?: SpaceOptimisticMeta;
}) {
  const actions = useContext(SpaceMessageActionsContext);
  const { annotationScope } = useChatActions();
  const isOptimistic = Boolean(isSelf && optimistic);
  const isSending = isSelf && optimistic?.status === 'sending';
  const isFailed = isSelf && optimistic?.status === 'failed';
  const sessionId = getSessionIdFromMsg(msg);
  const sessionArchived = useSpaceSessionArchived(sessionId);
  const canContinue = Boolean(sessionId && !sessionArchived);
  const replied = useSpaceMessageBySeq(msg.reply_to_seq);
  const member = useSpaceMember(isSelf ? null : msg.sender_user_id);
  const isHighlighted = useIsSpaceSeqHighlighted(isOptimistic ? null : msg.seq);
  const index = useAuiState((s) => s.message.index);
  const totalMessages = useAuiState((s) => s.thread.messages.length);
  const skipOffscreen = !isOptimistic && !isHighlighted && index < totalMessages - 8;
  const attachments = useSpaceFileRefs(msg.artifact_ids, isSelf);
  const annotations = msg.annotations ?? [];

  if (msg.withdrawn) {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="flex justify-center py-1">
        <span className="rounded-full bg-muted px-3 py-1 text-xs text-[var(--nw-text-tertiary)]">
          {isSelf ? '你撤回了一条消息' : `${msg.sender_name} 撤回了一条消息`}
        </span>
      </MessagePrimitive.Root>
    );
  }

  const hasReplySeq = msg.reply_to_seq !== null && msg.reply_to_seq !== undefined;
  const fallbackMentions = isSelf
    ? (msg.mentions ?? []).filter((m) => m.name.trim() && !msg.content.includes(`@${m.name}`))
    : [];
  const canShowContinue = !isOptimistic && canContinue && Boolean(sessionId);
  const canShowWithdraw = isSelf && !isOptimistic;
  const hasContextMenu = Boolean(msg.content) || canShowContinue || canShowWithdraw;

  const replyPill = hasReplySeq && (
    <button
      type="button"
      onClick={() => actions.onLocateMessage(msg.reply_to_seq!)}
      className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] text-muted-foreground hover:text-foreground"
    >
      <Reply className="size-3" />
      {replied ? `回复 ${replied.sender_name}` : `引用消息 #${msg.reply_to_seq}`}
    </button>
  );

  const bubbleBody = (
    <ContextMenu disabled={!hasContextMenu}>
      <ContextMenuTrigger
        render={
          <div
            className={cn(
              'flex max-w-[88%] flex-col gap-2 md:max-w-[80%]',
              isSelf ? 'items-end' : 'items-start',
            )}
          />
        }
      >
        {attachments.length > 0 &&
          (isSelf ? (
            <div className="flex w-full max-w-full justify-end">
              <FileChips files={attachments} align="end" />
            </div>
          ) : (
            <FileChips files={attachments} />
          ))}

        {annotations.length > 0 && (
          <ArtifactAnnotationsCard
            annotations={annotations}
            annotationScope={annotationScope}
            align={isSelf ? 'end' : 'start'}
            className="max-w-full md:max-w-full"
          />
        )}

        {msg.content &&
          (isSelf ? (
            <div className="flex max-w-full items-center justify-end gap-2">
              {isFailed && optimistic && (
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <span
                        aria-label={optimistic.errorMessage || '消息发送失败'}
                        className="inline-flex shrink-0 items-center text-destructive"
                      />
                    }
                  >
                    <AlertCircle className="size-4" />
                  </TooltipTrigger>
                  <TooltipContent>{optimistic.errorMessage || '消息发送失败'}</TooltipContent>
                </Tooltip>
              )}
              <UserMessageBubble
                variant="self"
                data-space-bubble="self"
                className={cn(isSending && 'opacity-85')}
              >
                {msg.content}
              </UserMessageBubble>
            </div>
          ) : (
            <UserMessageBubble variant="peer" data-space-bubble="peer">
              {msg.content}
            </UserMessageBubble>
          ))}
      </ContextMenuTrigger>

      {hasContextMenu && (
        <ContextMenuContent>
          {msg.content && (
            <ContextMenuItem onClick={() => void copyMessageText(msg.content)}>
              <Copy className="size-3.5" />
              复制
            </ContextMenuItem>
          )}
          {canShowContinue && sessionId && (
            <ContextMenuItem
              data-continue-topic={sessionId}
              onClick={() => actions.onContinueTopic(sessionId, msg)}
            >
              <MessageSquare className="size-3.5" />
              续接话题
            </ContextMenuItem>
          )}
          {canShowWithdraw && (
            <>
              {(msg.content || canShowContinue) && <ContextMenuSeparator />}
              <ContextMenuItem
                variant="destructive"
                onClick={() => void actions.onWithdrawMessage(msg.id)}
              >
                <Undo2 className="size-3.5" />
                撤回消息
              </ContextMenuItem>
            </>
          )}
        </ContextMenuContent>
      )}
    </ContextMenu>
  );

  if (isSelf) {
    const showTopMeta = Boolean(replyPill || fallbackMentions.length > 0 || isSending || isFailed);
    return (
      <MessagePrimitive.Root
        data-space-seq={isOptimistic ? undefined : msg.seq}
        data-space-optimistic={optimistic?.status}
        data-highlighted={isHighlighted ? 'true' : undefined}
        className={cn(
          'group flex scroll-mt-6 flex-col items-end gap-2 transition-colors',
          skipOffscreen && 'nw-cv-turn',
          isHighlighted &&
            '-m-2 rounded-xl bg-[var(--nw-primary-subtle)]/55 p-2 ring-2 ring-primary/50',
        )}
      >
        {showTopMeta && (
          <div className="flex max-w-[88%] flex-wrap items-center justify-end gap-1.5 md:max-w-[80%]">
            {replyPill}
            {fallbackMentions.map((item) => (
              <Badge
                key={`${item.type}-${item.id ?? item.name}`}
                variant="outline"
                className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-primary"
              >
                @{item.name}
              </Badge>
            ))}
            {isSending && (
              <span className="inline-flex items-center gap-1 text-xs text-[var(--nw-text-tertiary)]">
                <LoaderCircle
                  aria-hidden="true"
                  className="size-3 animate-spin text-[var(--nw-text-tertiary)] motion-reduce:animate-none"
                />
                发送中
              </span>
            )}
            {isFailed && <span className="text-xs text-destructive">发送失败</span>}
          </div>
        )}

        {bubbleBody}

        {isFailed && optimistic ? (
          <div className="flex items-center gap-1 pt-0.5">
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => actions.onRetryOptimistic?.(optimistic.localId)}
              className="h-6 gap-1 px-2 text-xs text-[var(--nw-type-accent)]"
            >
              <RotateCcw className="size-3" />
              重试
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => actions.onDiscardOptimistic?.(optimistic.localId)}
              className="h-6 gap-1 px-2 text-xs text-muted-foreground hover:text-destructive"
            >
              <X className="size-3" />
              移除
            </Button>
          </div>
        ) : (
          !isSending && (
            <div className={MESSAGE_HOVER_BAR_CLASS}>
              {msg.created_at && (
                <time className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
                  {formatTime(msg.created_at)}
                </time>
              )}
              {msg.content && <CopyActionButton text={msg.content} />}
            </div>
          )
        )}
      </MessagePrimitive.Root>
    );
  }

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'group flex scroll-mt-6 items-start gap-2.5 transition-colors',
        skipOffscreen && 'nw-cv-turn',
        isHighlighted &&
          '-m-2 rounded-xl bg-[var(--nw-primary-subtle)]/55 p-2 ring-2 ring-primary/50',
      )}
    >
      <MemberAvatar name={msg.sender_name} kind="human" size="sm" className="mt-0.5" />
      <div className="flex min-w-0 flex-1 flex-col items-start gap-1">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-ui font-semibold text-foreground">{msg.sender_name}</span>
          {member?.role && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {ROLE_LABELS[member.role]}
            </Badge>
          )}
          {replyPill}
          <time className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
            {formatTime(msg.created_at)}
          </time>
        </div>

        {bubbleBody}
      </div>
    </MessagePrimitive.Root>
  );
});

/** 当前用户发出的群聊气泡入口（从 assistant-ui 消息节点读取元数据）。 */
export const SpaceUserMessage = memo(function SpaceUserMessage() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  const optimistic = useAuiState(
    (s) => s.message.metadata.custom?.spaceOptimistic as SpaceOptimisticMeta | undefined,
  );
  if (!msg) return null;
  return <SpaceHumanMessage msg={msg} isSelf optimistic={optimistic} />;
});

/** 群聊时间线异构条目：在跑 AI员工实时进度、同事发言、系统回执、AI员工公开回复与自动任务全状态播报卡片。 */
export const SpaceTimelineItem = memo(function SpaceTimelineItem() {
  const liveRun = useAuiState(
    (s) => s.message.metadata.custom?.spaceLiveRun as SpaceRunSummary | undefined,
  );
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);

  if (liveRun) {
    return <SpaceLiveRunItem run={liveRun} />;
  }
  if (!msg) return null;

  if (msg.withdrawn) {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="flex justify-center py-1">
        <span className="rounded-full bg-muted px-3 py-1 text-xs text-[var(--nw-text-tertiary)]">
          {msg.sender_name} 撤回了一条消息
        </span>
      </MessagePrimitive.Root>
    );
  }

  const rawPayload = msg.payload as Record<string, unknown> | null | undefined;
  if (msg.sender_type === 'system') {
    return <SpaceSystemMessage msg={msg} rawPayload={rawPayload} />;
  }

  if (msg.sender_type === 'automation' && rawPayload?.kind === 'automation_dispatch') {
    return (
      <SpaceAutomationMessage
        msg={msg}
        payload={rawPayload as unknown as SpaceAutomationDispatchPayload}
      />
    );
  }

  if (msg.sender_type === 'user') {
    return <SpaceHumanMessage msg={msg} isSelf={false} />;
  }

  return <SpaceAgentMessage msg={msg} />;
});

const SpaceSystemMessage = memo(function SpaceSystemMessage({
  msg,
  rawPayload,
}: {
  msg: SpaceMessage;
  rawPayload: Record<string, unknown> | null | undefined;
}) {
  const actions = useContext(SpaceMessageActionsContext);
  const isHighlighted = useIsSpaceSeqHighlighted(msg.seq);

  if (rawPayload?.kind === 'run_failed') {
    const failedRunId =
      (typeof rawPayload.run_id === 'string' && rawPayload.run_id) || msg.run_id || undefined;
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="scroll-mt-6">
        <Alert
          variant="destructive"
          className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
        >
          <CircleAlert />
          <AlertTitle className="flex items-center justify-between gap-2 font-normal">
            <span className="min-w-0 flex-1 leading-relaxed">{msg.content}</span>
            {failedRunId && (
              <button
                type="button"
                onClick={() => actions.onOpenTask(failedRunId, '失败任务', 'error')}
                className="inline-flex shrink-0 cursor-pointer items-center gap-0.5 text-xs font-medium text-[var(--nw-error)] hover:underline"
              >
                查看详情
                <ChevronRight className="size-3.5" />
              </button>
            )}
          </AlertTitle>
        </Alert>
      </MessagePrimitive.Root>
    );
  }

  const isThreadReset = rawPayload?.kind === 'agent_thread_reset';
  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'flex scroll-mt-6 justify-center transition-colors',
        isHighlighted &&
          'rounded-xl bg-[var(--nw-primary-subtle)]/55 py-1.5 ring-2 ring-primary/50',
      )}
    >
      <span className="inline-flex items-center gap-1.5 rounded-full border border-border bg-muted/70 px-3 py-1 text-xs text-muted-foreground">
        {isThreadReset && <RotateCcw className="size-3 shrink-0 text-primary" />}
        <span>{msg.content}</span>
      </span>
    </MessagePrimitive.Root>
  );
});

const SpaceAutomationMessage = memo(function SpaceAutomationMessage({
  msg,
  payload,
}: {
  msg: SpaceMessage;
  payload: SpaceAutomationDispatchPayload;
}) {
  const isHighlighted = useIsSpaceSeqHighlighted(msg.seq);
  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'scroll-mt-6 transition-colors',
        isHighlighted && 'rounded-xl ring-2 ring-primary/60',
      )}
    >
      <AutomationBroadcastCard msg={msg} payload={payload} />
    </MessagePrimitive.Root>
  );
});

/** 活跃中的 @AI员工 实时进度条目：仅订阅单条 runId，流式更新不触发整棵时间线重渲染。 */
const SpaceLiveRunItem = memo(function SpaceLiveRunItem({ run }: { run: SpaceRunSummary }) {
  const actions = useContext(SpaceMessageActionsContext);
  const liveEntry = useRunObservation(run.run_id);
  const triggerSeq = run.trigger_message_seq;
  const triggerMsg = useSpaceMessageBySeq(triggerSeq);
  const aheadTotal = useSpaceQueuedAheadCount(run);

  const effectiveReply = useMemo<ChatReply>(
    () =>
      resolveEffectiveSpaceReply(
        run,
        liveEntry ? { reply: liveEntry.reply, settled: liveEntry.phase === 'settled' } : undefined,
      ),
    [liveEntry, run],
  );

  const state = effectiveReply.state;
  const interruptKind = effectiveReply.interruptKind ?? run.interrupt_kind ?? null;
  const needsApproval = isHumanInterrupt(state, interruptKind);
  const pendingChild = !needsApproval
    ? (run.children ?? []).find((c) => isHumanInterrupt(c.state, c.interrupt_kind))
    : undefined;
  const handoff = resolveHandoffMeta(run);
  const runTone = subagentStateTone(state, interruptKind);
  const isRunning = !terminalStates.has(state);
  const isQueued = state === 'queued';
  const isFailed = state === 'failed' || state === 'timed_out';
  const answerText = answerOf(effectiveReply);
  const hasTaskList = Boolean(effectiveReply.taskList?.items?.length);
  const hasProcess =
    processSteps(effectiveReply).length > 0 || effectiveReply.subagents.length > 0 || hasTaskList;
  const showQueued = isQueued && !hasProcess && !answerText && !needsApproval;
  const showThinking = isRunning && !isQueued && !hasProcess && !answerText && !needsApproval;
  const queuedHint =
    aheadTotal === 1
      ? '排队等待中 · 前方有 1 项任务正在执行，完成后自动开始'
      : aheadTotal > 1
        ? `排队等待中 · 前方有 ${aheadTotal} 项任务，完成后自动开始`
        : '排队等待中 · 等待调度执行';
  const taskTitle = deriveTitleFromTrigger(run, triggerMsg);
  const triggerPayload = triggerMsg?.payload as Record<string, unknown> | null | undefined;
  const isAutoSensed = triggerPayload?.auto_sensed === true;
  const failure = resolveSpaceRunFailure(run, effectiveReply);

  return (
    <MessagePrimitive.Root
      data-space-live-run={run.run_id}
      className="group flex min-w-0 scroll-mt-6 flex-col gap-3"
    >
      <AgentMessageHeader
        name={run.agent_name}
        kind={run.is_space_assistant ? 'assistant' : 'agent'}
        showAgentCornerBadge
        warningDot={needsApproval}
        handoff={handoff}
        badges={
          <>
            {isAutoSensed && (
              <Badge
                variant="outline"
                data-auto-sensed="true"
                className="h-5 gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-medium text-[var(--nw-type-accent)]"
              >
                <Sparkles className="size-3" />
                智能感知
              </Badge>
            )}
            {isQueued && (
              <Badge
                variant="outline"
                data-run-queued="true"
                className="gap-1 border-border bg-muted font-normal text-muted-foreground"
              >
                <Timer className="size-3" />
                排队中
              </Badge>
            )}
            {needsApproval && (
              <Badge
                variant="outline"
                className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
              >
                <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
                {run.can_current_user_approve ? '待你审批' : '待审批'}
              </Badge>
            )}
            {pendingChild && (
              <Badge
                variant="outline"
                data-space-child-approval={pendingChild.run_id}
                className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
              >
                <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
                {pendingChild.agent_name} 待审批
              </Badge>
            )}
          </>
        }
        trailing={
          <button
            type="button"
            onClick={() => actions.onOpenTask(run.run_id, taskTitle, runTone)}
            className="inline-flex shrink-0 cursor-pointer items-center rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
          >
            {needsApproval && run.can_current_user_approve ? '进入审批' : '查看'}
          </button>
        }
      />

      <div className="flex min-w-0 flex-col gap-3">
        {triggerSeq !== null && triggerSeq !== undefined && (
          <SpaceReplyQuote
            seq={triggerSeq}
            message={triggerMsg}
            fallbackSender={run.triggered_by_name}
            onLocate={actions.onLocateMessage}
          />
        )}

        <SpaceRunReplyBody
          reply={effectiveReply}
          runProcessKey={run.run_id}
          answerText={answerText}
          isRunning={isRunning}
          isQueued={isQueued}
          showQueued={showQueued}
          showThinking={showThinking}
          isFailed={isFailed}
          failure={failure}
          queuedBanner={
            <div
              data-space-queued-banner={run.run_id}
              role="status"
              className="flex items-center justify-between gap-2 rounded-lg border border-dashed border-border bg-[var(--nw-surface-muted)] px-3 py-2 text-xs text-muted-foreground"
            >
              <span className="flex min-w-0 items-center gap-2">
                <Timer className="size-3.5 shrink-0 text-[var(--nw-text-tertiary)]" />
                <span className="truncate">{queuedHint}</span>
              </span>
              <button
                type="button"
                onClick={() => actions.onOpenTask(run.run_id, taskTitle, runTone)}
                className="inline-flex shrink-0 cursor-pointer items-center gap-0.5 font-medium text-primary hover:underline"
              >
                编辑或查看
                <ChevronRight className="size-3.5" />
              </button>
            </div>
          }
        />
      </div>
    </MessagePrimitive.Root>
  );
});

/** 持久化 AI员工回复消息：若本会话有缓存过程则展示可折叠 RunProcess，否则展示一键跳转摘要条。 */
const SpaceAgentMessage = memo(function SpaceAgentMessage({ msg }: { msg: SpaceMessage }) {
  const actions = useContext(SpaceMessageActionsContext);
  const cachedLive = useRunObservation(msg.run_id);
  const run = useSpaceRunById(msg.run_id);
  const files = useSpaceFileRefs(msg.artifact_ids);
  const needsApproval = Boolean(run && isHumanInterrupt(run.state, run.interrupt_kind));
  const runTone: SubagentTone = run ? subagentStateTone(run.state, run.interrupt_kind) : 'success';
  const replySeq = msg.reply_to_seq ?? run?.trigger_message_seq ?? null;
  const replied = useSpaceMessageBySeq(replySeq);
  const taskTitle = run ? deriveTitleFromTrigger(run, replied) : msg.sender_name;
  const isHighlighted = useIsSpaceSeqHighlighted(msg.seq);
  const index = useAuiState((s) => s.message.index);
  const totalMessages = useAuiState((s) => s.thread.messages.length);
  const skipOffscreen = !isHighlighted && !needsApproval && index < totalMessages - 8;
  const isAssistant = msg.sender_agent_id === null || msg.sender_agent_id === undefined;
  const msgPayload = msg.payload as Record<string, unknown> | null | undefined;
  const handoff = resolveHandoffMeta(run, msgPayload);

  const cachedReply = useMemo<ChatReply | undefined>(() => {
    if (cachedLive) {
      const base = cachedLive.reply;
      if (processSteps(base).length > 0 || base.subagents.length > 0) {
        return {
          ...base,
          state: run?.state ?? (terminalStates.has(base.state) ? base.state : 'completed'),
          failureCode: run?.failure_code ?? base.failureCode,
          interruptKind: run?.interrupt_kind ?? base.interruptKind ?? null,
          elapsedMs: run?.elapsed_ms ?? base.elapsedMs,
        };
      }
    }
    if (msg.run_id && run && terminalStates.has(run.state)) {
      return {
        ...emptyReply(msg.run_id),
        state: run.state,
        failureCode: run.failure_code ?? null,
        interruptKind: run.interrupt_kind ?? null,
        elapsedMs: run.elapsed_ms ?? undefined,
        replayable: true,
      };
    }
    return undefined;
  }, [cachedLive, msg.run_id, run]);

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'group flex min-w-0 scroll-mt-6 flex-col gap-3 transition-colors',
        skipOffscreen && 'nw-cv-turn',
        isHighlighted &&
          '-m-2 rounded-xl bg-[var(--nw-primary-subtle)]/55 p-2 ring-2 ring-primary/50',
      )}
    >
      <AgentMessageHeader
        name={msg.sender_name}
        kind={isAssistant ? 'assistant' : 'agent'}
        showAgentCornerBadge
        warningDot={needsApproval}
        handoff={handoff}
        badges={
          <>
            <AutoSensedBadge msg={msg} />
            {needsApproval && run && (
              <Badge
                variant="outline"
                className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
              >
                <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
                {run.can_current_user_approve ? '待你审批' : '待审批'}
              </Badge>
            )}
          </>
        }
        trailing={
          msg.run_id ? (
            <button
              type="button"
              onClick={() => actions.onOpenTask(msg.run_id!, taskTitle, runTone)}
              className="inline-flex shrink-0 cursor-pointer items-center rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
            >
              查看
            </button>
          ) : undefined
        }
      />

      <div className="flex min-w-0 flex-col gap-3">
        {replySeq !== null && (
          <SpaceReplyQuote
            seq={replySeq}
            message={replied}
            fallbackSender={run?.triggered_by_name}
            onLocate={actions.onLocateMessage}
          />
        )}

        {cachedReply ? (
          <RunProcess key={msg.run_id ?? msg.id} reply={cachedReply} />
        ) : (
          msg.run_id && (
            <button
              type="button"
              onClick={() => actions.onOpenTask(msg.run_id!, taskTitle, runTone)}
              className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-1.5 text-left text-xs text-muted-foreground transition-colors hover:text-foreground"
            >
              <span className="flex min-w-0 items-center gap-1.5 truncate">
                {runTone === 'running' ? (
                  <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-none" />
                ) : runTone === 'error' ? (
                  <CircleAlert className="size-3.5 shrink-0 text-[var(--nw-error)]" />
                ) : (
                  <CheckCircle2 className="size-3.5 shrink-0 text-[var(--nw-success)]" />
                )}
                <span className="truncate">
                  {run ? subagentStateLabel(run.state, run.interrupt_kind) : '已完成'}
                  {run?.execution_identity ? ` · ${run.execution_identity}` : ''}
                  {run?.elapsed_ms != null ? ` · 用时 ${formatDuration(run.elapsed_ms)}` : ''}
                </span>
              </span>
              <span className="inline-flex shrink-0 items-center gap-0.5 text-[var(--nw-text-tertiary)]">
                查看过程
                <ChevronRight className="size-3.5" />
              </span>
            </button>
          )
        )}

        {(msg.content || files.length > 0) && (
          <ContextMenu>
            <ContextMenuTrigger
              render={<div data-space-bubble="agent" className="flex min-w-0 flex-col gap-3" />}
            >
              {msg.content && (
                <div className="min-w-0">
                  <MessagePrimitive.Parts>
                    {({ part }) => (part.type === 'text' ? <ChatMarkdownText /> : null)}
                  </MessagePrimitive.Parts>
                </div>
              )}
              {files.length > 0 && <FileChips files={files} />}
            </ContextMenuTrigger>
            <ContextMenuContent>
              {msg.content && (
                <ContextMenuItem onClick={() => void copyMessageText(msg.content)}>
                  <Copy className="size-3.5" />
                  复制
                </ContextMenuItem>
              )}
              <ContextMenuItem onClick={() => actions.onQuoteFollowUp(msg)}>
                <MessageSquare className="size-3.5" />
                基于此追问
              </ContextMenuItem>
              {msg.run_id && (
                <>
                  <ContextMenuSeparator />
                  <ContextMenuItem
                    onClick={() => actions.onOpenTask(msg.run_id!, taskTitle, runTone)}
                  >
                    <Eye className="size-3.5" />
                    查看
                  </ContextMenuItem>
                </>
              )}
            </ContextMenuContent>
          </ContextMenu>
        )}
      </div>

      <div className={cn(MESSAGE_HOVER_BAR_CLASS, 'gap-3')}>
        <div className="flex items-center gap-1">
          {msg.content && <CopyActionButton text={msg.content} />}
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="基于此追问"
                  onClick={() => actions.onQuoteFollowUp(msg)}
                  className={MESSAGE_ACTION_BUTTON_CLASS}
                />
              }
            >
              <MessageSquare className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>基于此追问</TooltipContent>
          </Tooltip>
        </div>
        {msg.created_at && (
          <time className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
            {formatTime(msg.created_at)}
          </time>
        )}
      </div>
    </MessagePrimitive.Root>
  );
});

function AutomationBroadcastCard({
  msg,
  payload,
}: {
  msg: SpaceMessage;
  payload: SpaceAutomationDispatchPayload;
}) {
  const actions = useContext(SpaceMessageActionsContext);
  const automationId = payload.automation_id || msg.automation_id || '';
  const automation = useSpaceAutomationById(automationId);
  const automationName = payload.automation_name || automation?.name || msg.sender_name;
  const triggerLabel = automation?.schedule_summary || '群自动任务';
  const state = payload.state || 'completed';
  const runId = payload.run_id || msg.run_id || undefined;
  const run = useSpaceRunById(runId);

  const payloadArtifactIds = useMemo(
    () => (payload.files ?? []).map((f) => f.artifact_id),
    [payload.files],
  );
  const matchedPayloadFiles = useSpaceFileRefs(payloadArtifactIds);
  const fallbackArtifactFiles = useSpaceFileRefs(
    payloadArtifactIds.length === 0 ? msg.artifact_ids : undefined,
  );

  const deliverables = useMemo<FileRef[]>(() => {
    if (payload.files && payload.files.length > 0) {
      const byId = new Map(matchedPayloadFiles.map((f) => [f.artifact_id, f]));
      return payload.files.map(
        (f) =>
          byId.get(f.artifact_id) ?? {
            artifact_id: f.artifact_id,
            filename: f.filename,
            media_type: 'application/octet-stream',
            byte_size: 0,
            available: true,
          },
      );
    }
    return fallbackArtifactFiles;
  }, [fallbackArtifactFiles, matchedPayloadFiles, payload.files]);

  const isWaitingApproval = state === 'waiting_approval';
  const isErrorState = state === 'failed' || state === 'paused';
  const isRunning = state === 'running' || state === 'dispatched';
  const badgeTone: SubagentTone = isWaitingApproval
    ? 'warning'
    : isErrorState
      ? 'error'
      : isRunning
        ? 'running'
        : state === 'completed'
          ? 'success'
          : 'muted';
  const badgeLabel = isWaitingApproval
    ? '待审批'
    : isErrorState
      ? state === 'paused' || payload.paused_auto
        ? '已自动暂停'
        : '执行失败'
      : isRunning
        ? '运行中'
        : state === 'completed'
          ? '已完成'
          : state === 'skipped'
            ? '已跳过'
            : state === 'missed'
              ? '已错过'
              : state;

  const interruptId = payload.interrupt_id || run?.pending_interrupt_id || undefined;
  const canApprove = Boolean(runId && interruptId) && Boolean(run?.can_current_user_approve);
  const Icon = isWaitingApproval ? ShieldAlert : isErrorState ? CircleAlert : Timer;

  return (
    <div
      className={cn(
        'flex flex-col rounded-xl border p-3.5',
        isWaitingApproval
          ? 'gap-2.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/60'
          : isErrorState
            ? 'gap-2.5 border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]'
            : 'gap-3 border-border bg-card',
      )}
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Icon
            className={cn(
              'size-4 shrink-0',
              isWaitingApproval
                ? 'text-[var(--nw-warning)]'
                : isErrorState
                  ? 'text-[var(--nw-error)]'
                  : 'text-primary',
            )}
          />
          <span
            className={cn(
              'text-sm font-semibold',
              isErrorState ? 'text-[var(--nw-error)]' : 'text-foreground',
            )}
          >
            {automationName}
            {isErrorState && ` · ${badgeLabel}`}
          </span>
          {!isErrorState && (
            <Badge
              variant="outline"
              className={
                isWaitingApproval
                  ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                  : 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
              }
            >
              自动任务 · {triggerLabel}
            </Badge>
          )}
        </div>

        {isErrorState ? (
          <time className="text-xs text-[var(--nw-text-tertiary)]">
            {formatTime(msg.created_at)}
          </time>
        ) : (
          <Badge
            variant="outline"
            className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS[badgeTone])}
          >
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[badgeTone])} />
            {badgeLabel}
          </Badge>
        )}
      </div>

      {msg.content && (
        <p className="text-xs leading-relaxed text-muted-foreground">{msg.content}</p>
      )}

      {!isWaitingApproval && !isErrorState && deliverables.length > 0 && (
        <FileChips files={deliverables} />
      )}

      {isWaitingApproval ? (
        <div className="flex flex-wrap items-center justify-between gap-2">
          <time className="text-xs text-[var(--nw-text-tertiary)]">
            {formatTime(msg.created_at)}
          </time>
          <div className="flex flex-wrap items-center gap-1.5">
            {canApprove && runId && interruptId ? (
              <>
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  className="rounded-full"
                  onClick={() => void actions.onApproveAutomation(runId, interruptId, 'reject')}
                >
                  拒绝
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  className="rounded-full border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
                  onClick={() => void actions.onApproveAutomation(runId, interruptId, 'once')}
                >
                  仅本次允许
                </Button>
                <Button
                  type="button"
                  size="xs"
                  className="rounded-full"
                  onClick={() =>
                    void actions.onApproveAutomation(runId, interruptId, 'standing_grant')
                  }
                >
                  本任务常驻允许
                </Button>
              </>
            ) : (
              runId && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  className="rounded-full"
                  onClick={() => actions.onOpenTask(runId, automationName, 'warning')}
                >
                  {run?.can_current_user_approve ? '打开审批' : '查看过程'}
                </Button>
              )
            )}
          </div>
        </div>
      ) : isErrorState ? (
        automationId && (
          <div className="flex items-center justify-end gap-2">
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="rounded-full border-[var(--nw-error-border)] text-[var(--nw-error)]"
              onClick={() => actions.onOpenAutomation(automationId, automationName, 'error')}
            >
              去修复配置
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="rounded-full"
              onClick={() => void actions.onRetryAutomation(automationId)}
            >
              立即重试
            </Button>
          </div>
        )
      ) : (
        <div className="flex items-center justify-between gap-2 border-t border-border pt-2 text-xs">
          <div className="flex items-center gap-3">
            {automationId && (
              <button
                type="button"
                onClick={() => actions.onOpenAutomation(automationId, automationName, badgeTone)}
                className="cursor-pointer text-muted-foreground hover:text-foreground"
              >
                查看配置
              </button>
            )}
            {runId && (
              <button
                type="button"
                onClick={() => actions.onOpenTask(runId, automationName, badgeTone)}
                className="cursor-pointer text-muted-foreground hover:text-foreground"
              >
                查看过程
              </button>
            )}
            <button
              type="button"
              onClick={() => actions.onQuoteFollowUp(msg)}
              className="inline-flex cursor-pointer items-center gap-0.5 font-medium text-[var(--nw-type-accent)] hover:underline"
            >
              基于此追问
              <ChevronRight className="size-3" />
            </button>
          </div>
          <time className="text-[var(--nw-text-tertiary)]">{formatTime(msg.created_at)}</time>
        </div>
      )}
    </div>
  );
}
