import { MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  AlertCircle,
  ArrowRightLeft,
  ArrowUpRight,
  CheckCircle2,
  ChevronRight,
  CircleAlert,
  Copy,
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
import type {
  SpaceAutomation,
  SpaceFile,
  SpaceMember,
  SpaceMessage,
  SpaceRole,
  SpaceRunSummary,
  SpaceSession,
} from '@/api/spaces';
import { MemberAvatar } from '@/components/EntityAvatar';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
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
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';
import { formatTime } from '@/utils/format';
import { FileChips } from '../FileChip';
import { failureDisplay } from '../labels';
import { ChatMarkdownText, Markdown } from '../Markdown';
import { PinnedTaskList } from '../PinnedTaskList';
import { answerOf, emptyReply, processSteps, type Reply as ChatReply } from '../reply';
import { RunProcess } from '../RunProcess';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';
import { ThinkingIndicator } from '../ThinkingIndicator';
import { spaceFileToRef } from './SpaceFilesPanel';
import { useSpaceLiveRuns } from './spaceLiveRuns';
import { cleanTopicTitle, deriveRunTitle } from './SpaceTasksPanel';
import { mergeTaskList } from './taskList';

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
  highlightedSeq?: number | null;
  filesByArtifactId: Map<string, SpaceFile>;
  fallbackFilesByArtifactId?: Map<string, FileRef>;
  membersByUserId: Map<number, SpaceMember>;
  messagesBySeq: Map<number, SpaceMessage>;
  sessionsById: Map<string, SpaceSession>;
  runsById: Map<string, SpaceRunSummary>;
  automationsById: Map<string, SpaceAutomation>;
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
  highlightedSeq: null,
  filesByArtifactId: new Map(),
  membersByUserId: new Map(),
  messagesBySeq: new Map(),
  sessionsById: new Map(),
  runsById: new Map(),
  automationsById: new Map(),
  onOpenTask: () => undefined,
  onOpenAutomation: () => undefined,
  onLocateMessage: () => undefined,
  onQuoteFollowUp: () => undefined,
  onContinueTopic: () => undefined,
  onWithdrawMessage: async () => undefined,
  onApproveAutomation: async () => undefined,
  onRetryAutomation: async () => undefined,
});

function resolveTopicMeta(msg: SpaceMessage, actions: SpaceMessageActions) {
  const rawPayload = msg.payload as Record<string, unknown> | null | undefined;
  const sessionId =
    msg.session_id ||
    (typeof rawPayload?.session_id === 'string' ? rawPayload.session_id : undefined);
  const session = sessionId ? actions.sessionsById.get(sessionId) : undefined;
  const replied =
    msg.reply_to_seq !== null && msg.reply_to_seq !== undefined
      ? actions.messagesBySeq.get(msg.reply_to_seq)
      : undefined;
  const repliedPayload = replied?.payload as Record<string, unknown> | null | undefined;
  const autoSensed =
    rawPayload?.auto_sensed === true ||
    (msg.sender_type === 'agent' && repliedPayload?.auto_sensed === true);
  return {
    sessionId,
    autoSensed,
    canContinue: Boolean(sessionId && !session?.archived),
    replied,
  };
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

function HandoffBadge({ fromName, reason }: { fromName: string; reason?: string }) {
  const badge = (
    <Badge
      variant="outline"
      data-handoff-badge="true"
      className="h-5 gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-medium text-[var(--nw-type-accent)]"
    >
      <ArrowRightLeft aria-hidden="true" className="size-3 shrink-0" />
      <span>由 {fromName} 转交</span>
    </Badge>
  );
  if (!reason) return badge;
  return (
    <Tooltip>
      <TooltipTrigger render={<span className="inline-flex shrink-0" />}>{badge}</TooltipTrigger>
      <TooltipContent>{reason}</TooltipContent>
    </Tooltip>
  );
}

function AutoSensedBadge({ msg, actions }: { msg: SpaceMessage; actions: SpaceMessageActions }) {
  const { autoSensed } = resolveTopicMeta(msg, actions);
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

function resolveFileRefs(
  artifactIds: string[] | undefined,
  filesByArtifactId: Map<string, SpaceFile>,
  fallbackFilesByArtifactId?: Map<string, FileRef>,
): FileRef[] {
  if (!artifactIds || artifactIds.length === 0) return [];
  const refs: FileRef[] = [];
  for (const id of artifactIds) {
    const file = filesByArtifactId.get(id);
    if (file) {
      refs.push(spaceFileToRef(file));
      continue;
    }
    const fallback = fallbackFilesByArtifactId?.get(id);
    if (fallback) {
      refs.push(fallback);
    }
  }
  return refs;
}

async function copyMessageText(text: string) {
  const ok = await copyText(text);
  if (ok) {
    toast.success('已复制');
  } else {
    toast.error('复制失败');
  }
}

/** 当前用户发出的群聊气泡（右对齐主蓝底白字，自适应内容宽度；右键弹出微信式操作菜单，失败态保留内联重试/移除）。 */
export const SpaceUserMessage = memo(function SpaceUserMessage() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  const optimistic = useAuiState(
    (s) => s.message.metadata.custom?.spaceOptimistic as SpaceOptimisticMeta | undefined,
  );
  const actions = useContext(SpaceMessageActionsContext);
  if (!msg) return null;

  if (msg.withdrawn) {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="flex justify-center py-1">
        <span className="rounded-full bg-muted px-3 py-1 text-xs text-[var(--nw-text-tertiary)]">
          你撤回了一条消息
        </span>
      </MessagePrimitive.Root>
    );
  }

  const isOptimistic = Boolean(optimistic);
  const isSending = optimistic?.status === 'sending';
  const isFailed = optimistic?.status === 'failed';
  const attachments = resolveFileRefs(
    msg.artifact_ids,
    actions.filesByArtifactId,
    actions.fallbackFilesByArtifactId,
  );
  const { replied, sessionId, canContinue } = resolveTopicMeta(msg, actions);
  const hasReplySeq = msg.reply_to_seq !== null && msg.reply_to_seq !== undefined;
  const isHighlighted = !isOptimistic && actions.highlightedSeq === msg.seq;
  const fallbackMentions = (msg.mentions ?? []).filter(
    (m) => m.name.trim() && !msg.content.includes(`@${m.name}`),
  );

  const hasOwnContextMenu = Boolean(msg.content) || !isOptimistic;

  return (
    <MessagePrimitive.Root
      data-space-seq={isOptimistic ? undefined : msg.seq}
      data-space-optimistic={optimistic?.status}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'group flex scroll-mt-6 flex-col items-end gap-1 transition-colors',
        isHighlighted &&
          '-m-2 rounded-xl bg-[var(--nw-primary-subtle)]/55 p-2 ring-2 ring-primary/50',
      )}
    >
      <div className="flex max-w-[85%] flex-wrap items-center justify-end gap-1.5">
        {hasReplySeq && (
          <button
            type="button"
            onClick={() => actions.onLocateMessage(msg.reply_to_seq!)}
            className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] text-muted-foreground hover:text-foreground"
          >
            <Reply className="size-3" />
            {replied ? `回复 ${replied.sender_name}` : `引用消息 #${msg.reply_to_seq}`}
          </button>
        )}
        {fallbackMentions.map((item) => (
          <Badge
            key={`${item.type}-${item.id ?? item.name}`}
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            @{item.name}
          </Badge>
        ))}
        {isSending ? (
          <span className="inline-flex items-center gap-1 text-xs text-[var(--nw-text-tertiary)]">
            <LoaderCircle
              aria-hidden="true"
              className="size-3 animate-spin text-[var(--nw-text-tertiary)] motion-reduce:animate-none"
            />
            我 · 发送中
          </span>
        ) : isFailed ? (
          <span className="text-xs text-destructive">我 · 发送失败</span>
        ) : (
          <span className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
            我 · {formatTime(msg.created_at)}
          </span>
        )}
      </div>

      <ContextMenu disabled={!hasOwnContextMenu}>
        <ContextMenuTrigger
          render={<div className="flex max-w-[85%] flex-col items-end gap-1.5" />}
        >
          {attachments.length > 0 && (
            <div className="flex max-w-full justify-end">
              <FileChips files={attachments} />
            </div>
          )}

          {msg.content && (
            <div className="flex max-w-full items-center justify-end gap-2">
              {isFailed && (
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
              <div
                data-space-bubble="self"
                className={cn(
                  'w-fit max-w-full rounded-2xl rounded-br-xs bg-primary px-4 py-2.5 text-ui leading-relaxed break-words whitespace-pre-wrap text-primary-foreground shadow-xs',
                  isSending && 'opacity-85',
                )}
              >
                {msg.content}
              </div>
            </div>
          )}
        </ContextMenuTrigger>

        {hasOwnContextMenu && (
          <ContextMenuContent>
            {msg.content && (
              <ContextMenuItem onClick={() => void copyMessageText(msg.content)}>
                <Copy className="size-3.5" />
                复制
              </ContextMenuItem>
            )}
            {!isOptimistic && canContinue && sessionId && (
              <ContextMenuItem
                data-continue-topic={sessionId}
                onClick={() => actions.onContinueTopic(sessionId, msg)}
              >
                <MessageSquare className="size-3.5" />
                续接话题
              </ContextMenuItem>
            )}
            {!isOptimistic && (
              <>
                {(msg.content || (canContinue && sessionId)) && <ContextMenuSeparator />}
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

      {isFailed && optimistic && (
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
      )}
    </MessagePrimitive.Root>
  );
});

/** 群聊时间线异构条目：在跑 AI员工实时进度、同事发言、系统回执、AI员工公开回复、敏感隔离卡片与自动任务全状态播报卡片。 */
export const SpaceTimelineItem = memo(function SpaceTimelineItem() {
  const liveRun = useAuiState(
    (s) => s.message.metadata.custom?.spaceLiveRun as SpaceRunSummary | undefined,
  );
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  const actions = useContext(SpaceMessageActionsContext);

  if (liveRun) {
    return <SpaceLiveRunItem run={liveRun} actions={actions} />;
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
        data-highlighted={actions.highlightedSeq === msg.seq ? 'true' : undefined}
        className={cn(
          'flex scroll-mt-6 justify-center transition-colors',
          actions.highlightedSeq === msg.seq &&
            'rounded-xl bg-[var(--nw-primary-subtle)]/55 py-1.5 ring-2 ring-primary/50',
        )}
      >
        <span className="inline-flex items-center gap-1.5 rounded-full border border-border bg-muted/70 px-3 py-1 text-xs text-muted-foreground">
          {isThreadReset && <RotateCcw className="size-3 shrink-0 text-primary" />}
          <span>{msg.content}</span>
        </span>
      </MessagePrimitive.Root>
    );
  }

  if (msg.sender_type === 'automation' && rawPayload?.kind === 'automation_dispatch') {
    const isHighlighted = actions.highlightedSeq === msg.seq;
    return (
      <MessagePrimitive.Root
        data-space-seq={msg.seq}
        data-highlighted={isHighlighted ? 'true' : undefined}
        className={cn(
          'scroll-mt-6 transition-colors',
          isHighlighted && 'rounded-xl ring-2 ring-primary/60',
        )}
      >
        <AutomationBroadcastCard
          msg={msg}
          payload={rawPayload as unknown as SpaceAutomationDispatchPayload}
          actions={actions}
        />
      </MessagePrimitive.Root>
    );
  }

  const files = resolveFileRefs(msg.artifact_ids, actions.filesByArtifactId);

  if (msg.sender_type === 'user') {
    const member =
      msg.sender_user_id !== null && msg.sender_user_id !== undefined
        ? actions.membersByUserId.get(msg.sender_user_id)
        : undefined;
    const { replied, sessionId, canContinue } = resolveTopicMeta(msg, actions);
    const hasReplySeq = msg.reply_to_seq !== null && msg.reply_to_seq !== undefined;
    const isHighlighted = actions.highlightedSeq === msg.seq;
    const hasPeerContextMenu = Boolean(msg.content) || Boolean(canContinue && sessionId);
    return (
      <MessagePrimitive.Root
        data-space-seq={msg.seq}
        data-highlighted={isHighlighted ? 'true' : undefined}
        className={cn(
          'group flex scroll-mt-6 items-start gap-2.5 transition-colors',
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
            {hasReplySeq && (
              <button
                type="button"
                onClick={() => actions.onLocateMessage(msg.reply_to_seq!)}
                className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] text-muted-foreground hover:text-foreground"
              >
                <Reply className="size-3" />
                {replied ? `回复 ${replied.sender_name}` : `引用消息 #${msg.reply_to_seq}`}
              </button>
            )}
            <time className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
              {formatTime(msg.created_at)}
            </time>
          </div>

          <ContextMenu disabled={!hasPeerContextMenu}>
            <ContextMenuTrigger
              render={<div className="flex max-w-[85%] flex-col items-start gap-1.5" />}
            >
              {files.length > 0 && <FileChips files={files} />}

              {msg.content && (
                <div
                  data-space-bubble="peer"
                  className="w-fit max-w-full rounded-2xl rounded-tl-xs border border-[var(--nw-bubble-peer-border)] bg-[var(--nw-bubble-peer-bg)] px-3.5 py-2.5 text-ui leading-relaxed break-words whitespace-pre-wrap text-foreground"
                >
                  {msg.content}
                </div>
              )}
            </ContextMenuTrigger>

            {hasPeerContextMenu && (
              <ContextMenuContent>
                {msg.content && (
                  <ContextMenuItem onClick={() => void copyMessageText(msg.content)}>
                    <Copy className="size-3.5" />
                    复制
                  </ContextMenuItem>
                )}
                {canContinue && sessionId && (
                  <ContextMenuItem
                    data-continue-topic={sessionId}
                    onClick={() => actions.onContinueTopic(sessionId, msg)}
                  >
                    <MessageSquare className="size-3.5" />
                    续接话题
                  </ContextMenuItem>
                )}
              </ContextMenuContent>
            )}
          </ContextMenu>
        </div>
      </MessagePrimitive.Root>
    );
  }

  return <SpaceAgentMessage msg={msg} files={files} actions={actions} />;
});

/** 活跃中的 @AI员工 实时进度条目：仅订阅单条 runId，流式更新不触发整棵时间线重渲染。 */
const SpaceLiveRunItem = memo(function SpaceLiveRunItem({
  run,
  actions,
}: {
  run: SpaceRunSummary;
  actions: SpaceMessageActions;
}) {
  const liveEntry = useSpaceLiveRuns((s) => s.entries[run.run_id]);

  const effectiveReply = useMemo<ChatReply>(() => {
    const fallbackStart = Date.parse(run.created_at);
    const initialStartedAt = Number.isFinite(fallbackStart) ? fallbackStart : undefined;
    if (
      liveEntry &&
      (liveEntry.reply.cursor > 0 || liveEntry.reply.state !== 'queued' || liveEntry.settled)
    ) {
      const base = liveEntry.reply;
      const syncTerminalFromSummary =
        terminalStates.has(run.state) && !terminalStates.has(base.state);
      return {
        ...base,
        state: syncTerminalFromSummary ? run.state : base.state,
        failureCode: syncTerminalFromSummary
          ? (run.failure_code ?? base.failureCode)
          : (base.failureCode ?? run.failure_code ?? null),
        interruptKind: base.interruptKind ?? run.interrupt_kind ?? null,
        taskList: mergeTaskList(base.taskList, run.task_list),
        startedAt: base.startedAt ?? initialStartedAt,
      };
    }
    return {
      ...emptyReply(run.run_id),
      state: run.state,
      failureCode: run.failure_code ?? null,
      interruptKind: run.interrupt_kind ?? null,
      taskList: mergeTaskList(run.task_list),
      startedAt: initialStartedAt,
    };
  }, [
    liveEntry,
    run.created_at,
    run.failure_code,
    run.interrupt_kind,
    run.run_id,
    run.state,
    run.task_list,
  ]);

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
  const queuedHint = useMemo(() => {
    if (!isQueued) return '';
    const createdMs = Date.parse(run.created_at);
    let aheadTotal = 0;
    for (const other of actions.runsById.values()) {
      if (other.run_id === run.run_id) continue;
      const sameScope = run.session_id
        ? other.session_id === run.session_id
        : run.is_space_assistant
          ? other.is_space_assistant
          : other.agent_id === run.agent_id;
      if (!sameScope) continue;
      if (other.state === 'running' || other.state === 'interrupted') {
        aheadTotal += 1;
      } else if (other.state === 'queued') {
        const otherMs = Date.parse(other.created_at);
        if (Number.isFinite(otherMs) && Number.isFinite(createdMs) && otherMs < createdMs) {
          aheadTotal += 1;
        }
      }
    }
    if (aheadTotal === 1) {
      return '排队等待中 · 前方有 1 项任务正在执行，完成后自动开始';
    }
    if (aheadTotal > 1) {
      return `排队等待中 · 前方有 ${aheadTotal} 项任务，完成后自动开始`;
    }
    return '排队等待中 · 等待调度执行';
  }, [
    actions.runsById,
    isQueued,
    run.agent_id,
    run.created_at,
    run.is_space_assistant,
    run.run_id,
    run.session_id,
  ]);
  const taskTitle = deriveRunTitle(run, actions.messagesBySeq);
  const triggerSeq = run.trigger_message_seq;
  const triggerMsg =
    triggerSeq !== null && triggerSeq !== undefined
      ? actions.messagesBySeq.get(triggerSeq)
      : undefined;
  const triggerPayload = triggerMsg?.payload as Record<string, unknown> | null | undefined;
  const isAutoSensed = triggerPayload?.auto_sensed === true;
  const backendFailureMessage = run.failure_message?.trim() || undefined;
  const failure = backendFailureMessage
    ? {
        title: backendFailureMessage,
        detail:
          effectiveReply.failureMessage &&
          effectiveReply.failureMessage !== backendFailureMessage &&
          effectiveReply.failureMessage !== effectiveReply.failureCode
            ? effectiveReply.failureMessage
            : undefined,
      }
    : failureDisplay(effectiveReply.failureCode, effectiveReply.failureMessage);

  return (
    <MessagePrimitive.Root
      data-space-live-run={run.run_id}
      className="group flex scroll-mt-6 items-start gap-2.5"
    >
      <MemberAvatar
        name={run.agent_name}
        kind={run.is_space_assistant ? 'assistant' : 'agent'}
        size="sm"
        showAgentCornerBadge
        warningDot={needsApproval}
        className="mt-0.5"
      />
      <div className="flex min-w-0 flex-1 flex-col gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-ui font-semibold text-foreground">{run.agent_name}</span>
          {handoff && <HandoffBadge fromName={handoff.fromName} reason={handoff.reason} />}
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
          <button
            type="button"
            onClick={() => actions.onOpenTask(run.run_id, taskTitle, runTone)}
            className="ml-auto inline-flex shrink-0 cursor-pointer items-center gap-0.5 rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
          >
            {needsApproval ? '进入审批' : '查看对话'}
            <ArrowUpRight className="size-3.5" />
          </button>
        </div>

        {triggerSeq !== null && triggerSeq !== undefined && (
          <SpaceReplyQuote
            seq={triggerSeq}
            message={triggerMsg}
            fallbackSender={run.triggered_by_name}
            onLocate={actions.onLocateMessage}
          />
        )}

        {hasTaskList && effectiveReply.taskList && (
          <PinnedTaskList taskList={effectiveReply.taskList} defaultOpen className="mx-0 mb-0" />
        )}

        <RunProcess key={run.run_id} reply={effectiveReply} />

        {showQueued && (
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
        )}

        {showThinking && <ThinkingIndicator />}

        {answerText && (
          <div className="min-w-0 rounded-xl border border-border bg-[var(--nw-surface-muted)]/75 px-4 py-3">
            <Markdown content={answerText} streaming={isRunning && !isQueued} />
          </div>
        )}

        {needsApproval && (
          <button
            type="button"
            onClick={() => actions.onOpenTask(run.run_id, taskTitle, 'warning')}
            className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
          >
            <span className="flex min-w-0 items-center gap-2 text-foreground">
              <ShieldAlert
                aria-hidden="true"
                className="size-4 shrink-0 text-[var(--nw-warning)]"
              />
              <span className="truncate">
                {interruptKind === 'user_question'
                  ? '该任务需要你补充信息后继续执行'
                  : '该任务触发了需要人工审批的操作，需要人工确认后继续执行'}
              </span>
            </span>
            <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
              {interruptKind === 'user_question' ? '前往回复' : '打开审批'}
              <ChevronRight aria-hidden="true" className="size-3.5" />
            </span>
          </button>
        )}

        {pendingChild && (
          <button
            type="button"
            data-space-child-approval={pendingChild.run_id}
            aria-label={`去审批 ${pendingChild.agent_name}`}
            onClick={() =>
              actions.onOpenTask(pendingChild.run_id, pendingChild.agent_name, 'warning')
            }
            className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
          >
            <span className="flex min-w-0 items-center gap-2 text-foreground">
              <ShieldAlert
                aria-hidden="true"
                className="size-4 shrink-0 text-[var(--nw-warning)]"
              />
              <span className="truncate">
                协作成员「{pendingChild.agent_name}」需要人工确认后继续执行
              </span>
            </span>
            <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
              去审批
              <ChevronRight aria-hidden="true" className="size-3.5" />
            </span>
          </button>
        )}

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
      </div>
    </MessagePrimitive.Root>
  );
});

/** 持久化 AI员工回复消息：若本会话有缓存过程则展示可折叠 RunProcess，否则展示一键跳转摘要条。 */
const SpaceAgentMessage = memo(function SpaceAgentMessage({
  msg,
  files,
  actions,
}: {
  msg: SpaceMessage;
  files: FileRef[];
  actions: SpaceMessageActions;
}) {
  const cachedLive = useSpaceLiveRuns((s) => (msg.run_id ? s.entries[msg.run_id] : undefined));
  const run = msg.run_id ? actions.runsById.get(msg.run_id) : undefined;
  const needsApproval = Boolean(run && isHumanInterrupt(run.state, run.interrupt_kind));
  const runTone: SubagentTone = run ? subagentStateTone(run.state, run.interrupt_kind) : 'success';
  const taskTitle = run ? deriveRunTitle(run, actions.messagesBySeq) : msg.sender_name;
  const replySeq = msg.reply_to_seq ?? run?.trigger_message_seq ?? null;
  const replied =
    replySeq !== null && replySeq !== undefined ? actions.messagesBySeq.get(replySeq) : undefined;
  const isHighlighted = actions.highlightedSeq === msg.seq;
  const isAssistant = msg.sender_agent_id === null || msg.sender_agent_id === undefined;
  const msgPayload = msg.payload as Record<string, unknown> | null | undefined;
  const handoff = resolveHandoffMeta(run, msgPayload);

  const cachedReply = useMemo<ChatReply | undefined>(() => {
    if (!cachedLive) return undefined;
    const base = cachedLive.reply;
    if (processSteps(base).length === 0 && base.subagents.length === 0) return undefined;
    return {
      ...base,
      state: run?.state ?? (terminalStates.has(base.state) ? base.state : 'completed'),
      failureCode: run?.failure_code ?? base.failureCode,
      interruptKind: run?.interrupt_kind ?? base.interruptKind ?? null,
    };
  }, [cachedLive, run?.failure_code, run?.interrupt_kind, run?.state]);

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      data-highlighted={isHighlighted ? 'true' : undefined}
      className={cn(
        'group flex scroll-mt-6 items-start gap-2.5 transition-colors',
        isHighlighted &&
          '-m-2 rounded-xl bg-[var(--nw-primary-subtle)]/55 p-2 ring-2 ring-primary/50',
      )}
    >
      <MemberAvatar
        name={msg.sender_name}
        kind={isAssistant ? 'assistant' : 'agent'}
        size="sm"
        showAgentCornerBadge
        warningDot={needsApproval}
        className="mt-0.5"
      />
      <div className="flex min-w-0 flex-1 flex-col gap-1.5">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-ui font-semibold text-foreground">{msg.sender_name}</span>
          {handoff && <HandoffBadge fromName={handoff.fromName} reason={handoff.reason} />}
          <AutoSensedBadge msg={msg} actions={actions} />
          {needsApproval && run && (
            <Badge
              variant="outline"
              className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
            >
              <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
              {run.can_current_user_approve ? '待你审批' : '待审批'}
            </Badge>
          )}
          <time className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
            {formatTime(msg.created_at)}
          </time>
          {msg.run_id && (
            <button
              type="button"
              onClick={() => actions.onOpenTask(msg.run_id!, taskTitle, runTone)}
              className="ml-auto inline-flex shrink-0 cursor-pointer items-center gap-0.5 rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
            >
              查看对话
              <ArrowUpRight className="size-3.5" />
            </button>
          )}
        </div>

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
              render={
                <div
                  data-space-bubble="agent"
                  className="flex min-w-0 flex-col gap-2.5 rounded-xl border border-border bg-[var(--nw-surface-muted)]/75 px-4 py-3"
                />
              }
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
                    <ArrowUpRight className="size-3.5" />
                    查看对话
                  </ContextMenuItem>
                </>
              )}
            </ContextMenuContent>
          </ContextMenu>
        )}

        {needsApproval && run && (
          <button
            type="button"
            onClick={() => actions.onOpenTask(run.run_id, taskTitle, 'warning')}
            className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
          >
            <span className="flex min-w-0 items-center gap-2 text-foreground">
              <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
              <span className="truncate">
                该任务触发了需要人工审批的操作，需要人工确认后继续执行
              </span>
            </span>
            <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
              打开审批
              <ChevronRight className="size-3.5" />
            </span>
          </button>
        )}
      </div>
    </MessagePrimitive.Root>
  );
});

function AutomationBroadcastCard({
  msg,
  payload,
  actions,
}: {
  msg: SpaceMessage;
  payload: SpaceAutomationDispatchPayload;
  actions: SpaceMessageActions;
}) {
  const automationId = payload.automation_id || msg.automation_id || '';
  const automation = automationId ? actions.automationsById.get(automationId) : undefined;
  const automationName = payload.automation_name || automation?.name || msg.sender_name;
  const triggerLabel = automation?.schedule_summary || '群自动任务';
  const state = payload.state || 'completed';
  const runId = payload.run_id || msg.run_id || undefined;
  const run = runId ? actions.runsById.get(runId) : undefined;

  const deliverables: FileRef[] = [];
  for (const f of payload.files ?? []) {
    const matched = actions.filesByArtifactId.get(f.artifact_id);
    if (matched) {
      deliverables.push(spaceFileToRef(matched));
    } else {
      deliverables.push({
        artifact_id: f.artifact_id,
        filename: f.filename,
        media_type: 'application/octet-stream',
        byte_size: 0,
        available: true,
      });
    }
  }
  if (deliverables.length === 0 && msg.artifact_ids && msg.artifact_ids.length > 0) {
    deliverables.push(...resolveFileRefs(msg.artifact_ids, actions.filesByArtifactId));
  }

  if (state === 'waiting_approval') {
    const interruptId = payload.interrupt_id || run?.pending_interrupt_id || undefined;
    const canApprove = Boolean(runId && interruptId && (run?.can_current_user_approve ?? true));
    return (
      <div className="flex flex-col gap-2.5 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/60 p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
            <span className="text-sm font-semibold text-foreground">{automationName}</span>
            <Badge
              variant="outline"
              className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
            >
              自动任务 · {triggerLabel}
            </Badge>
          </div>
          <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS.warning)}>
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS.warning)} />
            待审批
          </Badge>
        </div>

        {msg.content && (
          <p className="text-xs leading-relaxed text-muted-foreground">{msg.content}</p>
        )}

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
                  打开审批
                </Button>
              )
            )}
          </div>
        </div>
      </div>
    );
  }

  if (state === 'failed' || state === 'paused') {
    return (
      <div className="flex flex-col gap-2.5 rounded-xl border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <CircleAlert className="size-4 shrink-0 text-[var(--nw-error)]" />
            <span className="text-sm font-semibold text-[var(--nw-error)]">
              {automationName}
              {state === 'paused' || payload.paused_auto ? ' · 已自动暂停' : ' · 执行失败'}
            </span>
          </div>
          <time className="text-xs text-[var(--nw-text-tertiary)]">
            {formatTime(msg.created_at)}
          </time>
        </div>

        {msg.content && (
          <p className="text-xs leading-relaxed text-muted-foreground">{msg.content}</p>
        )}

        {automationId && (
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
        )}
      </div>
    );
  }

  const isRunning = state === 'running' || state === 'dispatched';
  const badgeTone: SubagentTone = isRunning
    ? 'running'
    : state === 'completed'
      ? 'success'
      : 'muted';
  const badgeLabel = isRunning
    ? '运行中'
    : state === 'completed'
      ? '已完成'
      : state === 'skipped'
        ? '已跳过'
        : state === 'missed'
          ? '已错过'
          : state;

  return (
    <div className="flex flex-col gap-3 rounded-xl border border-border bg-card p-3.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Timer className="size-4 shrink-0 text-primary" />
          <span className="text-sm font-semibold text-foreground">{automationName}</span>
          <Badge
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
          >
            自动任务 · {triggerLabel}
          </Badge>
        </div>
        <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS[badgeTone])}>
          <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[badgeTone])} />
          {badgeLabel}
        </Badge>
      </div>

      {msg.content && (
        <p className="text-xs leading-relaxed text-muted-foreground">{msg.content}</p>
      )}

      {deliverables.length > 0 && <FileChips files={deliverables} />}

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
    </div>
  );
}
