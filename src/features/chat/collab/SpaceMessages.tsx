import { MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  AlertCircle,
  ArrowUpRight,
  Bot,
  CheckCircle2,
  ChevronRight,
  CircleAlert,
  Globe,
  LoaderCircle,
  Lock,
  Reply,
  RotateCcw,
  ShieldAlert,
  Timer,
  Undo2,
} from 'lucide-react';
import { createContext, memo, useContext, useMemo } from 'react';
import { terminalStates, type FileRef } from '@/api/chat';
import type {
  SpaceAutomation,
  SpaceFile,
  SpaceMember,
  SpaceMention,
  SpaceMessage,
  SpaceRole,
  SpaceRunSummary,
} from '@/api/spaces';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { FileChips } from '../FileChip';
import { failureDisplay } from '../labels';
import { ChatMarkdownText, Markdown } from '../Markdown';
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
import { deriveRunTitle } from './SpaceTasksPanel';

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

export interface SpaceMessageActions {
  currentUserId?: number;
  filesByArtifactId: Map<string, SpaceFile>;
  membersByUserId: Map<number, SpaceMember>;
  messagesBySeq: Map<number, SpaceMessage>;
  runsById: Map<string, SpaceRunSummary>;
  automationsById: Map<string, SpaceAutomation>;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenAutomation: (automationId: string, title: string, tone: SubagentTone) => void;
  onLocateMessage: (seq: number) => void;
  onQuoteFollowUp: (msg: SpaceMessage) => void;
  onPublishMessage: (messageId: string) => Promise<void>;
  onWithdrawMessage: (messageId: string) => Promise<void>;
  onApproveAutomation: (
    runId: string,
    interruptId: string,
    decision: 'once' | 'standing_grant' | 'reject',
  ) => Promise<void>;
  onRetryAutomation: (automationId: string) => Promise<void>;
}

export const SpaceMessageActionsContext = createContext<SpaceMessageActions>({
  filesByArtifactId: new Map(),
  membersByUserId: new Map(),
  messagesBySeq: new Map(),
  runsById: new Map(),
  automationsById: new Map(),
  onOpenTask: () => undefined,
  onOpenAutomation: () => undefined,
  onLocateMessage: () => undefined,
  onQuoteFollowUp: () => undefined,
  onPublishMessage: async () => undefined,
  onWithdrawMessage: async () => undefined,
  onApproveAutomation: async () => undefined,
  onRetryAutomation: async () => undefined,
});

function resolveFileRefs(
  artifactIds: string[] | undefined,
  filesByArtifactId: Map<string, SpaceFile>,
): FileRef[] {
  if (!artifactIds || artifactIds.length === 0) return [];
  const refs: FileRef[] = [];
  for (const id of artifactIds) {
    const file = filesByArtifactId.get(id);
    if (file) {
      refs.push(spaceFileToRef(file));
    }
  }
  return refs;
}

function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/** 渲染群聊消息正文并按结构化 mentions 内联高亮 `@用户` 与 `@AI员工`（命中本人时额外突出）。 */
function SpaceMentionText({
  content,
  mentions,
  currentUserId,
  inverted = false,
}: {
  content: string;
  mentions?: SpaceMention[] | null;
  currentUserId?: number;
  inverted?: boolean;
}) {
  if (!content) return null;
  const list = (mentions ?? []).filter((m) => m.name.trim().length > 0);
  if (list.length === 0) return <>{content}</>;

  const byToken = new Map<string, SpaceMention>();
  const sorted = [...list].sort((a, b) => b.name.length - a.name.length);
  for (const item of sorted) {
    const token = `@${item.name}`;
    if (!byToken.has(token)) byToken.set(token, item);
  }
  const tokens = [...byToken.keys()];
  if (tokens.length === 0) return <>{content}</>;

  const pattern = new RegExp(`(${tokens.map(escapeRegExp).join('|')})`, 'g');
  const parts = content.split(pattern);

  return (
    <>
      {parts.map((part, idx) => {
        const mention = byToken.get(part);
        if (!mention) return part ? <span key={idx}>{part}</span> : null;
        if (inverted) {
          return (
            <span
              key={idx}
              data-space-mention={mention.type}
              className="mx-0.5 inline rounded-sm bg-primary-foreground/20 px-1 py-0.5 font-semibold text-primary-foreground"
            >
              {part}
            </span>
          );
        }
        const isMe =
          mention.type === 'user' && currentUserId !== undefined && mention.id === currentUserId;
        if (isMe) {
          return (
            <span
              key={idx}
              data-space-mention="me"
              className="mx-0.5 inline rounded-sm bg-primary px-1.5 py-0.5 font-semibold text-primary-foreground"
            >
              {part}
            </span>
          );
        }
        return (
          <span
            key={idx}
            data-space-mention={mention.type}
            className="mx-0.5 inline rounded-sm bg-[var(--nw-primary-subtle)] px-1 py-0.5 font-medium text-[var(--nw-type-accent)]"
          >
            {part}
          </span>
        );
      })}
    </>
  );
}

/** 当前用户发出的群聊气泡（右对齐主蓝底白字，自适应内容宽度，内联高亮 @用户 与 @AI员工）。 */
export const SpaceUserMessage = memo(function SpaceUserMessage() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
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

  const attachments = resolveFileRefs(msg.artifact_ids, actions.filesByArtifactId);
  const replied =
    msg.reply_to_seq !== null && msg.reply_to_seq !== undefined
      ? actions.messagesBySeq.get(msg.reply_to_seq)
      : undefined;
  const fallbackMentions = (msg.mentions ?? []).filter(
    (m) => m.name.trim() && !msg.content.includes(`@${m.name}`),
  );

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      className="group flex scroll-mt-6 flex-col items-end gap-1.5"
    >
      <div className="flex max-w-[85%] flex-wrap items-center justify-end gap-1.5">
        {replied && (
          <button
            type="button"
            onClick={() => actions.onLocateMessage(replied.seq)}
            className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] text-muted-foreground hover:text-foreground"
          >
            <Reply className="size-3" />
            回复 {replied.sender_name}
          </button>
        )}
        {fallbackMentions.map((item) => (
          <Badge
            key={`${item.type}-${item.id}`}
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            @{item.name}
          </Badge>
        ))}
        <span className="text-xs text-[var(--nw-text-tertiary)]">
          我 · {formatTime(msg.created_at)}
        </span>
      </div>

      {attachments.length > 0 && (
        <div className="flex max-w-[85%] justify-end">
          <FileChips files={attachments} />
        </div>
      )}

      {msg.content && (
        <div
          data-space-bubble="self"
          className="w-fit max-w-[85%] rounded-2xl rounded-br-xs bg-primary px-4 py-2.5 text-sm leading-relaxed break-words whitespace-pre-wrap text-primary-foreground shadow-xs"
        >
          <SpaceMentionText
            content={msg.content}
            mentions={msg.mentions}
            currentUserId={actions.currentUserId}
            inverted
          />
        </div>
      )}

      <div className="flex min-h-6 items-center gap-1 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100">
        <CopyActionButton text={msg.content} />
        <Button
          type="button"
          variant="ghost"
          size="icon-xs"
          aria-label="撤回消息"
          onClick={() => void actions.onWithdrawMessage(msg.id)}
          className="text-muted-foreground hover:text-foreground"
        >
          <Undo2 className="size-3.5" />
        </Button>
      </div>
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
    const isPrivateReceipt = rawPayload?.kind === 'private_result_receipt';
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="flex scroll-mt-6 justify-center">
        <span className="inline-flex items-center gap-1.5 rounded-full border border-border bg-muted/70 px-3 py-1 text-xs text-muted-foreground">
          {isThreadReset ? (
            <RotateCcw className="size-3 shrink-0 text-primary" />
          ) : isPrivateReceipt ? (
            <Lock className="size-3 shrink-0 text-[var(--nw-private)]" />
          ) : null}
          <span>{msg.content}</span>
        </span>
      </MessagePrimitive.Root>
    );
  }

  if (msg.sender_type === 'automation' && rawPayload?.kind === 'automation_dispatch') {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="scroll-mt-6">
        <AutomationBroadcastCard
          msg={msg}
          payload={rawPayload as unknown as SpaceAutomationDispatchPayload}
          actions={actions}
        />
      </MessagePrimitive.Root>
    );
  }

  const files = resolveFileRefs(msg.artifact_ids, actions.filesByArtifactId);

  if (msg.visibility === 'private_to_trigger') {
    const canPublish =
      actions.currentUserId !== undefined && msg.visible_to_user_id === actions.currentUserId;
    const privateRun = msg.run_id ? actions.runsById.get(msg.run_id) : undefined;
    const privateTitle = privateRun
      ? deriveRunTitle(privateRun, actions.messagesBySeq)
      : msg.sender_name;
    const privateTone: SubagentTone = privateRun
      ? subagentStateTone(privateRun.state, privateRun.interrupt_kind)
      : 'success';
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="scroll-mt-6">
        <div className="flex flex-col gap-2 rounded-xl border border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] px-3.5 py-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-1.5 text-xs font-semibold text-[var(--nw-private)]">
              <Lock className="size-3.5 shrink-0" />
              <span>{msg.sender_name} · 敏感隔离，仅你可见</span>
            </div>
            <div className="flex items-center gap-2">
              <time className="text-xs text-[var(--nw-text-tertiary)]">
                {formatTime(msg.created_at)}
              </time>
              {msg.run_id && (
                <button
                  type="button"
                  onClick={() => actions.onOpenTask(msg.run_id!, privateTitle, privateTone)}
                  className="inline-flex shrink-0 cursor-pointer items-center gap-0.5 rounded-md px-1.5 py-0.5 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
                >
                  查看对话
                  <ArrowUpRight className="size-3.5" />
                </button>
              )}
              {canPublish && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  onClick={() => void actions.onPublishMessage(msg.id)}
                  className="h-6 gap-1 rounded-full border-[var(--nw-private-border)] bg-background text-[var(--nw-private)] hover:text-[var(--nw-private)]"
                >
                  <Globe className="size-3" />
                  公开到全群
                </Button>
              )}
            </div>
          </div>

          {msg.content && (
            <div className="min-w-0 text-sm text-foreground">
              <MessagePrimitive.Parts>
                {({ part }) => (part.type === 'text' ? <ChatMarkdownText /> : null)}
              </MessagePrimitive.Parts>
            </div>
          )}

          {files.length > 0 && <FileChips files={files} />}
        </div>
      </MessagePrimitive.Root>
    );
  }

  if (msg.sender_type === 'user') {
    const member =
      msg.sender_user_id !== null && msg.sender_user_id !== undefined
        ? actions.membersByUserId.get(msg.sender_user_id)
        : undefined;
    const replied =
      msg.reply_to_seq !== null && msg.reply_to_seq !== undefined
        ? actions.messagesBySeq.get(msg.reply_to_seq)
        : undefined;
    return (
      <MessagePrimitive.Root
        data-space-seq={msg.seq}
        className="group flex scroll-mt-6 flex-col items-start gap-1.5"
      >
        <div className="flex flex-wrap items-center gap-2">
          <Avatar size="sm">
            <AvatarFallback className="bg-[var(--nw-avatar-bg)] text-[11px] font-semibold text-[var(--nw-type-accent)]">
              {msg.sender_name.slice(0, 1)}
            </AvatarFallback>
          </Avatar>
          <span className="text-sm font-semibold text-foreground">{msg.sender_name}</span>
          {member?.role && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {ROLE_LABELS[member.role]}
            </Badge>
          )}
          {replied && (
            <button
              type="button"
              onClick={() => actions.onLocateMessage(replied.seq)}
              className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] text-muted-foreground hover:text-foreground"
            >
              <Reply className="size-3" />
              回复 {replied.sender_name}
            </button>
          )}
          <time className="text-xs text-[var(--nw-text-tertiary)]">
            {formatTime(msg.created_at)}
          </time>
        </div>

        {files.length > 0 && (
          <div className="max-w-[85%]">
            <FileChips files={files} />
          </div>
        )}

        {msg.content && (
          <div
            data-space-bubble="peer"
            className="w-fit max-w-[85%] rounded-2xl rounded-tl-xs border border-[var(--nw-bubble-peer-border)] bg-[var(--nw-bubble-peer-bg)] px-3.5 py-2.5 text-sm leading-relaxed break-words whitespace-pre-wrap text-foreground"
          >
            <SpaceMentionText
              content={msg.content}
              mentions={msg.mentions}
              currentUserId={actions.currentUserId}
            />
          </div>
        )}

        {msg.content && (
          <div className="flex min-h-6 items-center gap-1 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100">
            <CopyActionButton text={msg.content} />
          </div>
        )}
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
        startedAt: base.startedAt ?? initialStartedAt,
      };
    }
    return {
      ...emptyReply(run.run_id),
      state: run.state,
      failureCode: run.failure_code ?? null,
      interruptKind: run.interrupt_kind ?? null,
      startedAt: initialStartedAt,
    };
  }, [liveEntry, run.created_at, run.failure_code, run.interrupt_kind, run.run_id, run.state]);

  const state = effectiveReply.state;
  const interruptKind = effectiveReply.interruptKind ?? run.interrupt_kind ?? null;
  const needsApproval = isHumanInterrupt(state, interruptKind);
  const runTone = subagentStateTone(state, interruptKind);
  const isRunning = !terminalStates.has(state);
  const isFailed = state === 'failed' || state === 'timed_out';
  const answerText = answerOf(effectiveReply);
  const hasProcess = processSteps(effectiveReply).length > 0 || effectiveReply.subagents.length > 0;
  const showThinking = isRunning && !hasProcess && !answerText && !needsApproval;
  const taskTitle = deriveRunTitle(run, actions.messagesBySeq);
  const triggerMsg =
    run.trigger_message_seq !== null && run.trigger_message_seq !== undefined
      ? actions.messagesBySeq.get(run.trigger_message_seq)
      : undefined;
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
      className="group flex scroll-mt-6 flex-col gap-2.5"
    >
      <div className="flex flex-wrap items-center gap-2">
        <span
          className={cn(
            'inline-flex size-6 items-center justify-center rounded-md',
            needsApproval
              ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
              : 'bg-[var(--nw-primary-subtle)] text-primary',
          )}
        >
          <Bot className="size-3.5" />
        </span>
        <span className="text-sm font-semibold text-foreground">{run.agent_name}</span>
        {triggerMsg && (
          <button
            type="button"
            onClick={() => actions.onLocateMessage(triggerMsg.seq)}
            className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] font-normal text-muted-foreground hover:text-foreground"
          >
            回复 {triggerMsg.sender_name} · {formatTime(triggerMsg.created_at)}
          </button>
        )}
        {run.visibility === 'private_to_trigger' && (
          <Badge
            variant="outline"
            className="gap-1 border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] font-normal text-[var(--nw-private)]"
          >
            <Lock className="size-3" />
            仅你可见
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

      <RunProcess key={run.run_id} reply={effectiveReply} />

      {showThinking && <ThinkingIndicator />}

      {answerText && (
        <div className="min-w-0">
          <Markdown content={answerText} streaming={isRunning} />
        </div>
      )}

      {needsApproval && (
        <button
          type="button"
          onClick={() => actions.onOpenTask(run.run_id, taskTitle, 'warning')}
          className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
        >
          <span className="flex min-w-0 items-center gap-2 text-foreground">
            <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
            <span className="truncate">
              {interruptKind === 'user_question'
                ? '该任务需要你补充信息后继续执行'
                : '该任务触发了受控写操作，需要人工确认后继续执行'}
            </span>
          </span>
          <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
            {interruptKind === 'user_question' ? '前往回复' : '打开审批'}
            <ChevronRight className="size-3.5" />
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
  const replied =
    msg.reply_to_seq !== null && msg.reply_to_seq !== undefined
      ? actions.messagesBySeq.get(msg.reply_to_seq)
      : undefined;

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
      className="group flex scroll-mt-6 flex-col gap-2"
    >
      <div className="flex flex-wrap items-center gap-2">
        <span
          className={cn(
            'inline-flex size-6 items-center justify-center rounded-md',
            needsApproval
              ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
              : 'bg-[var(--nw-primary-subtle)] text-primary',
          )}
        >
          <Bot className="size-3.5" />
        </span>
        <span className="text-sm font-semibold text-foreground">{msg.sender_name}</span>
        {replied && (
          <button
            type="button"
            onClick={() => actions.onLocateMessage(replied.seq)}
            className="inline-flex cursor-pointer items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] font-normal text-muted-foreground hover:text-foreground"
          >
            回复 {replied.sender_name} · {formatTime(replied.created_at)}
          </button>
        )}
        {needsApproval && run && (
          <Badge
            variant="outline"
            className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
          >
            <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
            {run.can_current_user_approve ? '待你审批' : '待审批'}
          </Badge>
        )}
        <time className="text-xs text-[var(--nw-text-tertiary)]">{formatTime(msg.created_at)}</time>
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

      {msg.content && (
        <div className="min-w-0">
          <MessagePrimitive.Parts>
            {({ part }) => (part.type === 'text' ? <ChatMarkdownText /> : null)}
          </MessagePrimitive.Parts>
        </div>
      )}

      {files.length > 0 && <FileChips files={files} />}

      {needsApproval && run && (
        <button
          type="button"
          onClick={() => actions.onOpenTask(run.run_id, taskTitle, 'warning')}
          className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
        >
          <span className="flex min-w-0 items-center gap-2 text-foreground">
            <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
            <span className="truncate">该任务触发了受控写操作，需要人工确认后继续执行</span>
          </span>
          <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
            打开审批
            <ChevronRight className="size-3.5" />
          </span>
        </button>
      )}

      <div className="flex min-h-6 items-center gap-2 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100">
        {msg.content && <CopyActionButton text={msg.content} />}
        <button
          type="button"
          onClick={() => actions.onQuoteFollowUp(msg)}
          className="inline-flex cursor-pointer items-center gap-1 text-xs font-medium text-[var(--nw-type-accent)] hover:underline"
        >
          基于此追问
          <ChevronRight className="size-3" />
        </button>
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
