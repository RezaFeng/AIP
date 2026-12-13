import { MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  Bot,
  CheckCircle2,
  ChevronRight,
  CircleAlert,
  Globe,
  LoaderCircle,
  Lock,
  Reply,
  ShieldAlert,
  Timer,
  Undo2,
} from 'lucide-react';
import { createContext, memo, useContext } from 'react';
import type { FileRef } from '@/api/chat';
import type {
  SpaceAutomation,
  SpaceFile,
  SpaceMember,
  SpaceMessage,
  SpaceRole,
  SpaceRunSummary,
} from '@/api/spaces';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { FileChips } from '../FileChip';
import { ChatMarkdownText } from '../Markdown';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';
import { spaceFileToRef } from './SpaceFilesPanel';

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

/** 当前用户发出的群聊气泡（右对齐，带 @AI员工 徽标、附件、复制与撤回）。 */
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
        {(msg.mentions ?? [])
          .filter((m) => m.type === 'agent')
          .map((agent) => (
            <Badge
              key={`agent-${agent.id}`}
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              @{agent.name}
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

      <div className="max-w-[85%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2.5 text-sm leading-relaxed break-words whitespace-pre-wrap text-foreground">
        <MessagePrimitive.Parts />
      </div>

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

/** 群聊时间线异构条目：同事发言、系统回执、AI员工公开回复、敏感隔离卡片与自动任务全状态播报卡片。 */
export const SpaceTimelineItem = memo(function SpaceTimelineItem() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  const actions = useContext(SpaceMessageActionsContext);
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
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="flex scroll-mt-6 justify-center">
        <span className="inline-flex items-center gap-1.5 rounded-full border border-border bg-muted/70 px-3 py-1 text-xs text-muted-foreground">
          <Lock className="size-3 shrink-0 text-[var(--nw-private)]" />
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
    return (
      <MessagePrimitive.Root
        data-space-seq={msg.seq}
        className="group flex scroll-mt-6 flex-col gap-1.5"
      >
        <div className="flex items-center gap-2">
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
          <time className="text-xs text-[var(--nw-text-tertiary)]">
            {formatTime(msg.created_at)}
          </time>
        </div>

        <div className="flex max-w-[85%] flex-col gap-2 rounded-2xl rounded-tl-xs border border-border bg-[var(--nw-surface-muted)] px-3.5 py-2.5">
          <div className="text-sm leading-relaxed break-words whitespace-pre-wrap text-foreground">
            <MessagePrimitive.Parts />
          </div>
          {files.length > 0 && <FileChips files={files} />}
        </div>
      </MessagePrimitive.Root>
    );
  }

  const run = msg.run_id ? actions.runsById.get(msg.run_id) : undefined;
  const needsApproval = Boolean(run && isHumanInterrupt(run.state, run.interrupt_kind));
  const runTone: SubagentTone = run ? subagentStateTone(run.state, run.interrupt_kind) : 'success';
  const replied =
    msg.reply_to_seq !== null && msg.reply_to_seq !== undefined
      ? actions.messagesBySeq.get(msg.reply_to_seq)
      : undefined;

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
      </div>

      {msg.run_id && (
        <button
          type="button"
          onClick={() => actions.onOpenTask(msg.run_id!, msg.sender_name, runTone)}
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
          <ChevronRight className="size-3.5 shrink-0" />
        </button>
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
          onClick={() => actions.onOpenTask(run.run_id, msg.sender_name, 'warning')}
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
