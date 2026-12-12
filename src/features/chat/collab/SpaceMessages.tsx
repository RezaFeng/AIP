import { MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  Bot,
  CheckCircle2,
  ChevronRight,
  CircleAlert,
  Lock,
  ShieldAlert,
  Timer,
} from 'lucide-react';
import { createContext, memo, useContext } from 'react';
import type { FileRef } from '@/api/chat';
import type { SpaceAutomationCard, SpaceMessage, SpaceRole } from '@/api/spaces';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { FileChips } from '../FileChip';
import { formatDuration } from '../format';
import { ChatMarkdownText } from '../Markdown';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';

const ROLE_LABELS: Record<SpaceRole, string> = {
  owner: '群主',
  admin: '管理员',
  member: '成员',
};

export interface SpaceMessageActions {
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenAutomation: (automationId: string, title: string, tone: SubagentTone) => void;
  onQuoteFollowUp: (agentName: string, summaryTitle: string) => void;
  onApproveAutomation: (
    card: SpaceAutomationCard,
    decision: 'once' | 'standing_grant' | 'reject',
  ) => Promise<void>;
  onRetryAutomation: (automationId: string) => Promise<void>;
  onPreviewFile: (file: FileRef) => void;
}

export const SpaceMessageActionsContext = createContext<SpaceMessageActions>({
  onOpenTask: () => undefined,
  onOpenAutomation: () => undefined,
  onQuoteFollowUp: () => undefined,
  onApproveAutomation: async () => undefined,
  onRetryAutomation: async () => undefined,
  onPreviewFile: () => undefined,
});

/** 当前用户发出的群聊气泡（右对齐，带 @AI员工 徽标、附件与复制操作）。 */
export const SpaceUserMessage = memo(function SpaceUserMessage() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  if (!msg) return null;

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      className="group flex scroll-mt-6 flex-col items-end gap-1.5"
    >
      <div className="flex max-w-[85%] flex-wrap items-center justify-end gap-1.5">
        {msg.mentions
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

      {msg.attachments.length > 0 && (
        <div className="flex max-w-[85%] justify-end">
          <FileChips files={msg.attachments} />
        </div>
      )}

      <div className="max-w-[85%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2.5 text-sm leading-relaxed break-words whitespace-pre-wrap text-foreground">
        <MessagePrimitive.Parts />
      </div>

      <div className="flex min-h-6 items-center gap-1 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100">
        <CopyActionButton text={msg.content} />
      </div>
    </MessagePrimitive.Root>
  );
});

/** 群聊时间线异构条目：同事发言、AI员工公开回复、敏感隔离卡片与自动任务全状态播报卡片。 */
export const SpaceTimelineItem = memo(function SpaceTimelineItem() {
  const msg = useAuiState((s) => s.message.metadata.custom?.spaceMsg as SpaceMessage | undefined);
  const actions = useContext(SpaceMessageActionsContext);
  if (!msg) return null;

  if (msg.sender_type === 'automation' && msg.automation_card) {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="scroll-mt-6">
        <AutomationBroadcastCard card={msg.automation_card} actions={actions} />
      </MessagePrimitive.Root>
    );
  }

  if (msg.visibility === 'private_to_trigger') {
    return (
      <MessagePrimitive.Root data-space-seq={msg.seq} className="scroll-mt-6">
        <div className="flex flex-col gap-1.5 rounded-xl border border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] px-3.5 py-2.5">
          <div className="flex items-center gap-1.5 text-xs font-semibold text-[var(--nw-private)]">
            <Lock className="size-3.5 shrink-0" />
            <span>{msg.sender_name} · 敏感隔离，仅你可见</span>
          </div>
          <p className="text-xs leading-relaxed text-muted-foreground">{msg.content}</p>
        </div>
      </MessagePrimitive.Root>
    );
  }

  if (msg.sender_type === 'user') {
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
          {msg.sender_role && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {ROLE_LABELS[msg.sender_role]}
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
          {msg.attachments.length > 0 && <FileChips files={msg.attachments} />}
        </div>
      </MessagePrimitive.Root>
    );
  }

  const pending = msg.pending_approval;
  const proc = msg.process_summary;

  return (
    <MessagePrimitive.Root
      data-space-seq={msg.seq}
      className="group flex scroll-mt-6 flex-col gap-2"
    >
      <div className="flex flex-wrap items-center gap-2">
        <span
          className={cn(
            'inline-flex size-6 items-center justify-center rounded-md',
            pending
              ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
              : 'bg-[var(--nw-primary-subtle)] text-primary',
          )}
        >
          <Bot className="size-3.5" />
        </span>
        <span className="text-sm font-semibold text-foreground">{msg.sender_name}</span>
        {msg.reply_to_author && (
          <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
            回复 {msg.reply_to_author}
            {msg.reply_to_time ? ` · ${msg.reply_to_time}` : ''}
          </Badge>
        )}
        {pending && (
          <Badge
            variant="outline"
            className="gap-1.5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
          >
            <span className="size-1.5 rounded-full bg-[var(--nw-warning)]" />
            {pending.approver_label}
          </Badge>
        )}
        <time className="text-xs text-[var(--nw-text-tertiary)]">{formatTime(msg.created_at)}</time>
      </div>

      {proc && (
        <button
          type="button"
          onClick={() =>
            actions.onOpenTask(
              proc.run_id,
              msg.sender_name,
              proc.state === 'completed' ? 'success' : 'running',
            )
          }
          className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-1.5 text-left text-xs text-muted-foreground transition-colors hover:text-foreground"
        >
          <span className="flex min-w-0 items-center gap-1.5 truncate">
            <CheckCircle2 className="size-3.5 shrink-0 text-[var(--nw-success)]" />
            <span className="truncate">
              已完成
              {proc.elapsed_ms ? ` · 用时 ${formatDuration(proc.elapsed_ms)}` : ''}
              {proc.call_count ? ` · 调用 ${proc.call_count} 项能力` : ''}
              {proc.execution_identity ? ` · ${proc.execution_identity}` : ''}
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

      {msg.artifacts.length > 0 && <FileChips files={msg.artifacts} />}

      {pending && (
        <button
          type="button"
          onClick={() => actions.onOpenTask(pending.run_id, msg.sender_name, 'warning')}
          className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-left text-xs transition-colors hover:bg-[var(--nw-warning-bg)]/80"
        >
          <span className="flex min-w-0 items-center gap-2 text-foreground">
            <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
            <span className="truncate">{pending.summary}</span>
          </span>
          <span className="inline-flex shrink-0 items-center gap-0.5 font-semibold text-[var(--nw-warning-strong)]">
            打开审批
            <ChevronRight className="size-3.5" />
          </span>
        </button>
      )}
    </MessagePrimitive.Root>
  );
});

function AutomationBroadcastCard({
  card,
  actions,
}: {
  card: SpaceAutomationCard;
  actions: SpaceMessageActions;
}) {
  if (card.dispatch_state === 'waiting_approval') {
    return (
      <div className="flex flex-col gap-2.5 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/60 p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" />
            <span className="text-sm font-semibold text-foreground">{card.automation_name}</span>
            <Badge
              variant="outline"
              className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
            >
              自动任务 · {card.trigger_label}
            </Badge>
          </div>
          <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS.warning)}>
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS.warning)} />待
            {card.responsible_name || '责任人'}审批
          </Badge>
        </div>

        {card.summary && (
          <p className="text-xs leading-relaxed text-muted-foreground">{card.summary}</p>
        )}

        <div className="flex flex-wrap items-center justify-between gap-2">
          {card.responsible_name && (
            <span className="text-xs text-[var(--nw-text-tertiary)]">
              责任人：{card.responsible_name}
            </span>
          )}
          {card.can_current_user_approve && (
            <div className="flex flex-wrap items-center gap-1.5">
              <Button
                type="button"
                variant="outline"
                size="xs"
                className="rounded-full"
                onClick={() => void actions.onApproveAutomation(card, 'reject')}
              >
                拒绝
              </Button>
              <Button
                type="button"
                variant="outline"
                size="xs"
                className="rounded-full border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
                onClick={() => void actions.onApproveAutomation(card, 'once')}
              >
                仅本次允许
              </Button>
              <Button
                type="button"
                size="xs"
                className="rounded-full"
                onClick={() => void actions.onApproveAutomation(card, 'standing_grant')}
              >
                本任务常驻允许
              </Button>
            </div>
          )}
        </div>
      </div>
    );
  }

  if (card.dispatch_state === 'failed') {
    return (
      <div className="flex flex-col gap-2.5 rounded-xl border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <CircleAlert className="size-4 shrink-0 text-[var(--nw-error)]" />
            <span className="text-sm font-semibold text-[var(--nw-error)]">
              {card.automation_name} · 已自动暂停
            </span>
          </div>
          {card.failure_count && (
            <Badge
              variant="outline"
              className="border-[var(--nw-error-border)] bg-background text-[var(--nw-error)]"
            >
              连续失败 {card.failure_count} 次
            </Badge>
          )}
        </div>

        {card.error_message && (
          <p className="text-xs leading-relaxed text-muted-foreground">{card.error_message}</p>
        )}

        <div className="flex items-center justify-end gap-2">
          <Button
            type="button"
            variant="outline"
            size="xs"
            className="rounded-full border-[var(--nw-error-border)] text-[var(--nw-error)]"
            onClick={() =>
              actions.onOpenAutomation(card.automation_id, card.automation_name, 'error')
            }
          >
            去修复配置
          </Button>
          <Button
            type="button"
            variant="outline"
            size="xs"
            className="rounded-full"
            onClick={() => void actions.onRetryAutomation(card.automation_id)}
          >
            立即重试
          </Button>
        </div>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3 rounded-xl border border-border bg-card p-3.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Timer className="size-4 shrink-0 text-primary" />
          <span className="text-sm font-semibold text-foreground">{card.automation_name}</span>
          <Badge
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
          >
            自动任务 · {card.trigger_label}
          </Badge>
        </div>
        <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS.success)}>
          <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS.success)} />
          已完成{card.elapsed_ms ? ` · ${formatDuration(card.elapsed_ms)}` : ''}
        </Badge>
      </div>

      {card.kpis && card.kpis.length > 0 && (
        <div className="grid grid-cols-3 gap-2">
          {card.kpis.map((kpi) => (
            <div
              key={kpi.label}
              className="flex flex-col gap-0.5 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2"
            >
              <span className="text-[11px] text-muted-foreground">{kpi.label}</span>
              <span
                className={cn(
                  'text-base font-semibold tabular-nums',
                  kpi.tone === 'error'
                    ? 'text-[var(--nw-error)]'
                    : kpi.tone === 'warning'
                      ? 'text-[var(--nw-warning)]'
                      : kpi.tone === 'success'
                        ? 'text-[var(--nw-success)]'
                        : 'text-foreground',
                )}
              >
                {kpi.value}
              </span>
            </div>
          ))}
        </div>
      )}

      {card.summary && (
        <p className="text-xs leading-relaxed text-muted-foreground">{card.summary}</p>
      )}

      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          {card.deliverables && card.deliverables.length > 0 && (
            <FileChips files={card.deliverables} />
          )}
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={() =>
              actions.onOpenAutomation(card.automation_id, card.automation_name, 'success')
            }
          >
            查看过程
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-0.5 text-[var(--nw-type-accent)]"
            onClick={() => actions.onQuoteFollowUp(card.agent_name, card.automation_name)}
          >
            基于此追问
            <ChevronRight className="size-3.5" />
          </Button>
        </div>
      </div>
    </div>
  );
}
