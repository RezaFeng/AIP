import {
  ArrowLeft,
  ArrowUp,
  Bot,
  CheckCircle2,
  CircleAlert,
  LoaderCircle,
  MessageSquarePlus,
  Paperclip,
  Square,
} from 'lucide-react';
import { useState, type KeyboardEvent } from 'react';
import { toast } from 'sonner';
import { runApi, terminalStates } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { ApprovalCard } from '../ApprovalCard';
import { FileChips } from '../FileChip';
import { formatDuration } from '../format';
import type { Approval } from '../reply';
import {
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  workspaceModeLabel,
} from '../subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from '../submit';
import { useSpaceCache, useSpaceRunDetail } from './queries';

interface Props {
  spaceId: string;
  runId: string;
  fallbackTitle: string;
  onBack: () => void;
}

/** 协作群单 AI员工任务独立标签页：完整执行步骤、多人补充引导、群权限感知审批卡与原生单按钮输入框。 */
export function SpaceTaskTab({ spaceId, runId, fallbackTitle, onBack }: Props) {
  const cache = useSpaceCache();
  const { data: detail, isPending } = useSpaceRunDetail(spaceId, runId);
  const [input, setInput] = useState('');
  const [sending, setSending] = useState(false);
  const [cancelling, setCancelling] = useState(false);

  if (isPending && !detail) {
    return (
      <div className="flex flex-col gap-3 p-4">
        <Skeleton className="h-8 w-2/3" />
        <Skeleton className="h-24 w-full rounded-xl" />
        <Skeleton className="h-32 w-full rounded-xl" />
      </div>
    );
  }

  if (!detail) {
    return (
      <div className="flex h-full items-center justify-center p-4">
        <EmptyState compact title={fallbackTitle} description="未获取到该任务详情" />
      </div>
    );
  }

  const tone = subagentStateTone(detail.state, detail.interrupt_kind);
  const isRunning = !terminalStates.has(detail.state);
  const hasText = input.trim().length > 0;

  const approval: Approval | undefined = detail.pending_interrupt
    ? {
        id: detail.pending_interrupt.id,
        kind: detail.pending_interrupt.kind,
        actions: [
          {
            name: detail.pending_interrupt.tool_name,
            resource_name: detail.pending_interrupt.resource_name,
            preview: detail.pending_interrupt.preview,
          },
        ],
        allowedScopes: ['once'],
      }
    : undefined;

  const handleDecide = async (decision: ApprovalDecision) => {
    if (!detail.pending_interrupt) return;
    await resolveInterrupt(detail.run_id, detail.pending_interrupt.id, decision);
    await Promise.all([
      cache.refreshRunDetail(spaceId, runId),
      cache.refreshRuns(spaceId),
      cache.refreshMessages(spaceId),
    ]);
  };

  const handleSendSteer = async () => {
    const text = input.trim();
    if (!text || sending) return;
    setSending(true);
    try {
      await runApi.steer(detail.run_id, text);
      setInput('');
      toast.success('已补充上下文');
      await cache.refreshRunDetail(spaceId, runId);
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
      await runApi.cancel(detail.run_id);
      await Promise.all([cache.refreshRunDetail(spaceId, runId), cache.refreshRuns(spaceId)]);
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
          <span className="truncate text-sm font-semibold text-foreground">{detail.title}</span>
          <span className="truncate text-xs text-muted-foreground">· {detail.agent_name}</span>
        </div>

        <div className="flex shrink-0 items-center gap-1.5">
          {detail.triggered_by_name && (
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              {detail.triggered_by_name}发起
            </Badge>
          )}
          <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
            {workspaceModeLabel(detail.workspace_mode)}
          </Badge>
          <Badge variant="outline" className={cn('gap-1.5 font-medium', TONE_BADGE_CLASS[tone])}>
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])} />
            {subagentStateLabel(detail.state, detail.interrupt_kind)}
          </Badge>
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-4">
        <div className="flex flex-col gap-4">
          <div className="flex flex-col items-end gap-1">
            <Badge variant="outline" className="bg-muted font-normal text-muted-foreground">
              来自群聊 · {detail.triggered_by_name || '自动任务'}
              {detail.prompt_created_at ? ` · ${formatTime(detail.prompt_created_at)}` : ''}
            </Badge>
            <div className="max-w-[90%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-3.5 py-2.5 text-sm leading-relaxed text-foreground">
              {detail.prompt_text}
            </div>
          </div>

          <div className="flex flex-col gap-2.5">
            <div className="flex items-center gap-2">
              <span className="inline-flex size-6 items-center justify-center rounded-md bg-[var(--nw-primary-subtle)] text-primary">
                <Bot className="size-3.5" />
              </span>
              <span className="text-sm font-semibold text-foreground">{detail.agent_name}</span>
            </div>

            {detail.steps.length > 0 && (
              <div className="flex flex-col gap-1.5 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
                <span className="text-xs font-medium text-foreground">
                  {subagentStateLabel(detail.state, detail.interrupt_kind)} · 已调用{' '}
                  {detail.steps.length} 项能力
                </span>
                <ul className="flex flex-col gap-1">
                  {detail.steps.map((step) => (
                    <li
                      key={step.id}
                      className="flex items-center gap-2 text-xs text-muted-foreground"
                    >
                      {step.status === 'running' ? (
                        <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-none" />
                      ) : step.status === 'failed' ? (
                        <CircleAlert className="size-3.5 shrink-0 text-[var(--nw-error)]" />
                      ) : (
                        <CheckCircle2 className="size-3.5 shrink-0 text-[var(--nw-success)]" />
                      )}
                      <span className="min-w-0 flex-1 truncate">{step.label}</span>
                      {step.duration_ms !== undefined && step.duration_ms !== null && (
                        <span className="shrink-0 text-[11px] tabular-nums">
                          {formatDuration(step.duration_ms)}
                        </span>
                      )}
                    </li>
                  ))}
                </ul>
              </div>
            )}

            {detail.answer && (
              <p className="text-sm leading-relaxed whitespace-pre-wrap text-foreground">
                {detail.answer}
              </p>
            )}

            {detail.artifacts.length > 0 && <FileChips files={detail.artifacts} />}
          </div>

          {detail.steerings.map((steer) => (
            <div
              key={steer.id}
              className="flex items-start gap-2 rounded-xl border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/70 px-3 py-2 text-xs text-[var(--nw-type-accent)]"
            >
              <MessageSquarePlus className="mt-0.5 size-3.5 shrink-0" />
              <span className="min-w-0 flex-1 leading-relaxed break-words">
                <span className="font-semibold">
                  {steer.sender_name} · {formatTime(steer.created_at)}：
                </span>
                {steer.content}
              </span>
            </div>
          ))}

          {approval && detail.pending_interrupt && (
            <ApprovalCard
              approval={approval}
              onDecide={handleDecide}
              headerBadge={
                <Badge
                  variant="outline"
                  className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                >
                  {detail.pending_interrupt.approver_label}
                </Badge>
              }
              identityNote={detail.pending_interrupt.identity_note ?? undefined}
              readOnlyMessage={
                detail.pending_interrupt.can_current_user_approve
                  ? undefined
                  : detail.pending_interrupt.approver_label.startsWith('待')
                    ? detail.pending_interrupt.approver_label
                    : `等待${detail.pending_interrupt.approver_label}`
              }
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
            aria-label="向任务补充上下文"
            placeholder="运行中可随时补充上下文或调整要求，Enter 发送…"
            className="max-h-32 w-full resize-none bg-transparent text-sm leading-6 text-foreground outline-none placeholder:text-muted-foreground"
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
                disabled={!hasText}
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
