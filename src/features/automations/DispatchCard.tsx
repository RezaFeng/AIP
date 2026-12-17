import { ArrowUpRight, Check, Loader2 } from 'lucide-react';
import { useNavigate } from 'react-router';
import type { AutomationDispatch } from '@/api/automations';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  DISPATCH_REASON_LABELS,
  DISPATCH_STATE_META,
  formatDuration,
  TRIGGER_SOURCE_LABELS,
} from './schedule';

interface Props {
  dispatch: AutomationDispatch;
  showAutomationName?: boolean;
  onSelectAutomation?: (automationId: string) => void;
  onMarkRead?: (dispatchId: string) => void;
  onNavigate?: () => void;
  markingRead?: boolean;
}

export function DispatchCard({
  dispatch,
  showAutomationName = false,
  onSelectAutomation,
  onMarkRead,
  onNavigate,
  markingRead = false,
}: Props) {
  const navigate = useNavigate();
  const stateMeta = DISPATCH_STATE_META[dispatch.dispatch_state];
  const duration = formatDuration(dispatch.triggered_at, dispatch.finished_at);

  const bodyText =
    dispatch.result_summary ||
    dispatch.error_message ||
    (dispatch.reason_code
      ? (DISPATCH_REASON_LABELS[dispatch.reason_code] ?? dispatch.reason_code)
      : null);

  const isErrorTone =
    !dispatch.result_summary &&
    (dispatch.dispatch_state === 'failed' || dispatch.dispatch_state === 'missed');

  const actionLabel =
    dispatch.dispatch_state === 'waiting_approval'
      ? '前往审批'
      : dispatch.dispatch_state === 'failed'
        ? '查看详情'
        : '查看结果';

  const handleOpenSession = () => {
    if (!dispatch.session_id) return;
    if (!dispatch.is_read) onMarkRead?.(dispatch.id);
    onNavigate?.();
    void navigate(`/chat/${dispatch.session_id}`);
  };

  return (
    <article
      className={cn(
        'flex flex-col gap-3 rounded-lg border border-border bg-card p-4 transition-colors hover:border-[var(--nw-primary-border)]',
        !dispatch.is_read && 'border-[var(--nw-primary-border)] bg-[var(--nw-surface-muted)]',
      )}
    >
      <div className="flex items-start justify-between gap-3">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {!dispatch.is_read && (
            <span
              className="size-2 shrink-0 rounded-full bg-primary"
              aria-label="未读"
              title="未读"
            />
          )}
          {showAutomationName && (
            <button
              type="button"
              onClick={() => onSelectAutomation?.(dispatch.automation_id)}
              className="max-w-[240px] cursor-pointer truncate text-sm font-medium text-foreground transition-colors hover:text-primary focus-visible:underline focus-visible:outline-none"
            >
              {dispatch.automation_name}
            </button>
          )}
          <span
            className={cn(
              'text-sm',
              showAutomationName ? 'text-xs text-muted-foreground' : 'font-medium text-foreground',
            )}
          >
            {formatTime(dispatch.triggered_at)}
          </span>
          <Badge variant="secondary" className="font-normal text-muted-foreground">
            {TRIGGER_SOURCE_LABELS[dispatch.trigger_source]}
          </Badge>
        </div>

        <Badge variant="outline" className={cn('shrink-0', stateMeta.badgeClass)}>
          {stateMeta.active && (
            <Loader2 className="size-3 animate-spin motion-reduce:animate-none" />
          )}
          {stateMeta.label}
        </Badge>
      </div>

      {bodyText && (
        <p
          className={cn(
            'line-clamp-3 text-sm leading-relaxed break-words',
            isErrorTone ? 'text-[var(--nw-error)]' : 'text-muted-foreground',
          )}
        >
          {bodyText}
        </p>
      )}

      <div className="flex items-center justify-between gap-3 pt-0.5">
        <span className="text-xs text-[var(--nw-text-tertiary)]">{duration}</span>

        <div className="flex items-center gap-2">
          {!dispatch.is_read && onMarkRead && (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-xs text-muted-foreground"
              disabled={markingRead}
              onClick={() => onMarkRead(dispatch.id)}
            >
              <Check className="size-3.5" />
              标为已读
            </Button>
          )}

          {dispatch.session_id && (
            <Button
              type="button"
              variant={dispatch.dispatch_state === 'waiting_approval' ? 'default' : 'link'}
              size="sm"
              className={cn(
                'h-7 text-xs',
                dispatch.dispatch_state === 'waiting_approval' ? 'px-2.5' : 'px-0',
              )}
              onClick={handleOpenSession}
            >
              {actionLabel}
              <ArrowUpRight className="size-3.5" />
            </Button>
          )}
        </div>
      </div>
    </article>
  );
}
