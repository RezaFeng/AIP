import {
  ChevronDown,
  CircleAlert,
  ListChecks,
  LoaderCircle,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { memo } from 'react';
import type { CallKind } from '@/api/chat';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import { formatDuration } from '@/utils/format';
import { callKindLabels } from './labels';
import type { CallActivity } from './reply';
import {
  activityDetail,
  activityMeta,
  activityTitle,
  type ToolActivityDetail,
} from './toolActivity';

const kindIcons: Record<CallKind, LucideIcon> = {
  skill: Sparkles,
  tool: Wrench,
  mcp: Plug,
  plan: ListChecks,
};

export interface StepIconProps {
  icon: LucideIcon;
  hint: string;
  failed?: boolean;
  warning?: boolean;
  className?: string;
}

export function StepIcon({
  icon: Icon,
  hint,
  failed = false,
  warning = false,
  className,
}: StepIconProps) {
  return (
    <span
      className={cn(
        'inline-flex shrink-0 items-center',
        failed ? 'text-[var(--nw-error)]' : warning ? 'text-[var(--nw-warning)]' : 'text-primary',
        className,
      )}
      title={hint}
    >
      <Icon className="size-3.5" />
    </span>
  );
}

const formatStepElapsed = (from: number, to: number) => {
  const ms = Math.max(0, to - from);
  return ms < 60_000 ? `${(ms / 1000).toFixed(1)} 秒` : formatDuration(ms);
};

function detailHeaderLabel(detail: ToolActivityDetail): string {
  if (detail.kind === 'command') return '命令';
  if (detail.kind === 'diff') return '变更差异';
  return detail.language !== 'text' ? detail.language : '内容';
}

function diffLineClass(line: string): string | undefined {
  if (line.startsWith('@@')) {
    return 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]';
  }
  if (line.startsWith('+') && !line.startsWith('+++')) {
    return 'bg-[var(--nw-success-bg)] text-[var(--nw-success)]';
  }
  if (line.startsWith('-') && !line.startsWith('---')) {
    return 'bg-[var(--nw-error-bg)] text-[var(--nw-error)]';
  }
  return undefined;
}

/** 轻量级工具执行详情面板：与运行过程 12px 密度协调一致，避免嵌套厚重的 Markdown 代码块外框。 */
function CallDetailPanel({ detail }: { detail: ToolActivityDetail }) {
  const copyLabel = detail.kind === 'command' ? '复制命令' : '复制内容';

  return (
    <div className="overflow-hidden rounded-md border border-border/80 bg-background">
      <div className="flex items-center justify-between gap-2 border-b border-border/60 bg-muted/40 px-2.5 py-1">
        <span className="font-mono text-xs text-[var(--nw-text-tertiary)]">
          {detailHeaderLabel(detail)}
        </span>
        <CopyActionButton text={detail.code} label={copyLabel} className="size-5.5" />
      </div>

      {detail.kind === 'diff' ? (
        <div className="max-h-60 overflow-auto py-1 font-mono text-xs leading-5">
          {detail.code.split('\n').map((line, index) => (
            <div
              key={`${index}-${line.slice(0, 16)}`}
              className={cn('px-2.5 whitespace-pre', diffLineClass(line) ?? 'text-foreground')}
            >
              {line || ' '}
            </div>
          ))}
        </div>
      ) : (
        <pre
          className={cn(
            'm-0 max-h-60 overflow-auto px-2.5 py-2 font-mono text-xs leading-5 text-foreground',
            detail.kind === 'command' ? 'break-all whitespace-pre-wrap' : 'whitespace-pre',
          )}
        >
          <code>{detail.code}</code>
        </pre>
      )}

      {detail.truncatedNote && (
        <div className="border-t border-border/60 bg-muted/30 px-2.5 py-1 text-xs text-[var(--nw-text-tertiary)]">
          {detail.truncatedNote}
        </div>
      )}
    </div>
  );
}

interface CallStepProps {
  call: CallActivity;
  finished: boolean;
  callLabel: (name: string) => string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** 单条能力调用行：展示语义摘要、单行元信息，并在具备 diff/内容/命令时支持折叠预览。 */
export const CallStep = memo(function CallStep({
  call,
  finished,
  callLabel,
  open,
  onOpenChange,
}: CallStepProps) {
  const isFailed = call.status === 'failed';
  const isWaiting = call.status === 'interrupted' && !finished;
  const isRunning = call.status === 'running' || isWaiting;
  const isMutedInterrupted =
    call.status === 'interrupted' && finished && !call.name.toLowerCase().includes('delegate');

  const catalogTitle = callLabel(call.name);
  const title = activityTitle(call.activity) ?? catalogTitle;
  const meta = activityMeta(call.activity);
  const detail = activityDetail(call.activity);

  const rowInner = (
    <>
      {isRunning ? (
        <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
      ) : isFailed ? (
        <CircleAlert className="size-3.5 shrink-0 text-[var(--nw-error)]" />
      ) : (
        <StepIcon icon={kindIcons[call.kind]} hint={callKindLabels[call.kind]} />
      )}
      <span
        title={catalogTitle}
        className={cn(
          'min-w-0 flex-1 truncate',
          isFailed
            ? 'text-[var(--nw-error)]'
            : isMutedInterrupted
              ? 'text-muted-foreground'
              : 'text-foreground',
        )}
      >
        {title}
      </span>
      {call.finishedAt && (
        <span className="shrink-0 whitespace-nowrap text-[var(--nw-text-tertiary)] tabular-nums">
          {formatStepElapsed(call.startedAt, call.finishedAt)}
        </span>
      )}
      {detail && (
        <ChevronDown
          className={cn(
            'size-3.5 shrink-0 text-muted-foreground transition-transform duration-200',
            open && 'rotate-180',
          )}
        />
      )}
    </>
  );

  const subLines = (
    <>
      {meta && (
        <p title={meta} className="truncate pl-5.5 text-xs text-[var(--nw-text-tertiary)]">
          {meta}
        </p>
      )}
      {call.failureReason && (
        <p className="pl-5.5 text-xs text-[var(--nw-error)]">{call.failureReason}</p>
      )}
    </>
  );

  if (!detail) {
    return (
      <div className="flex flex-col gap-0.5 py-0.5 text-xs">
        <div className="flex items-center gap-2">{rowInner}</div>
        {subLines}
      </div>
    );
  }

  return (
    <Collapsible open={open} onOpenChange={onOpenChange} className="flex flex-col gap-0.5 text-xs">
      <CollapsibleTrigger
        render={
          <button
            type="button"
            className="flex w-full cursor-pointer items-center gap-2 py-0.5 text-left outline-none hover:opacity-90 focus-visible:ring-2 focus-visible:ring-ring"
          />
        }
      >
        {rowInner}
      </CollapsibleTrigger>
      {subLines}
      <CollapsibleContent className="pt-1.5 pl-5.5">
        <CallDetailPanel detail={detail} />
      </CollapsibleContent>
    </Collapsible>
  );
});
