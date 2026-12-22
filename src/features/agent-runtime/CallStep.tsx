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
import type { CallKind } from '@/api/chat';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import { formatDuration } from '@/utils/format';
import { callKindLabels } from './labels';
import { Markdown } from './Markdown';
import type { CallActivity } from './reply';
import { activityDetail, activityMeta, activityTitle } from './toolActivity';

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

function wrapCodeFence(code: string, language: string): string {
  const matches = code.match(/`+/g);
  const longest = matches ? Math.max(...matches.map((m) => m.length)) : 0;
  const fence = '`'.repeat(Math.max(3, longest + 1));
  return `${fence}${language}\n${code}\n${fence}`;
}

interface CallStepProps {
  call: CallActivity;
  finished: boolean;
  callLabel: (name: string) => string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** 单条能力调用行：展示语义摘要、单行元信息，并在具备 diff/内容/命令时支持折叠预览。 */
export function CallStep({ call, finished, callLabel, open, onOpenChange }: CallStepProps) {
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
        <p title={meta} className="truncate pl-5 text-xs text-[var(--nw-text-tertiary)]">
          {meta}
        </p>
      )}
      {call.failureReason && (
        <p className="pl-5 text-xs text-[var(--nw-error)]">{call.failureReason}</p>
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
      <CollapsibleContent className="pt-1.5 pl-5">
        <div className="max-h-64 overflow-y-auto rounded-md">
          <Markdown content={wrapCodeFence(detail.code, detail.language)} streaming={false} />
        </div>
        {detail.truncatedNote && (
          <p className="pt-1 text-xs text-[var(--nw-text-tertiary)]">{detail.truncatedNote}</p>
        )}
      </CollapsibleContent>
    </Collapsible>
  );
}
