import { CheckCircle2, ChevronUp, CircleAlert, ListTodo, LoaderCircle } from 'lucide-react';
import { useState } from 'react';
import type { TaskListSnapshot } from '@/api/chat';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';

/** 固定在输入框上方的主控任务清单：默认折叠，展开后内部滚动查看。 */
export function PinnedTaskList({ taskList }: { taskList: TaskListSnapshot }) {
  const [open, setOpen] = useState(false);
  const items = taskList.items ?? [];
  if (items.length === 0) return null;

  let completed = 0;
  let inProgress = 0;
  let failed = 0;
  let pending = 0;
  for (const item of items) {
    if (item.status === 'completed') completed += 1;
    else if (item.status === 'in_progress') inProgress += 1;
    else if (item.status === 'failed') failed += 1;
    else pending += 1;
  }

  const summary = [
    completed > 0 ? `${completed} 已完成` : null,
    inProgress > 0 ? `${inProgress} 进行中` : null,
    failed > 0 ? `${failed} 失败` : null,
    pending > 0 ? `${pending} 待处理` : null,
  ]
    .filter(Boolean)
    .join(' · ');

  return (
    <Collapsible
      open={open}
      onOpenChange={setOpen}
      className="mx-2 mb-2 overflow-hidden rounded-xl border border-border bg-card shadow-xs"
    >
      <CollapsibleTrigger
        render={
          <button
            type="button"
            aria-label="主控任务清单"
            className="flex w-full cursor-pointer items-center gap-2 px-3.5 py-2.5 text-left transition-colors outline-none hover:bg-accent/40 focus-visible:ring-2 focus-visible:ring-ring"
          />
        }
      >
        <ListTodo className="size-4 shrink-0 text-muted-foreground" />
        <span className="shrink-0 text-sm font-medium text-foreground">任务</span>
        {summary && (
          <span className="min-w-0 flex-1 truncate text-xs text-muted-foreground tabular-nums">
            {summary}
          </span>
        )}
        <ChevronUp
          className={cn(
            'size-4 shrink-0 text-muted-foreground transition-transform duration-200',
            open && 'rotate-180',
          )}
        />
      </CollapsibleTrigger>

      <CollapsibleContent>
        <ul className="flex max-h-56 flex-col gap-2 overflow-y-auto border-t border-border/60 px-3.5 py-2.5">
          {items.map((item) => (
            <li key={item.id} className="flex items-start gap-2.5 text-sm leading-5">
              {item.status === 'completed' ? (
                <CheckCircle2 className="mt-0.5 size-4 shrink-0 text-[var(--nw-success)]" />
              ) : item.status === 'in_progress' ? (
                <LoaderCircle className="mt-0.5 size-4 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
              ) : item.status === 'failed' ? (
                <CircleAlert className="mt-0.5 size-4 shrink-0 text-[var(--nw-error)]" />
              ) : (
                <span
                  aria-hidden="true"
                  className="mt-2 mr-1 ml-1.5 size-1.5 shrink-0 rounded-full bg-muted-foreground/50"
                />
              )}
              <span
                className={cn(
                  'min-w-0 flex-1 break-words',
                  item.status === 'in_progress'
                    ? 'font-medium text-foreground'
                    : item.status === 'failed'
                      ? 'text-[var(--nw-error)]'
                      : 'text-muted-foreground',
                )}
              >
                {item.title}
              </span>
            </li>
          ))}
        </ul>
      </CollapsibleContent>
    </Collapsible>
  );
}
