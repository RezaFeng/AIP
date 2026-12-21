import {
  ArrowUpRight,
  Ban,
  Bot,
  CheckCircle2,
  ChevronUp,
  CircleAlert,
  ListTodo,
  LoaderCircle,
} from 'lucide-react';
import { memo, useState } from 'react';
import type { TaskListSnapshot } from '@/api/chat';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import {
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentThreadView,
} from './subagentStatus';
import type { SubagentTabTarget } from './subagentStatus';

type TaskItem = NonNullable<TaskListSnapshot['items']>[number];

/** 优先按后端 assigned_run_ids 匹配，再回退任务标题与协作成员名称匹配。 */
function matchTaskSubagent(
  item: TaskItem,
  subagents: SubagentThreadView[],
): SubagentThreadView | undefined {
  if (subagents.length === 0) return undefined;
  if (item.assigned_run_ids?.length) {
    const runIds = new Set(item.assigned_run_ids);
    const byRun = subagents.find((s) => runIds.has(s.latest_run_id));
    if (byRun) return byRun;
  }
  const title = item.title.toLowerCase();
  return subagents.find((s) => {
    const names = [s.display_name, s.agent_name].filter((n): n is string =>
      Boolean(n && n.trim().length >= 2),
    );
    return names.some((name) => title.includes(name.trim().toLowerCase()));
  });
}

interface Props {
  taskList: TaskListSnapshot;
  subagents?: SubagentThreadView[];
  activeSubagentThreadId?: string;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSubagentList?: () => void;
  defaultOpen?: boolean;
  className?: string;
}

/** 主控/协作任务清单：默认折叠，展开后展示步骤进度与状态，支持关联跳转协作 AI员工。 */
export const PinnedTaskList = memo(function PinnedTaskList({
  taskList,
  subagents = [],
  activeSubagentThreadId,
  onOpenSubagent,
  onOpenSubagentList,
  defaultOpen = false,
  className,
}: Props) {
  const [open, setOpen] = useState(defaultOpen);
  const items = taskList.items ?? [];
  if (items.length === 0) return null;

  const itemById = new Map(items.map((item) => [item.id, item]));

  let completed = 0;
  let inProgress = 0;
  let failed = 0;
  let skipped = 0;
  let cancelled = 0;
  let pending = 0;
  for (const item of items) {
    if (item.status === 'completed') completed += 1;
    else if (item.status === 'in_progress') inProgress += 1;
    else if (item.status === 'failed') failed += 1;
    else if (item.status === 'skipped') skipped += 1;
    else if (item.status === 'cancelled') cancelled += 1;
    else pending += 1;
  }

  const summary = [
    completed > 0 ? `${completed} 已完成` : null,
    inProgress > 0 ? `${inProgress} 进行中` : null,
    failed > 0 ? `${failed} 失败` : null,
    skipped > 0 ? `${skipped} 已跳过` : null,
    cancelled > 0 ? `${cancelled} 已取消` : null,
    pending > 0 ? `${pending} 待处理` : null,
  ]
    .filter(Boolean)
    .join(' · ');

  const objective = taskList.objective?.trim();

  return (
    <Collapsible
      open={open}
      onOpenChange={setOpen}
      className={cn(
        'mx-2 mb-2 overflow-hidden rounded-xl border border-border bg-card shadow-xs',
        className,
      )}
    >
      <div className="flex items-center gap-1 pr-2">
        <CollapsibleTrigger
          render={
            <button
              type="button"
              aria-label="主控任务清单"
              className="flex min-w-0 flex-1 cursor-pointer items-center gap-2 px-3.5 py-2.5 text-left transition-colors outline-none hover:bg-accent/40 focus-visible:ring-2 focus-visible:ring-ring"
            />
          }
        >
          <ListTodo className="size-4 shrink-0 text-muted-foreground" />
          <span className="shrink-0 text-sm font-medium text-foreground">任务清单</span>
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

        {subagents.length > 0 && onOpenSubagentList && (
          <button
            type="button"
            onClick={onOpenSubagentList}
            className="inline-flex shrink-0 cursor-pointer items-center gap-1 rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 py-0.5 text-xs font-medium text-[var(--nw-type-accent)] transition-colors hover:bg-[var(--nw-primary-subtle)]/80"
          >
            <Bot className="size-3" />
            <span className="tabular-nums">{subagents.length} 位协作成员</span>
            <ArrowUpRight className="size-3" />
          </button>
        )}
      </div>

      <CollapsibleContent>
        {objective && (
          <div className="truncate border-t border-border/60 bg-muted/40 px-3.5 py-1.5 text-xs text-muted-foreground">
            目标：{objective}
          </div>
        )}
        <ul className="flex max-h-56 flex-col gap-1.5 overflow-y-auto border-t border-border/60 px-3 py-2">
          {items.map((item) => {
            const linked = matchTaskSubagent(item, subagents);
            const isSelected = Boolean(linked && linked.thread_id === activeSubagentThreadId);
            const linkedTone = linked
              ? subagentStateTone(linked.latest_state, linked.interrupt_kind)
              : undefined;
            const linkedLabel = linked
              ? linked.agent_name || linked.display_name || 'AI员工'
              : undefined;
            const linkedTitle = linked
              ? linked.display_name || linked.agent_name || 'AI员工'
              : undefined;
            const isChild = Boolean(item.parent_id);
            const unresolvedDeps = (item.depends_on ?? []).filter((depId) => {
              const dep = itemById.get(depId);
              return !dep || (dep.status !== 'completed' && dep.status !== 'skipped');
            });

            return (
              <li
                key={item.id}
                className={cn(
                  'flex items-center gap-2 rounded-md px-2 py-1.5 text-sm leading-5 transition-colors',
                  isChild && 'ml-5 border-l border-border/70 pl-2.5',
                  isSelected
                    ? 'border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]'
                    : item.status === 'in_progress'
                      ? 'bg-[var(--nw-surface-muted)]'
                      : undefined,
                )}
              >
                {item.status === 'completed' ? (
                  <CheckCircle2 className="size-4 shrink-0 text-[var(--nw-success)]" />
                ) : item.status === 'in_progress' ? (
                  <LoaderCircle className="size-4 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
                ) : item.status === 'failed' ? (
                  <CircleAlert className="size-4 shrink-0 text-[var(--nw-error)]" />
                ) : item.status === 'cancelled' ? (
                  <Ban className="size-4 shrink-0 text-[var(--nw-text-tertiary)]" />
                ) : (
                  <span
                    aria-hidden="true"
                    className="mx-1.5 size-1.5 shrink-0 rounded-full bg-muted-foreground/50"
                  />
                )}
                <span
                  className={cn(
                    'min-w-0 flex-1 break-words',
                    isSelected
                      ? 'font-medium text-[var(--nw-type-accent)]'
                      : item.status === 'in_progress'
                        ? 'font-medium text-foreground'
                        : item.status === 'failed'
                          ? 'text-[var(--nw-error)]'
                          : item.status === 'skipped' || item.status === 'cancelled'
                            ? 'text-[var(--nw-text-tertiary)] line-through'
                            : 'text-muted-foreground',
                  )}
                >
                  {item.title}
                </span>

                {unresolvedDeps.length > 0 && (
                  <span
                    title={`等待前置步骤：${unresolvedDeps.map((depId) => `#${depId}`).join('、')}`}
                    className="shrink-0 rounded-full border border-border bg-muted px-1.5 py-0.5 text-xs text-muted-foreground tabular-nums"
                  >
                    依赖 {unresolvedDeps.map((depId) => `#${depId}`).join(' ')}
                  </span>
                )}

                {linked && linkedTone && linkedLabel && linkedTitle && onOpenSubagent && (
                  <button
                    type="button"
                    onClick={() =>
                      onOpenSubagent({ threadId: linked.thread_id, title: linkedTitle })
                    }
                    className={cn(
                      'inline-flex max-w-[190px] shrink-0 cursor-pointer items-center gap-1 rounded-full border px-2 py-0.5 text-xs font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                      isSelected
                        ? 'border-primary bg-primary text-primary-foreground'
                        : TONE_BADGE_CLASS[linkedTone],
                    )}
                  >
                    {!isSelected && (
                      <span
                        aria-hidden="true"
                        className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[linkedTone])}
                      />
                    )}
                    <Bot className="size-3 shrink-0" />
                    <span className="truncate">
                      {isSelected
                        ? `${linkedLabel} · 查看中`
                        : linkedTone === 'running' || linkedTone === 'warning'
                          ? `${linkedLabel} · ${subagentStateLabel(linked.latest_state, linked.interrupt_kind)}`
                          : linkedLabel}
                    </span>
                    <ArrowUpRight className="size-3 shrink-0" />
                  </button>
                )}
              </li>
            );
          })}
        </ul>
      </CollapsibleContent>
    </Collapsible>
  );
});
