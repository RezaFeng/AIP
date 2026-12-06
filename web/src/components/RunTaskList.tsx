import { useEffect, useId, useState } from "react";
import { CheckCircle2, ChevronDown, Circle, Loader2, MinusCircle, XCircle } from "lucide-react";
import type { TaskItemStatus, TaskListSnapshot } from "@/lib/ag-ui";

function TaskStatusIcon({ status }: { status: TaskItemStatus }) {
  if (status === "completed") return <CheckCircle2 size={15} className="run-task-icon run-task-icon-completed" aria-hidden="true" />;
  if (status === "in_progress") return <Loader2 size={15} className="run-task-icon run-task-icon-in_progress" aria-hidden="true" />;
  if (status === "failed") return <XCircle size={15} className="run-task-icon run-task-icon-failed" aria-hidden="true" />;
  if (status === "skipped") return <MinusCircle size={15} className="run-task-icon run-task-icon-skipped" aria-hidden="true" />;
  return <Circle size={14} className="run-task-icon run-task-icon-pending" aria-hidden="true" />;
}

export default function RunTaskList({
  taskList,
  active = false,
  defaultExpanded = false,
  onToggle,
}: {
  taskList?: TaskListSnapshot;
  active?: boolean;
  defaultExpanded?: boolean;
  onToggle?: () => void;
}) {
  const [choice, setChoice] = useState<boolean | null>(null);
  const panelId = useId();
  const items = taskList?.items ?? [];
  const total = items.length;
  const completed = items.filter((item) => item.status === "completed").length;
  const current = items.find((item) => item.status === "in_progress");
  const hasFailed = items.some((item) => item.status === "failed");
  const expanded = choice ?? (defaultExpanded || active || hasFailed);

  useEffect(() => {
    onToggle?.();
  }, [taskList?.revision, expanded, onToggle]);

  if (!total) return null;

  const summaryStatus: TaskItemStatus = current
    ? "in_progress"
    : hasFailed
      ? "failed"
      : completed === total
        ? "completed"
        : items.every((item) => item.status === "skipped")
          ? "skipped"
          : "pending";
  const label = current ? current.title : "任务进度";

  return (
    <section className="run-task-list" aria-label="任务进度">
      <button
        type="button"
        className="run-task-list-toggle"
        aria-expanded={expanded}
        aria-controls={panelId}
        onClick={() => setChoice(!expanded)}
      >
        <TaskStatusIcon status={summaryStatus} />
        <span className="run-task-list-title">{label}</span>
        <span className="run-task-list-count">{completed}/{total}</span>
        <ChevronDown size={15} aria-hidden="true" />
      </button>
      <div id={panelId} hidden={!expanded} className="run-task-list-body">
        <ol className="run-task-list-items">
          {items.map((item) => (
            <li key={item.id} className={`run-task-item run-task-item-${item.status}`}>
              <TaskStatusIcon status={item.status} />
              <span className="run-task-item-title">{item.title}</span>
            </li>
          ))}
        </ol>
      </div>
    </section>
  );
}
