import { useEffect, useId, useState } from "react";
import { Alert, Button } from "antd";
import {
  Activity,
  CheckCircle2,
  ChevronDown,
  Circle,
  CircleDashed,
  CircleHelp,
  LoaderCircle,
  MinusCircle,
  XCircle,
} from "lucide-react";
import {
  emptyProcess,
  observeProcess,
  pickLatestTaskList,
  reduceProcess,
  type ProcessEntry,
  type ProcessState,
  type TaskItemStatus,
  type TaskListSnapshot,
} from "@/lib/ag-ui";
import { modelAccessFailures } from "@/lib/model-failures";
import RunCalls from "./RunCalls";
import { MessageContent } from "./MessageContent";

function renderStepIcon(status: TaskItemStatus, active: boolean) {
  if (status === "completed") return <CheckCircle2 size={14} className="run-task-icon run-task-icon-completed" aria-hidden="true" />;
  if (status === "in_progress") {
    return active
      ? <LoaderCircle size={14} className="run-task-icon run-task-icon-in_progress" aria-hidden="true" />
      : <Circle size={14} className="run-task-icon run-task-icon-pending" aria-hidden="true" />;
  }
  if (status === "failed") return <XCircle size={14} className="run-task-icon run-task-icon-failed" aria-hidden="true" />;
  if (status === "skipped") return <MinusCircle size={14} className="run-task-icon run-task-icon-skipped" aria-hidden="true" />;
  return <Circle size={14} className="run-task-icon run-task-icon-pending" aria-hidden="true" />;
}

function renderTimelineEntries(entries: ProcessEntry[], active: boolean) {
  return (
    <ol className="run-activity-timeline">
      {entries.map(entry => (
        <li key={entry.id}>
          {entry.kind === "reasoning" ? (
            <span className="run-activity-source">{entry.active && active ? "模型处理中" : "模型处理阶段"}</span>
          ) : entry.kind === "text" ? (
            <details className="run-activity-text">
              <summary>中间说明</summary>
              <MessageContent text={entry.text} />
            </details>
          ) : (
            <>
              <RunCalls
                calls={[
                  {
                    call_id: entry.call.toolCallId,
                    kind: entry.call.kind,
                    name: entry.call.name,
                    status: entry.call.status,
                    sequence: 0,
                    task_id: entry.call.taskId ?? null,
                    started_at: new Date(entry.call.startedAt).toISOString(),
                    finished_at: entry.call.finishedAt ? new Date(entry.call.finishedAt).toISOString() : null,
                    elapsed_ms: entry.call.finishedAt ? Math.max(0, entry.call.finishedAt - entry.call.startedAt) : null,
                    failure_code: entry.call.failureCode,
                    failure_reason:
                      entry.call.failureReason
                      || (entry.call.failureCode ? `执行未成功（${entry.call.failureCode}），请检查对应工具配置或输入。` : undefined),
                  },
                ]}
              />
              {entry.call.summary && <p className="run-activity-summary">{entry.call.summary}</p>}
            </>
          )}
        </li>
      ))}
    </ol>
  );
}

export default function RunActivity({
  state,
  active = false,
  onProgress,
  defaultExpanded = false,
}: {
  state: ProcessState;
  active?: boolean;
  onProgress?: () => void;
  defaultExpanded?: boolean;
}) {
  const [choice, setChoice] = useState<boolean | null>(null);
  const [stepOverrides, setStepOverrides] = useState<Record<string, boolean>>({});
  const id = useId();
  const taskItems = state.taskList?.items ?? [];
  const hasTasks = taskItems.length > 0;
  const attention =
    state.status === "interrupted"
    || state.status === "failed"
    || state.entries.some(entry => entry.kind === "call" && ["failed", "interrupted"].includes(entry.call.status))
    || taskItems.some(item => item.status === "failed");
  const expanded = choice ?? (defaultExpanded || active || attention);
  const entries = state.entries.filter(
    entry => entry.id !== (state.answerId || state.previewId) && (entry.kind !== "text" || Boolean(entry.text)),
  );
  const calls = entries.filter(entry => entry.kind === "call");
  const completedCalls = calls.filter(entry => entry.kind === "call" && entry.call.status === "succeeded").length;
  const runningCall = [...calls].reverse().find(entry => entry.kind === "call" && entry.call.status === "running");
  const reasoning = entries.some(entry => entry.kind === "reasoning" && entry.active);

  const completedSteps = taskItems.filter(item => item.status === "completed").length;
  const currentStep = taskItems.find(item => item.status === "in_progress");
  const failedStep = taskItems.find(item => item.status === "failed");

  const label = hasTasks
    ? state.status === "interrupted"
      ? "等待工具审批"
      : state.status === "failed"
        ? failedStep?.title || "本轮运行未完成"
        : state.status === "cancelled"
          ? "本轮已取消"
          : active
            ? currentStep?.title || "正在规划与执行"
            : "任务进度"
    : state.status === "interrupted"
      ? "等待工具审批"
      : state.status === "failed"
        ? "本轮运行未完成"
        : state.status === "cancelled"
          ? "本轮已取消"
          : !active
            ? "处理过程"
            : runningCall?.kind === "call"
              ? `正在执行 ${runningCall.call.name}`
              : reasoning
                ? "模型处理中"
                : "正在处理";

  const countText = hasTasks
    ? `${completedSteps}/${taskItems.length}`
    : completedCalls > 0
      ? `已完成 ${completedCalls} 项活动`
      : "";

  const isSpinningHeader = active && (state.status === "running" || state.status === "queued");
  const HeaderIcon = state.status === "failed"
    ? XCircle
    : state.status === "cancelled" || state.status === "interrupted"
      ? CircleHelp
      : isSpinningHeader
        ? hasTasks
          ? LoaderCircle
          : CircleDashed
        : CheckCircle2;

  useEffect(() => {
    onProgress?.();
  }, [state.cursor, state.taskList?.revision, expanded, onProgress]);

  if (!entries.length && !active && !attention && !hasTasks) return null;

  const stepIds = new Set(taskItems.map(item => item.id));
  const prePlanEntries: ProcessEntry[] = [];
  const entriesByStep = new Map<string, ProcessEntry[]>();
  if (hasTasks) {
    for (const entry of entries) {
      const targetId = entry.taskId && stepIds.has(entry.taskId) ? entry.taskId : undefined;
      if (targetId) {
        const list = entriesByStep.get(targetId);
        if (list) list.push(entry);
        else entriesByStep.set(targetId, [entry]);
      } else {
        prePlanEntries.push(entry);
      }
    }
  }

  return (
    <section className="run-activity" aria-label="Agent 处理过程" data-process-status={state.status}>
      <button
        className="run-activity-toggle"
        type="button"
        aria-expanded={expanded}
        aria-controls={id}
        onClick={() => setChoice(!expanded)}
      >
        <HeaderIcon
          size={16}
          className={isSpinningHeader && hasTasks ? "run-task-icon-in_progress" : undefined}
          aria-hidden="true"
        />
        <span className="run-activity-title">{label}</span>
        {countText && <span className="run-activity-count">{countText}</span>}
        <ChevronDown size={15} aria-hidden="true" />
      </button>
      <div id={id} hidden={!expanded} className="run-activity-body">
        {state.errorCode && modelAccessFailures[state.errorCode] && (
          <Alert type="error" showIcon message="模型暂不可用" description={modelAccessFailures[state.errorCode]} />
        )}
        {hasTasks ? (
          <>
            {prePlanEntries.length > 0 && (
              <div className="run-task-preplan">{renderTimelineEntries(prePlanEntries, active)}</div>
            )}
            <ol className="run-task-steps">
              {taskItems.map(item => {
                const stepEntries = entriesByStep.get(item.id) ?? [];
                const hasStepEntries = stepEntries.length > 0;
                const stepCallCount = stepEntries.filter(entry => entry.kind === "call").length;
                const defaultStepOpen =
                  hasStepEntries
                  && (item.status === "in_progress"
                    || item.status === "failed"
                    || stepEntries.some(
                      entry =>
                        entry.kind === "call"
                        && (entry.call.status === "running" || entry.call.status === "failed" || entry.call.status === "interrupted"),
                    ));
                const stepOpen = stepOverrides[item.id] ?? defaultStepOpen;
                return (
                  <li key={item.id} className={`run-task-step run-task-step-${item.status}`} data-step-status={item.status}>
                    {hasStepEntries ? (
                      <button
                        type="button"
                        className="run-task-step-head run-task-step-interactive"
                        aria-expanded={stepOpen}
                        onClick={() =>
                          setStepOverrides(current => ({
                            ...current,
                            [item.id]: !stepOpen,
                          }))
                        }
                      >
                        {renderStepIcon(item.status, active)}
                        <span className="run-task-step-title">{item.title}</span>
                        <span className="run-task-step-meta">
                          {stepCallCount > 0 && <span>{stepCallCount}</span>}
                          <ChevronDown size={13} aria-hidden="true" />
                        </span>
                      </button>
                    ) : (
                      <div className="run-task-step-head">
                        {renderStepIcon(item.status, active)}
                        <span className="run-task-step-title">{item.title}</span>
                      </div>
                    )}
                    {hasStepEntries && stepOpen && (
                      <div className="run-task-step-body">{renderTimelineEntries(stepEntries, active)}</div>
                    )}
                  </li>
                );
              })}
            </ol>
          </>
        ) : (
          <>
            {renderTimelineEntries(entries, active)}
            {!entries.length && !state.errorCode && (
              <p className="run-activity-empty">
                <Activity size={14} aria-hidden="true" />
                {state.status === "failed" ? "本轮执行失败" : "等待执行器返回活动"}
              </p>
            )}
          </>
        )}
      </div>
    </section>
  );
}

export function HistoricalRunActivity({
  runId,
  defaultOpen = false,
  taskList,
}: {
  runId: string;
  defaultOpen?: boolean;
  taskList?: TaskListSnapshot | null;
}) {
  const [open, setOpen] = useState(defaultOpen);
  const id = useId();
  const validTasks = pickLatestTaskList(undefined, taskList);
  const completedSteps = validTasks ? validTasks.items.filter(item => item.status === "completed").length : 0;

  if (validTasks && !open) {
    return (
      <section className="run-activity" aria-label="Agent 处理过程" data-process-status="succeeded">
        <button
          className="run-activity-toggle"
          type="button"
          aria-expanded={false}
          aria-controls={id}
          onClick={() => setOpen(true)}
        >
          <CheckCircle2 size={16} aria-hidden="true" />
          <span className="run-activity-title">任务进度</span>
          <span className="run-activity-count">
            {completedSteps}/{validTasks.items.length}
          </span>
          <ChevronDown size={15} aria-hidden="true" />
        </button>
      </section>
    );
  }

  return (
    <div className="run-history">
      {!defaultOpen && !validTasks && (
        <Button
          type="text"
          size="small"
          icon={<Activity size={15} />}
          aria-expanded={open}
          aria-controls={id}
          onClick={() => setOpen(current => !current)}
        >
          处理过程
        </Button>
      )}
      <div id={id} hidden={!open}>
        {open && <HistoricalActivityContent runId={runId} initialTaskList={validTasks} />}
      </div>
    </div>
  );
}

function HistoricalActivityContent({
  runId,
  initialTaskList,
}: {
  runId: string;
  initialTaskList?: TaskListSnapshot;
}) {
  const [state, setState] = useState<ProcessState>(() => ({
    ...emptyProcess(),
    taskList: initialTaskList,
  }));
  const [error, setError] = useState(false);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    setState({ ...emptyProcess(), taskList: initialTaskList });
    setError(false);
    setLoading(true);
    return observeProcess(
      runId,
      {
        onFrame: frame => setState(current => reduceProcess(current, frame)),
        onRun: run => {
          setLoading(false);
          setState(current => ({
            ...current,
            taskList: pickLatestTaskList(current.taskList, run.task_list),
            errorCode: run.failure_code || current.errorCode,
            status:
              run.state === "completed"
                ? "succeeded"
                : run.state === "cancelled"
                  ? "cancelled"
                  : ["failed", "timed_out"].includes(run.state)
                    ? "failed"
                    : current.status,
          }));
        },
        onConnection: fallback => setError(fallback),
        onDenied: () => {
          setState(emptyProcess());
          setError(true);
        },
      },
      false,
    );
  }, [runId, revision, initialTaskList]);

  if (error) {
    return (
      <Alert
        type="warning"
        showIcon
        message="处理过程暂时无法读取"
        action={
          <Button size="small" onClick={() => setRevision(value => value + 1)}>
            重试
          </Button>
        }
      />
    );
  }
  if (loading && !state.taskList?.items.length) {
    return <p role="status">正在读取执行活动…</p>;
  }
  if (state.entries.length || state.taskList?.items.length || state.status === "failed") {
    return <RunActivity state={state} defaultExpanded />;
  }
  return <p>没有已记录的执行活动。</p>;
}
