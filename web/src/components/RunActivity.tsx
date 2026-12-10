import { useEffect, useId, useMemo, useState } from "react";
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
  normalizeTaskListSnapshot,
  observeProcess,
  processStatusFromRunState,
  reduceProcess,
  syncProcessWithRun,
  type ProcessEntry,
  type ProcessState,
  type TaskItemStatus,
  type TaskListSnapshot,
} from "@/lib/ag-ui";
import { modelAccessFailures } from "@/lib/model-failures";
import { RunCallRow } from "./RunCalls";
import { MessageContent } from "./MessageContent";
import "@/styles/chat-activity.css";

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
              <RunCallRow
                startedAtMs={entry.call.startedAt}
                call={{
                  call_id: entry.call.toolCallId,
                  kind: entry.call.kind,
                  name: entry.call.name,
                  status: entry.call.status,
                  sequence: 0,
                  task_id: entry.taskId ?? null,
                  elapsed_ms: entry.call.finishedAt ? Math.max(0, entry.call.finishedAt - entry.call.startedAt) : null,
                  failure_code: entry.call.failureCode,
                  failure_reason:
                    entry.call.failureReason
                    || (entry.call.failureCode ? `执行未成功（${entry.call.failureCode}），请检查对应工具配置或输入。` : undefined),
                }}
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
  expanded: controlledExpanded,
  onToggle,
}: {
  state: ProcessState;
  active?: boolean;
  onProgress?: () => void;
  defaultExpanded?: boolean;
  expanded?: boolean;
  onToggle?: (next: boolean) => void;
}) {
  const [choice, setChoice] = useState<boolean | null>(null);
  const [stepOverrides, setStepOverrides] = useState<Record<string, boolean>>({});
  const id = useId();
  const taskItems = state.taskList?.items ?? [];
  const hasTasks = taskItems.length > 0;

  const {
    entries,
    completedCalls,
    runningCall,
    reasoning,
    hasCallAttention,
    prePlanEntries,
    entriesByStep,
  } = useMemo(() => {
    const visible = state.entries.filter(
      entry => entry.id !== (state.answerId || state.previewId) && (entry.kind !== "text" || Boolean(entry.text)),
    );
    let succeeded = 0;
    let currentRunning: Extract<ProcessEntry, { kind: "call" }> | undefined;
    let activeReasoning = false;
    let callIssue = false;
    for (const entry of visible) {
      if (entry.kind === "call") {
        if (entry.call.status === "succeeded") succeeded += 1;
        else if (entry.call.status === "running") currentRunning = entry;
        else if (entry.call.status === "failed" || entry.call.status === "interrupted") callIssue = true;
      } else if (entry.kind === "reasoning" && entry.active) {
        activeReasoning = true;
      }
    }
    const prePlan: ProcessEntry[] = [];
    const byStep = new Map<string, ProcessEntry[]>();
    if (taskItems.length > 0) {
      const stepIds = new Set(taskItems.map(item => item.id));
      for (const entry of visible) {
        const targetId = entry.taskId && stepIds.has(entry.taskId) ? entry.taskId : undefined;
        if (targetId) {
          const list = byStep.get(targetId);
          if (list) list.push(entry);
          else byStep.set(targetId, [entry]);
        } else {
          prePlan.push(entry);
        }
      }
    }
    return {
      entries: visible,
      completedCalls: succeeded,
      runningCall: currentRunning,
      reasoning: activeReasoning,
      hasCallAttention: callIssue,
      prePlanEntries: prePlan,
      entriesByStep: byStep,
    };
  }, [state.entries, state.answerId, state.previewId, taskItems]);

  const completedSteps = taskItems.filter(item => item.status === "completed").length;
  const currentStep = taskItems.find(item => item.status === "in_progress");
  const failedStep = taskItems.find(item => item.status === "failed");
  const attention =
    state.status === "interrupted"
    || state.status === "failed"
    || hasCallAttention
    || Boolean(failedStep);
  const expanded = controlledExpanded ?? choice ?? (defaultExpanded || active || attention);

  const label = state.status === "interrupted"
    ? "等待工具审批"
    : state.status === "failed"
      ? failedStep?.title || "本轮运行未完成"
      : state.status === "cancelled"
        ? "本轮已取消"
        : hasTasks
          ? active
            ? currentStep?.title || "正在规划与执行"
            : "任务进度"
          : !active
            ? "处理过程"
            : runningCall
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

  const progressKey = `${entries.length}:${completedCalls}:${runningCall?.id ?? ""}:${reasoning ? 1 : 0}:${state.status}:${state.taskList?.revision ?? 0}:${expanded ? 1 : 0}`;
  useEffect(() => {
    if (expanded || active) onProgress?.();
  }, [progressKey, expanded, active, onProgress]);

  if (!entries.length && !active && !attention && !hasTasks) return null;

  const toggleExpanded = () => {
    const next = !expanded;
    if (onToggle) onToggle(next);
    else setChoice(next);
  };

  return (
    <section className="run-activity" aria-label="Agent 处理过程" data-process-status={state.status}>
      <button
        className="run-activity-toggle"
        type="button"
        aria-expanded={expanded}
        aria-controls={id}
        onClick={toggleExpanded}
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
  runState,
}: {
  runId: string;
  defaultOpen?: boolean;
  taskList?: TaskListSnapshot | null;
  runState?: string | null;
}) {
  const [open, setOpen] = useState(defaultOpen);
  const id = useId();
  const validTasks = useMemo(() => normalizeTaskListSnapshot(taskList), [taskList]);
  const collapsedStatus: ProcessState["status"] = runState
    ? processStatusFromRunState(runState, false)
    : validTasks?.items.some(item => item.status === "failed")
      ? "failed"
      : "succeeded";

  if (validTasks && !open) {
    return (
      <RunActivity
        state={{ ...emptyProcess(), status: collapsedStatus, taskList: validTasks }}
        expanded={false}
        onToggle={next => setOpen(next)}
      />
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
        {open && <HistoricalActivityContent runId={runId} initialTaskList={validTasks} initialStatus={collapsedStatus} />}
      </div>
    </div>
  );
}

function HistoricalActivityContent({
  runId,
  initialTaskList,
  initialStatus,
}: {
  runId: string;
  initialTaskList?: TaskListSnapshot;
  initialStatus: ProcessState["status"];
}) {
  const [state, setState] = useState<ProcessState>(() => ({
    ...emptyProcess(),
    status: initialStatus,
    taskList: initialTaskList,
  }));
  const [error, setError] = useState(false);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    setState({ ...emptyProcess(), status: initialStatus, taskList: initialTaskList });
    setError(false);
    setLoading(true);
    return observeProcess(
      runId,
      {
        onFrame: frame => setState(current => reduceProcess(current, frame)),
        onRun: run => {
          setLoading(false);
          setState(current => syncProcessWithRun(current, run, false));
        },
        onConnection: fallback => setError(fallback),
        onDenied: () => {
          setState(emptyProcess());
          setError(true);
        },
      },
      false,
    );
  }, [runId, revision, initialTaskList, initialStatus]);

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
