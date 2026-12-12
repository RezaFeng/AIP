import { useEffect, useId, useMemo, useRef, useState } from "react";
import { Alert } from "antd";
import {
  Activity,
  Brain,
  CheckCircle2,
  ChevronDown,
  Circle,
  CircleDashed,
  CircleHelp,
  LoaderCircle,
  MessageSquarePlus,
  MinusCircle,
  XCircle,
} from "lucide-react";
import type { InterruptKind } from "@/lib/api";
import type { ProcessEntry, ProcessState, TaskItemStatus } from "@/lib/ag-ui";
import { elapsedLabel } from "@/lib/chat-format";
import { modelAccessFailures } from "@/lib/model-failures";
import { RunCallRow } from "./RunCalls";
import { MessageContent } from "./MessageContent";
import "@/styles/chat-activity.css";

function LiveReasoningPreview({ text }: { text: string }) {
  const boxRef = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    const el = boxRef.current;
    if (el) el.scrollTop = el.scrollHeight;
  }, [text]);
  return (
    <div className="run-activity-reasoning-live" aria-label="实时思考过程">
      <div className="run-activity-reasoning-live-head">
        <Brain size={13} aria-hidden="true" />
        <span>正在思考…</span>
      </div>
      {text ? (
        <div ref={boxRef} className="run-activity-reasoning-live-body">
          {text}
        </div>
      ) : null}
    </div>
  );
}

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

function renderTimelineEntries(entries: ProcessEntry[], active: boolean, nowMs?: number) {
  return (
    <ol className="run-activity-timeline">
      {entries.map(entry => (
        <li key={entry.id}>
          {entry.kind === "reasoning" ? (
            entry.active && active ? (
              <LiveReasoningPreview text={entry.text} />
            ) : entry.text.trim() ? (
              <details className="run-activity-reasoning">
                <summary>
                  <Brain size={13} aria-hidden="true" />
                  <span>
                    已思考
                    {entry.startedAt && entry.finishedAt && entry.finishedAt >= entry.startedAt
                      ? `（${elapsedLabel(entry.finishedAt - entry.startedAt)}）`
                      : ""}
                    {` · 约 ${entry.text.trim().length} 字 · 查看思考过程`}
                  </span>
                </summary>
                <div className="run-activity-reasoning-body">
                  <MessageContent text={entry.text} />
                </div>
              </details>
            ) : (
              <span className="run-activity-source">模型思考阶段</span>
            )
          ) : entry.kind === "steering" ? (
            <div className="run-activity-steering">
              <MessageSquarePlus size={13} aria-hidden="true" />
              <span className="run-activity-steering-label">已实时补充：</span>
              <span className="run-activity-steering-text">{entry.content}</span>
            </div>
          ) : entry.kind === "text" ? (
            <details className="run-activity-text">
              <summary>中间说明</summary>
              <MessageContent text={entry.text} />
            </details>
          ) : (
            <>
              <RunCallRow
                startedAtMs={entry.call.startedAt}
                nowMs={nowMs}
                call={{
                  call_id: entry.call.toolCallId,
                  kind: entry.call.kind,
                  name: entry.call.name,
                  action_summary: entry.call.actionSummary ?? null,
                  input_preview: entry.call.inputPreview ?? null,
                  input_truncated: entry.call.inputTruncated,
                  output_preview: entry.call.outputPreview ?? null,
                  output_truncated: entry.call.outputTruncated,
                  result_artifact_id: entry.call.resultArtifactId ?? null,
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
  interruptKind = null,
  nowMs,
  onProgress,
  defaultExpanded = false,
  expanded: controlledExpanded,
  onToggle,
}: {
  state: ProcessState;
  active?: boolean;
  interruptKind?: InterruptKind | null;
  nowMs?: number;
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
  const isDelegationWait = state.status === "interrupted" && interruptKind === "delegation";
  const attention =
    (state.status === "interrupted" && !isDelegationWait)
    || state.status === "failed"
    || hasCallAttention
    || Boolean(failedStep);
  const expanded = controlledExpanded ?? choice ?? (defaultExpanded || active || attention);

  const label = state.status === "interrupted"
    ? interruptKind === "delegation"
      ? "等待子代理执行"
      : interruptKind === "user_question"
        ? "等待你的回复"
        : "等待工具审批"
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

  const isSpinningHeader = active && (state.status === "running" || state.status === "queued" || isDelegationWait);
  const HeaderIcon = state.status === "failed"
    ? XCircle
    : isDelegationWait
      ? LoaderCircle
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
          className={isSpinningHeader && (hasTasks || isDelegationWait) ? "run-task-icon-in_progress" : undefined}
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
              <div className="run-task-preplan">{renderTimelineEntries(prePlanEntries, active, nowMs)}</div>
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
                      <div className="run-task-step-body">{renderTimelineEntries(stepEntries, active, nowMs)}</div>
                    )}
                  </li>
                );
              })}
            </ol>
          </>
        ) : (
          <>
            {renderTimelineEntries(entries, active, nowMs)}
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
