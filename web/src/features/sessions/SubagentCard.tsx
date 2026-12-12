import { memo, useState, type MouseEvent } from "react";
import { App, Button, Tag } from "antd";
import { Bot, Brain, ChevronDown, ChevronRight, PanelRightOpen, Square } from "lucide-react";
import { cancelRun, type SubagentRunSummary } from "@/lib/api";
import { processAnswer } from "@/lib/ag-ui";
import { isHumanInterruptWaiting, isTerminalRunState, runFailureMessage, runStateLabel, runStateTone } from "@/lib/run-labels";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunToolResults from "@/components/RunToolResults";
import type { SubagentLiveState } from "./run-stream-store";

export type SubagentCardProps = {
  live?: SubagentLiveState;
  summary?: SubagentRunSummary;
  userTurnCount?: number;
  pendingSyncCount?: number;
  onOpenThread?: (threadId: string) => void;
  onRefreshParent?: () => void;
};

const SubagentCard = memo(function SubagentCard({
  live,
  summary,
  userTurnCount = 0,
  pendingSyncCount = 0,
  onOpenThread,
  onRefreshParent,
}: SubagentCardProps) {
  const { message } = App.useApp();
  const runId = live?.run.id ?? summary?.id ?? "";
  const threadId = live?.run.thread_id ?? summary?.thread_id ?? "";
  const state = live?.run.state ?? summary?.state ?? "queued";
  const executionMode = live?.run.execution_mode ?? summary?.execution_mode ?? "sync";
  const interruptKind = live?.run.interrupt_kind ?? summary?.interrupt_kind ?? null;
  const active = !isTerminalRunState(state);
  const needsAttention = isHumanInterruptWaiting(state, interruptKind);
  const [expanded, setExpanded] = useState(needsAttention);
  const [cancelling, setCancelling] = useState(false);
  const isOpen = expanded || needsAttention;

  const title =
    live?.run.display_name
    || summary?.display_name
    || summary?.agent_name
    || (live?.run.agent_id != null ? `Agent #${live.run.agent_id}` : "临时子代理");
  const failureCode = live?.run.failure_code ?? summary?.failure_code ?? null;
  const answer = live ? processAnswer(live.process) : (summary?.answer || summary?.partial_content || "");
  const summaryReasoning = !live ? (summary?.reasoning_content?.trim() || "") : "";

  async function handleCancel(event: MouseEvent<HTMLElement>) {
    event.stopPropagation();
    if (!runId || cancelling || state === "cancel_requested") return;
    setCancelling(true);
    try {
      await cancelRun(runId);
      onRefreshParent?.();
    } catch (error) {
      message.error(error instanceof Error ? error.message : "取消子代理失败，请重试");
    } finally {
      setCancelling(false);
    }
  }

  function handleOpenWorkspace(event: MouseEvent<HTMLElement>) {
    event.stopPropagation();
    if (threadId) onOpenThread?.(threadId);
  }

  return (
    <div className="sessions-subagent-card" data-subagent-run-id={runId} data-subagent-thread-id={threadId || undefined}>
      <div className="sessions-subagent-header">
        <button
          type="button"
          className="sessions-subagent-toggle"
          aria-expanded={isOpen}
          onClick={() => setExpanded((prev) => !prev)}
        >
          <span className="sessions-subagent-title">
            {isOpen ? <ChevronDown size={15} aria-hidden /> : <ChevronRight size={15} aria-hidden />}
            <Bot size={15} aria-hidden />
            <span title={title}>{title}</span>
          </span>
          <span className="sessions-subagent-meta">
            {executionMode === "background" && active && (
              <Tag color="cyan" style={{ marginInlineEnd: 0 }}>
                后台运行
              </Tag>
            )}
            {pendingSyncCount > 0 ? (
              <Tag color="gold" style={{ marginInlineEnd: 0 }}>
                有 {pendingSyncCount} 轮新更新 · 待主控读取
              </Tag>
            ) : userTurnCount > 0 ? (
              <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                已补充 {userTurnCount} 轮 · 主控已同步
              </Tag>
            ) : null}
            <Tag color={runStateTone(state)} style={{ marginInlineEnd: 0 }}>
              {runStateLabel(state, interruptKind)}
            </Tag>
          </span>
        </button>
        {threadId && onOpenThread && (
          <Button
            type="text"
            size="small"
            className="sessions-subagent-open"
            icon={<PanelRightOpen size={13} aria-hidden />}
            onClick={handleOpenWorkspace}
          >
            过程与对话
          </Button>
        )}
        {active && runId && (
          <Button
            type="text"
            danger
            size="small"
            className="sessions-subagent-cancel"
            loading={cancelling}
            disabled={state === "cancel_requested"}
            aria-label={`停止子代理 ${title}`}
            icon={!cancelling ? <Square size={12} aria-hidden /> : undefined}
            onClick={(event) => void handleCancel(event)}
          >
            {state === "cancel_requested" ? "取消中" : "停止"}
          </Button>
        )}
      </div>
      {isOpen && (
        <div className="sessions-subagent-body">
          {needsAttention && runId && (
            <RunInterruptPanel runId={runId} onRefreshRun={onRefreshParent} />
          )}
          {live && live.process.entries.length > 0 && (
            <RunActivity state={live.process} active={active} interruptKind={interruptKind} defaultExpanded={false} />
          )}
          {summaryReasoning && (
            <details className="run-activity-reasoning">
              <summary>
                <Brain size={13} aria-hidden="true" />
                <span>已思考 · 约 {summaryReasoning.length} 字 · 查看思考过程</span>
              </summary>
              <div className="run-activity-reasoning-body">
                <MessageContent text={summaryReasoning} />
              </div>
            </details>
          )}
          {answer && <MessageContent text={answer} streaming={active} runId={runId} />}
          {failureCode && (
            <div className="sessions-subagent-error">{runFailureMessage(failureCode)}</div>
          )}
          {live && runId ? (
            <RunToolResults
              key={`${runId}:${live.resourceTick}`}
              runId={runId}
              active={active}
              allArtifacts
            />
          ) : summary?.artifacts?.length ? (
            <MessageFiles files={summary.artifacts} generated />
          ) : null}
        </div>
      )}
    </div>
  );
});

export default SubagentCard;
