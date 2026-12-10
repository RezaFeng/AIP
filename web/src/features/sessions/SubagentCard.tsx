import { memo, useState } from "react";
import { Tag } from "antd";
import { Bot, ChevronDown, ChevronRight } from "lucide-react";
import { Link } from "react-router-dom";
import type { SubagentRunSummary } from "@/lib/api";
import { processAnswer } from "@/lib/ag-ui";
import { elapsedLabel } from "@/lib/chat-format";
import { isTerminalRunState, runFailureMessage, runStateLabel, runStateTone } from "@/lib/run-labels";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunToolResults from "@/components/RunToolResults";
import { runHref } from "@/features/runs/run-view";
import type { SubagentLiveState } from "./run-stream-store";

export type SubagentCardProps = {
  live?: SubagentLiveState;
  summary?: SubagentRunSummary;
  onRefreshParent?: () => void;
};

const SubagentCard = memo(function SubagentCard({ live, summary, onRefreshParent }: SubagentCardProps) {
  const runId = live?.run.id ?? summary?.id ?? "";
  const state = live?.run.state ?? summary?.state ?? "queued";
  const interruptKind = live?.run.interrupt_kind ?? summary?.interrupt_kind ?? null;
  const active = !isTerminalRunState(state);
  const needsAttention = state === "interrupted" && interruptKind !== "delegation";
  const [expanded, setExpanded] = useState(needsAttention);
  const isOpen = expanded || needsAttention;

  const title =
    live?.run.display_name
    || summary?.display_name
    || summary?.agent_name
    || (live?.run.agent_id != null ? `Agent #${live.run.agent_id}` : "临时子代理");
  const failureCode = live?.run.failure_code ?? summary?.failure_code ?? null;
  const answer = live ? processAnswer(live.process) : (summary?.answer ?? "");
  const elapsed = summary?.metrics?.elapsed_ms ?? null;
  const tokens = live?.run.reported_total_tokens ?? summary?.metrics?.total_tokens ?? null;

  return (
    <div className="sessions-subagent-card" data-subagent-run-id={runId}>
      <button
        type="button"
        className="sessions-subagent-header"
        aria-expanded={isOpen}
        onClick={() => setExpanded((prev) => !prev)}
      >
        <span className="sessions-subagent-title">
          {isOpen ? <ChevronDown size={15} aria-hidden /> : <ChevronRight size={15} aria-hidden />}
          <Bot size={15} aria-hidden />
          <span title={title}>{title}</span>
        </span>
        <span className="sessions-subagent-meta">
          {elapsed != null && <span>{elapsedLabel(elapsed)}</span>}
          {tokens != null && tokens > 0 && <span>{tokens.toLocaleString("zh-CN")} tok</span>}
          <Tag color={runStateTone(state)} style={{ marginInlineEnd: 0 }}>
            {runStateLabel(state, interruptKind)}
          </Tag>
        </span>
      </button>
      {isOpen && (
        <div className="sessions-subagent-body">
          {needsAttention && runId && (
            <RunInterruptPanel runId={runId} onRefreshRun={onRefreshParent} />
          )}
          {live && live.process.entries.length > 0 && (
            <RunActivity state={live.process} active={active} defaultExpanded={false} />
          )}
          {answer && <MessageContent text={answer} streaming={active} runId={runId} />}
          {failureCode && (
            <div className="run-inspector-error">{runFailureMessage(failureCode)}</div>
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
          {runId && (
            <Link className="session-trace-link" to={runHref(runId)}>
              查看子代理执行追踪
            </Link>
          )}
        </div>
      )}
    </div>
  );
});

export default SubagentCard;
