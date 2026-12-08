import { useEffect, useState } from "react";
import { Alert, Button, Spin, Tag } from "antd";
import { Bot, Square } from "lucide-react";
import { emptyProcess, pickLatestTaskList, processAnswer, type ProcessState } from "@/lib/ag-ui";
import { cancelRun, getRunMessages, resolveWorkspaceRunInterrupt, type RunMessage, type SessionRun } from "@/lib/api";
import { modelAccessFailures } from "@/lib/model-failures";
import { terminalRunStates } from "@/lib/run-diagnostics";
import MessageActions from "@/components/MessageActions";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity, { HistoricalRunActivity } from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunDiagnosticStatus from "@/components/RunDiagnosticStatus";
import RunMetrics from "@/components/RunMetrics";
import RunToolResults from "@/components/RunToolResults";
import StreamingMessage from "@/components/StreamingMessage";

const stateLabels: Record<string, string> = {
  queued: "排队中",
  running: "运行中",
  interrupted: "等待确认",
  cancel_requested: "取消中",
  completed: "已完成",
  failed: "运行失败",
  cancelled: "已取消",
  timed_out: "已超时",
};

const failureLabels: Record<string, string> = {
  interrupt_cancelled: "你已拒绝本次操作或停止确认，本轮运行已取消",
  mcp_session_lost: "MCP 会话已丢失或过期，请核实此前操作结果后再发起新任务。",
  interrupt_expired: "运行确认已过期，请重新发起请求",
  queue_timeout: "排队已超时，请重新发送",
  lease_expired: "执行租约已过期，本轮运行已结束",
  provider_timeout: "模型供应商响应超时，可稍后重试或切换模型",
  model_execution_timeout: "本次模型调用超时，可重试或切换模型",
  execution_timeout: "运行被执行时限保护中断，可重试",
  tool_execution_timeout: "单次工具调用超时，请检查工具配置",
  graph_step_limit_exceeded: "本次执行已达到图步数上限",
  model_output_limit_exceeded: "模型已达到本次输出额度",
  empty_response: "模型未返回可展示的正文，请重新发送或切换模型",
  ...modelAccessFailures,
  model_error: "模型请求失败，请检查模型配置后重试",
  workspace_handoff_unavailable: "前序步骤的交付或访问权限已变化，本步骤无法继续",
  tool_error: "工具执行失败，请展开失败的工具调用查看原因",
  summary_error: "上下文摘要失败",
  checkpoint_mismatch: "会话状态不一致",
  attachment_unavailable: "附件不可用",
  context_window_exceeded: "超出模型上下文窗口",
};

export type WorkspaceRunCardProps = {
  threadId: string;
  runId: string;
  kind: "member" | "model";
  name: string;
  state: string;
  interruptKind?: string | null;
  failureCode?: string | null;
  process?: ProcessState;
  run?: SessionRun;
  resourceRevision?: number;
  denied?: boolean;
  onState: (runId: string, state: string, failureCode?: string | null) => void;
  onApproved?: () => void;
};

export default function WorkspaceRunCard({
  threadId,
  runId,
  kind,
  name,
  state,
  interruptKind,
  failureCode,
  process,
  run,
  resourceRevision = 0,
  denied = false,
  onState,
  onApproved,
}: WorkspaceRunCardProps) {
  const [messages, setMessages] = useState<RunMessage[]>([]);
  const [messagesError, setMessagesError] = useState("");
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const [cancelling, setCancelling] = useState(false);

  const currentState = run && terminalRunStates.has(run.state)
    ? run.state
    : terminalRunStates.has(state)
      ? state
      : run?.state ?? state;
  const resolvedFailure = run?.failure_code ?? failureCode;
  const live = !terminalRunStates.has(currentState);

  useEffect(() => {
    if (denied) {
      setMessages([]);
      setMessagesError("");
      setError("本轮对话不可访问");
      return;
    }
    const controller = new AbortController();
    getRunMessages(runId, controller.signal).then(items => {
      if (!controller.signal.aborted) {
        setMessages(items);
        setMessagesError("");
      }
    }).catch(failure => {
      if (!controller.signal.aborted) {
        setMessagesError(failure instanceof Error ? failure.message : "本轮消息加载失败");
      }
    });
    return () => controller.abort();
  }, [runId, live, resourceRevision, revision, denied]);

  async function stop() {
    setCancelling(true);
    setError("");
    try {
      const next = await cancelRun(runId);
      onState(runId, next.state, next.failure_code);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "取消失败");
    } finally {
      setCancelling(false);
    }
  }

  const userMsg = messages.find(item => item.role === "user");
  const reply = messages.find(item => item.role === "assistant");
  const activeProcess = process
    ? { ...process, taskList: pickLatestTaskList(process.taskList, run?.task_list) }
    : emptyProcess();
  const isDelegationWait =
    currentState === "interrupted" &&
    (interruptKind === "delegation" || activeProcess.interruptReason === "delegation");
  const streamAnswer = process ? processAnswer(process) : "";
  const text = reply?.content || streamAnswer;

  return <>
    <MessageFiles files={userMsg?.attachments ?? []} />
    <div className="session-message session-message-assistant workspace-model-reply" data-stream-run={runId}>
      <div className="session-message-avatar"><Bot size={18} /></div>
      <div className="session-message-main">
        <div className="session-message-meta">
          <strong>{name}</strong>
          <span className="session-message-model">{kind === "model" ? "普通对话" : "成员交付"}</span>
        </div>
        {error && <Alert type="error" showIcon message={error} />}
        {messagesError && (
          <Alert
            type="error"
            showIcon
            message={messagesError}
            action={<Button size="small" onClick={() => setRevision(value => value + 1)}>重试</Button>}
          />
        )}
        {currentState === "queued"
          ? <Spin size="small" aria-label="等待回复" />
          : process
            ? <RunActivity state={activeProcess} active={live} />
            : <HistoricalRunActivity runId={runId} taskList={run?.task_list} />}
        {!live && currentState !== "completed" && (
          <Alert
            className="session-partial-notice"
            type="warning"
            showIcon
            message={`${stateLabels[currentState] || "本轮未完成"} · ${streamAnswer && !reply ? "已保留未完成内容" : "请查看执行详情"}`}
            description={resolvedFailure ? <p>{failureLabels[resolvedFailure] || resolvedFailure}</p> : undefined}
          />
        )}
        {text && <>
          <div className="session-message-content">
            {live ? <StreamingMessage key={runId} runId={runId} text={text} /> : <MessageContent text={text} runId={runId} />}
          </div>
          <MessageActions text={text} />
        </>}
        <MessageFiles files={reply?.artifacts ?? []} generated />
        {run?.context_budget && !reply && <RunToolResults runId={runId} active={live} />}
        {currentState === "interrupted" && !isDelegationWait && (
          <RunInterruptPanel
            runId={runId}
            refreshKey={run?.event_seq}
            onRefreshRun={() => setRevision(value => value + 1)}
            onResume={async (interruptId, decision, decisions, scope, answer) => {
              await resolveWorkspaceRunInterrupt(threadId, runId, {
                interrupt_id: interruptId,
                decision,
                decisions,
                ...(answer ? { answer } : {}),
                ...(kind === "member" && scope ? { scope } : {}),
              });
              onApproved?.();
            }}
          />
        )}
        {run && <RunMetrics run={run} active={live} />}
        <div className="sessions-run-status">
          <Tag color={terminalRunStates.has(currentState) ? currentState === "completed" ? "success" : "error" : "processing"}>
            {isDelegationWait ? "等待成员交付" : (stateLabels[currentState] || currentState)}
          </Tag>
          {run && <RunDiagnosticStatus run={run} />}
          {live && (
            <Button
              size="small"
              icon={<Square size={13} />}
              loading={cancelling}
              disabled={currentState === "cancel_requested"}
              onClick={() => void stop()}
            >
              取消
            </Button>
          )}
        </div>
      </div>
    </div>
  </>;
}
