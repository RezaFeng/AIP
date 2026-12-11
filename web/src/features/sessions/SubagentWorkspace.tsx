import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, App as AntApp, Button, Drawer, Empty, Input, Skeleton, Tag } from "antd";
import { Bot, Send, Square, X } from "lucide-react";
import {
  cancelRun,
  getSessionSubagentDetail,
  steerRun,
  type SubagentThreadDetail,
  type SubagentThreadSummary,
} from "@/lib/api";
import { processAnswer, processFromFrames } from "@/lib/ag-ui";
import { serverTime } from "@/lib/chat-format";
import {
  isTerminalRunState,
  runFailureMessage,
  runStateLabel,
  runStateTone,
  triggerSourceLabel,
  workspaceModeLabel,
} from "@/lib/run-labels";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunToolResults from "@/components/RunToolResults";
import type { SubagentLiveState } from "./run-stream-store";

export type SubagentWorkspaceProps = {
  sessionId: string;
  open: boolean;
  drawerMode: boolean;
  threads: SubagentThreadSummary[];
  selectedThreadId: string | null;
  liveSubagents: Record<string, SubagentLiveState>;
  mainRunActive: boolean;
  onSelectThread: (threadId: string) => void;
  onClose: () => void;
  onRefreshParent: () => void;
};

function formatTime(value?: string | null): string | null {
  if (!value) return null;
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return null;
  return new Date(ts).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
}

export default function SubagentWorkspace({
  sessionId,
  open,
  drawerMode,
  threads,
  selectedThreadId,
  liveSubagents,
  mainRunActive,
  onSelectThread,
  onClose,
  onRefreshParent,
}: SubagentWorkspaceProps) {
  const { message } = AntApp.useApp();
  const [detail, setDetail] = useState<SubagentThreadDetail | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [inputValue, setInputValue] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const bodyRef = useRef<HTMLDivElement | null>(null);

  const effectiveThreadId = selectedThreadId || threads[0]?.thread_id || null;

  const liveForSelected = useMemo(() => {
    if (!effectiveThreadId) return null;
    const matches = Object.values(liveSubagents).filter(
      (item) => item.run.thread_id === effectiveThreadId || item.run.id === detail?.latest_run_id,
    );
    return matches.length ? matches[matches.length - 1] : null;
  }, [effectiveThreadId, liveSubagents, detail?.latest_run_id]);

  const loadDetail = useCallback(
    async (threadId: string, signal?: AbortSignal, silent = false) => {
      if (!silent) setLoading(true);
      setError("");
      try {
        const data = await getSessionSubagentDetail(sessionId, threadId, signal);
        if (!signal?.aborted) setDetail(data);
      } catch (failure) {
        if (!signal?.aborted) {
          setError(failure instanceof Error ? failure.message : "加载子代理过程失败");
        }
      } finally {
        if (!signal?.aborted && !silent) setLoading(false);
      }
    },
    [sessionId],
  );

  useEffect(() => {
    if (!open || !effectiveThreadId) return;
    const controller = new AbortController();
    void loadDetail(effectiveThreadId, controller.signal);
    return () => controller.abort();
  }, [open, effectiveThreadId, loadDetail]);

  // Refresh detail silently when the live run state changes or finishes
  const liveStateKey = liveForSelected ? `${liveForSelected.run.id}:${liveForSelected.run.state}` : "";
  useEffect(() => {
    if (!open || !effectiveThreadId || !liveStateKey) return;
    void loadDetail(effectiveThreadId, undefined, true);
  }, [open, effectiveThreadId, liveStateKey, loadDetail]);

  const activeSummary = useMemo(
    () => threads.find((item) => item.thread_id === effectiveThreadId) ?? null,
    [threads, effectiveThreadId],
  );

  const activeRunId = liveForSelected && !isTerminalRunState(liveForSelected.run.state)
    ? liveForSelected.run.id
    : detail && !isTerminalRunState(detail.latest_state)
      ? detail.latest_run_id
      : null;

  const activeRunState = liveForSelected?.run.state ?? detail?.latest_state ?? activeSummary?.latest_state ?? "completed";
  const canSteer = Boolean(activeRunId && activeRunState !== "cancel_requested");

  async function handleSend() {
    const trimmed = inputValue.trim();
    if (!trimmed || submitting) return;
    if (!canSteer || !activeRunId) {
      message.info("当前子代理已结束，后续将支持直接续聊");
      return;
    }
    setSubmitting(true);
    try {
      await steerRun(activeRunId, trimmed);
      setInputValue("");
      message.success("已实时补充给执行中的助手");
      if (effectiveThreadId) void loadDetail(effectiveThreadId, undefined, true);
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "发送补充信息失败");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleCancel() {
    if (!activeRunId || cancelling) return;
    setCancelling(true);
    try {
      await cancelRun(activeRunId);
      onRefreshParent();
      if (effectiveThreadId) void loadDetail(effectiveThreadId, undefined, true);
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "停止子代理失败");
    } finally {
      setCancelling(false);
    }
  }

  if (!open) return null;

  const headerTitle =
    detail?.display_name
    || detail?.agent_name
    || activeSummary?.display_name
    || activeSummary?.agent_name
    || "子代理协作";

  const content = (
    <div className="subagent-workspace" aria-label="子代理协作工作区">
      <header className="subagent-workspace-header">
        <div className="subagent-workspace-heading">
          <Bot size={16} aria-hidden />
          <strong title={headerTitle}>{headerTitle}</strong>
          {(detail?.workspace_mode || activeSummary?.workspace_mode) && (
            <Tag style={{ marginInlineEnd: 0 }}>
              {workspaceModeLabel(detail?.workspace_mode ?? activeSummary?.workspace_mode)}
            </Tag>
          )}
        </div>
        <Button
          type="text"
          size="small"
          icon={<X size={16} />}
          aria-label="关闭子代理面板"
          onClick={onClose}
        />
      </header>

      {threads.length > 0 && (
        <div className="subagent-workspace-tabs" role="tablist" aria-label="切换协作成员">
          {threads.map((item) => {
            const selectedTab = item.thread_id === effectiveThreadId;
            const liveItem = Object.values(liveSubagents).find(
              (s) => s.run.thread_id === item.thread_id || s.run.id === item.latest_run_id,
            );
            const tabState = liveItem?.run.state ?? item.latest_state;
            const tabInterrupt = liveItem?.run.interrupt_kind ?? item.interrupt_kind;
            const needsAttn = tabState === "interrupted" && tabInterrupt !== "delegation";
            const label = item.display_name || item.agent_name || "临时子代理";
            return (
              <button
                key={item.thread_id}
                type="button"
                role="tab"
                aria-selected={selectedTab}
                className={`subagent-workspace-tab${selectedTab ? " is-active" : ""}${needsAttn ? " has-attention" : ""}`}
                onClick={() => onSelectThread(item.thread_id)}
              >
                <span className="subagent-workspace-tab-name" title={label}>{label}</span>
                <Tag color={runStateTone(tabState)} style={{ marginInlineEnd: 0 }}>
                  {runStateLabel(tabState, tabInterrupt)}
                </Tag>
              </button>
            );
          })}
        </div>
      )}

      <div className="subagent-workspace-body" ref={bodyRef}>
        {error && (
          <Alert type="error" showIcon message={error} style={{ marginBottom: 12 }} />
        )}
        {loading && !detail ? (
          <Skeleton active paragraph={{ rows: 6 }} />
        ) : !effectiveThreadId || !detail ? (
          <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无子代理协作记录" />
        ) : (
          <div className="subagent-workspace-turns">
            {detail.turns.map((turn) => {
              const liveTurn = liveSubagents[turn.run_id];
              const turnState = liveTurn?.run.state ?? turn.state;
              const turnInterrupt = liveTurn?.run.interrupt_kind ?? turn.interrupt_kind;
              const isTurnActive = !isTerminalRunState(turnState);
              const needsInterrupt = turnState === "interrupted" && turnInterrupt !== "delegation";
              const process = liveTurn
                ? liveTurn.process
                : processFromFrames(
                    turn.frames,
                    {
                      state: turn.state,
                      failure_code: turn.failure_code,
                      task_list: turn.task_list ?? undefined,
                    },
                    isTurnActive,
                  );
              const answer = liveTurn
                ? processAnswer(liveTurn.process) || turn.answer
                : turn.answer || turn.partial_content || "";
              const timeLabel = formatTime(turn.created_at);
              return (
                <section key={turn.run_id} className="subagent-turn">
                  {turn.input_text && (
                    <div className="subagent-turn-input">
                      <div className="subagent-turn-meta">
                        <Tag color={turn.trigger_source === "user_direct" ? "blue" : "default"} style={{ marginInlineEnd: 0 }}>
                          {triggerSourceLabel(turn.trigger_source)}
                        </Tag>
                        {timeLabel && <time dateTime={turn.created_at}>{timeLabel}</time>}
                      </div>
                      <div className="subagent-turn-input-text">{turn.input_text}</div>
                      {turn.attachments.length > 0 && <MessageFiles files={turn.attachments} />}
                    </div>
                  )}
                  <div className="subagent-turn-output">
                    <div className="subagent-turn-meta">
                      <strong>{detail.agent_name || detail.display_name || "子代理"}</strong>
                      <Tag color={runStateTone(turnState)} style={{ marginInlineEnd: 0 }}>
                        {runStateLabel(turnState, turnInterrupt)}
                      </Tag>
                    </div>
                    {needsInterrupt && (
                      <RunInterruptPanel
                        runId={turn.run_id}
                        onRefreshRun={() => {
                          onRefreshParent();
                          if (effectiveThreadId) void loadDetail(effectiveThreadId, undefined, true);
                        }}
                      />
                    )}
                    <RunActivity state={process} active={isTurnActive} defaultExpanded />
                    {answer && (
                      <div className="subagent-turn-answer">
                        <MessageContent text={answer} streaming={isTurnActive} runId={turn.run_id} />
                      </div>
                    )}
                    {turn.failure_code && (
                      <div className="sessions-subagent-error">{runFailureMessage(turn.failure_code)}</div>
                    )}
                    {liveTurn ? (
                      <RunToolResults
                        key={`${turn.run_id}:${liveTurn.resourceTick}`}
                        runId={turn.run_id}
                        active={isTurnActive}
                        allArtifacts
                      />
                    ) : turn.artifacts.length > 0 ? (
                      <MessageFiles files={turn.artifacts} generated />
                    ) : null}
                  </div>
                </section>
              );
            })}
          </div>
        )}
      </div>

      <footer className="subagent-workspace-composer">
        <div className="subagent-workspace-composer-box">
          <Input.TextArea
            value={inputValue}
            autoSize={{ minRows: 1, maxRows: 4 }}
            disabled={!canSteer}
            placeholder={
              canSteer
                ? "执行中可随时补充信息或调整要求，Enter 发送…"
                : mainRunActive
                  ? "主控助手正在汇总，本轮结束后可继续沟通"
                  : "当前子代理已完成"
            }
            onChange={(event) => setInputValue(event.target.value)}
            onPressEnter={(event) => {
              if (!event.shiftKey && !event.nativeEvent.isComposing) {
                event.preventDefault();
                void handleSend();
              }
            }}
          />
          <div className="subagent-workspace-composer-actions">
            {canSteer && (
              <Button
                danger
                size="small"
                icon={<Square size={12} />}
                loading={cancelling}
                onClick={() => void handleCancel()}
              >
                停止
              </Button>
            )}
            <Button
              type="primary"
              size="small"
              icon={<Send size={13} />}
              loading={submitting}
              disabled={!canSteer || !inputValue.trim()}
              onClick={() => void handleSend()}
            >
              补充发送
            </Button>
          </div>
        </div>
      </footer>
    </div>
  );

  if (drawerMode) {
    return (
      <Drawer
        open={open}
        onClose={onClose}
        placement="right"
        width="min(560px, 96vw)"
        closable={false}
        styles={{ body: { padding: 0, display: "flex", flexDirection: "column", height: "100%" } }}
      >
        {content}
      </Drawer>
    );
  }

  return <aside className="sessions-subagent-pane" aria-label="子代理协作工作区">{content}</aside>;
}
