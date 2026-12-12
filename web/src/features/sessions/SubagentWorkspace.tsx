import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, App as AntApp, Button, Drawer, Empty, Input, Skeleton, Tag, Tooltip } from "antd";
import { Bot, History, Paperclip, Send, Square, X } from "lucide-react";
import { useNavigate } from "react-router-dom";
import {
  cancelRun,
  getSessionSubagentDetail,
  steerRun,
  submitSubagentRunStream,
  uploadChatFile,
  type SessionRun,
  type SubagentThreadDetail,
  type SubagentThreadSummary,
  type UploadedArtifact,
} from "@/lib/api";
import { observeProcess, processAnswer, processFromFrames } from "@/lib/ag-ui";
import { serverTime } from "@/lib/chat-format";
import {
  isHumanInterruptWaiting,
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
import { RunStreamStore, useRunStreamSnapshot, type SubagentLiveState } from "./run-stream-store";

export type SubagentWorkspaceProps = {
  sessionId: string;
  sessionArchived?: boolean;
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

type QueuedMessage = {
  text: string;
  attachments: UploadedArtifact[];
};

type OptimisticTurn = {
  runId: string;
  threadId: string;
  text: string;
  attachments: UploadedArtifact[];
  createdAt: string;
};

function formatTime(value?: string | null): string | null {
  if (!value) return null;
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return null;
  return new Date(ts).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
}

export default function SubagentWorkspace({
  sessionId,
  sessionArchived = false,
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
  const navigate = useNavigate();
  const [detail, setDetail] = useState<SubagentThreadDetail | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [inputValue, setInputValue] = useState("");
  const [attachments, setAttachments] = useState<UploadedArtifact[]>([]);
  const [uploading, setUploading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [pendingByThread, setPendingByThread] = useState<Record<string, QueuedMessage | undefined>>({});
  const [expandedPromptIds, setExpandedPromptIds] = useState<Record<string, boolean>>({});

  const directStoreRef = useRef<RunStreamStore | null>(null);
  if (!directStoreRef.current) {
    directStoreRef.current = new RunStreamStore();
  }
  const directStore = directStoreRef.current;
  const directSnapshot = useRunStreamSnapshot(directStore);
  const [directRun, setDirectRun] = useState<SessionRun | null>(null);
  const [optimisticTurn, setOptimisticTurn] = useState<OptimisticTurn | null>(null);
  const stopDirectRef = useRef<(() => void) | null>(null);
  const attachedRunIdRef = useRef<string | null>(null);
  const bodyRef = useRef<HTMLDivElement | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);

  const effectiveThreadId = selectedThreadId || threads[0]?.thread_id || null;

  const stopDirectStream = useCallback(() => {
    stopDirectRef.current?.();
    stopDirectRef.current = null;
    attachedRunIdRef.current = null;
  }, []);

  useEffect(() => {
    return () => {
      stopDirectRef.current?.();
      stopDirectRef.current = null;
      directStoreRef.current?.dispose();
    };
  }, []);

  // Reset local direct stream state when switching session or thread
  useEffect(() => {
    stopDirectStream();
    directStore.reset(null);
    setDirectRun(null);
    setOptimisticTurn(null);
    setAttachments([]);
    setExpandedPromptIds({});
  }, [sessionId, effectiveThreadId, directStore, stopDirectStream]);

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

  // Refresh detail silently when parent-multiplexed live run state changes
  const liveStateKey = liveForSelected ? `${liveForSelected.run.id}:${liveForSelected.run.state}` : "";
  useEffect(() => {
    if (!open || !effectiveThreadId || !liveStateKey) return;
    void loadDetail(effectiveThreadId, undefined, true);
  }, [open, effectiveThreadId, liveStateKey, loadDetail]);

  // Re-attach live SSE stream when reopening or refreshing mid-direct-subagent-run
  useEffect(() => {
    if (
      !open
      || !effectiveThreadId
      || !detail
      || detail.thread_id !== effectiveThreadId
      || liveForSelected
      || isTerminalRunState(detail.latest_state)
      || directRun?.id === detail.latest_run_id
      || attachedRunIdRef.current === detail.latest_run_id
    ) {
      return;
    }
    const targetRunId = detail.latest_run_id;
    const targetThreadId = effectiveThreadId;
    stopDirectStream();
    attachedRunIdRef.current = targetRunId;
    directStore.reset(targetRunId);
    const nowIso = new Date().toISOString();
    setDirectRun({
      id: targetRunId,
      thread_id: targetThreadId,
      session_id: sessionId,
      agent_id: detail.agent_id,
      run_kind: "subagent",
      state: detail.latest_state,
      interrupt_kind: detail.interrupt_kind ?? null,
      failure_code: null,
      create_time: nowIso,
      update_time: nowIso,
    });
    stopDirectRef.current = observeProcess(targetRunId, {
      onFrame: (frame) => directStore.applyMainFrame(frame),
      onResource: () => directStore.bumpResource(),
      onRun: (run) => {
        const normalized: SessionRun = { ...run, thread_id: run.thread_id ?? targetThreadId };
        setDirectRun(normalized);
        directStore.syncMainRun(normalized, !isTerminalRunState(normalized.state));
        if (isTerminalRunState(normalized.state)) {
          stopDirectStream();
          void loadDetail(targetThreadId, undefined, true).then(() => {
            setDirectRun(null);
            setOptimisticTurn(null);
          });
          onRefreshParent();
        }
      },
    });
  }, [
    open,
    effectiveThreadId,
    detail,
    liveForSelected,
    directRun?.id,
    sessionId,
    directStore,
    stopDirectStream,
    loadDetail,
    onRefreshParent,
  ]);

  const activeSummary = useMemo(
    () => threads.find((item) => item.thread_id === effectiveThreadId) ?? null,
    [threads, effectiveThreadId],
  );

  const directActiveRun = directRun && directRun.thread_id === effectiveThreadId && !isTerminalRunState(directRun.state)
    ? directRun
    : null;

  const activeRunId = directActiveRun?.id
    ?? (liveForSelected && !isTerminalRunState(liveForSelected.run.state)
      ? liveForSelected.run.id
      : detail && !isTerminalRunState(detail.latest_state)
        ? detail.latest_run_id
        : null);

  const activeRunState =
    directActiveRun?.state
    ?? liveForSelected?.run.state
    ?? detail?.latest_state
    ?? activeSummary?.latest_state
    ?? "completed";

  const canSteer = Boolean(activeRunId && activeRunState !== "cancel_requested");
  const isSharedWorkspace = (detail?.workspace_mode ?? activeSummary?.workspace_mode ?? "shared") === "shared";
  const blockedByMain = mainRunActive && isSharedWorkspace;
  const queuedForThread = effectiveThreadId ? pendingByThread[effectiveThreadId] : undefined;

  const dispatchDirectTurn = useCallback(
    async (threadId: string, text: string, files: UploadedArtifact[]) => {
      setSubmitting(true);
      try {
        const stream = await submitSubagentRunStream(sessionId, threadId, {
          content: text,
          artifact_ids: files.map((item) => item.id),
          context_artifact_ids: files.map((item) => item.id),
        });
        stopDirectStream();
        attachedRunIdRef.current = stream.runId;
        directStore.reset(stream.runId);
        const nowIso = new Date().toISOString();
        setDirectRun({
          id: stream.runId,
          thread_id: threadId,
          session_id: sessionId,
          agent_id: detail?.agent_id ?? activeSummary?.agent_id ?? null,
          run_kind: "subagent",
          trigger_source: "user_direct",
          state: "running",
          failure_code: null,
          create_time: nowIso,
          update_time: nowIso,
        });
        setOptimisticTurn({
          runId: stream.runId,
          threadId,
          text,
          attachments: files,
          createdAt: nowIso,
        });
        stopDirectRef.current = observeProcess(
          stream.runId,
          {
            onFrame: (frame) => directStore.applyMainFrame(frame),
            onResource: () => directStore.bumpResource(),
            onRun: (run) => {
              const normalized: SessionRun = { ...run, thread_id: run.thread_id ?? threadId };
              setDirectRun(normalized);
              directStore.syncMainRun(normalized, !isTerminalRunState(normalized.state));
              if (isTerminalRunState(normalized.state)) {
                stopDirectStream();
                void loadDetail(threadId, undefined, true).then(() => {
                  setDirectRun(null);
                  setOptimisticTurn(null);
                });
                onRefreshParent();
              }
            },
          },
          stream,
        );
        requestAnimationFrame(() => {
          if (bodyRef.current) {
            bodyRef.current.scrollTop = bodyRef.current.scrollHeight;
          }
        });
      } catch (failure) {
        message.error(failure instanceof Error ? failure.message : "发送给子代理失败");
      } finally {
        setSubmitting(false);
      }
    },
    [sessionId, detail?.agent_id, activeSummary?.agent_id, directStore, stopDirectStream, loadDetail, onRefreshParent, message],
  );

  // Auto-dispatch queued message as soon as the main run finishes (for shared workspace) and the thread is idle
  useEffect(() => {
    if (!open || !effectiveThreadId || sessionArchived || blockedByMain || canSteer || submitting) return;
    const queued = pendingByThread[effectiveThreadId];
    if (!queued) return;
    setPendingByThread((prev) => {
      const next = { ...prev };
      delete next[effectiveThreadId];
      return next;
    });
    void dispatchDirectTurn(effectiveThreadId, queued.text, queued.attachments);
  }, [open, effectiveThreadId, sessionArchived, blockedByMain, canSteer, submitting, pendingByThread, dispatchDirectTurn]);

  async function handleUploadFile(file: File) {
    setUploading(true);
    try {
      const uploaded = await uploadChatFile(file);
      setAttachments((prev) => [...prev, uploaded]);
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "上传附件失败");
    } finally {
      setUploading(false);
    }
  }

  async function handleSend() {
    const trimmed = inputValue.trim();
    if ((!trimmed && attachments.length === 0) || submitting || sessionArchived || !effectiveThreadId) return;

    if (canSteer && activeRunId) {
      if (!trimmed) {
        message.info("执行中补充信息请输入文字内容");
        return;
      }
      setSubmitting(true);
      try {
        await steerRun(activeRunId, trimmed);
        setInputValue("");
        message.success("已实时补充给执行中的助手");
        void loadDetail(effectiveThreadId, undefined, true);
      } catch (failure) {
        message.error(failure instanceof Error ? failure.message : "发送补充信息失败");
      } finally {
        setSubmitting(false);
      }
      return;
    }

    const contentToSend = trimmed || "请查看我上传的附件并继续处理。";
    const filesToSend = attachments;

    if (blockedByMain) {
      setPendingByThread((prev) => {
        const existing = prev[effectiveThreadId];
        return {
          ...prev,
          [effectiveThreadId]: existing
            ? {
                text: `${existing.text}\n${contentToSend}`,
                attachments: [...existing.attachments, ...filesToSend],
              }
            : { text: contentToSend, attachments: filesToSend },
        };
      });
      setInputValue("");
      setAttachments([]);
      message.info("已加入排队，主控本轮汇总完成后将自动发送");
      return;
    }

    setInputValue("");
    setAttachments([]);
    await dispatchDirectTurn(effectiveThreadId, contentToSend, filesToSend);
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

  const showOptimisticTurn = Boolean(
    optimisticTurn
    && optimisticTurn.threadId === effectiveThreadId
    && !detail?.turns.some((item) => item.run_id === optimisticTurn.runId),
  );

  const composerDisabled = sessionArchived || !effectiveThreadId;
  const sendLabel = canSteer ? "补充发送" : mainRunActive ? "排队发送" : "继续发送";
  const composerPlaceholder = sessionArchived
    ? "当前对话已归档，取消归档后可继续沟通"
    : canSteer
      ? "执行中可随时补充信息或调整要求，Enter 发送…"
      : mainRunActive
        ? "主控助手正在汇总，现在发送会自动排队并在汇总后继续…"
        : "继续和这位助手深入沟通，它会完整记住上面的讨论，Enter 发送…";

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
        <div className="subagent-workspace-header-actions">
          <Button
            type="text"
            size="small"
            icon={<X size={16} />}
            aria-label="关闭子代理面板"
            onClick={onClose}
          />
        </div>
      </header>

      {threads.length > 0 && (
        <div className="subagent-workspace-tabs" role="tablist" aria-label="切换协作成员">
          {threads.map((item) => {
            const selectedTab = item.thread_id === effectiveThreadId;
            const liveItem = Object.values(liveSubagents).find(
              (s) => s.run.thread_id === item.thread_id || s.run.id === item.latest_run_id,
            );
            const tabDirect = directRun?.thread_id === item.thread_id ? directRun : null;
            const tabState = tabDirect?.state ?? liveItem?.run.state ?? item.latest_state;
            const tabInterrupt = tabDirect?.interrupt_kind ?? liveItem?.run.interrupt_kind ?? item.interrupt_kind;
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
              const isDirectForTurn = directRun?.id === turn.run_id;
              const liveTurn = liveSubagents[turn.run_id];
              const turnState = isDirectForTurn ? directRun.state : (liveTurn?.run.state ?? turn.state);
              const turnInterrupt = isDirectForTurn
                ? directRun.interrupt_kind
                : (liveTurn?.run.interrupt_kind ?? turn.interrupt_kind);
              const isTurnActive = !isTerminalRunState(turnState);
              const needsInterrupt = isHumanInterruptWaiting(turnState, turnInterrupt);
              const process = isDirectForTurn
                ? directSnapshot.process
                : liveTurn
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
              const answer = isDirectForTurn
                ? processAnswer(directSnapshot.process) || turn.answer
                : liveTurn
                  ? processAnswer(liveTurn.process) || turn.answer
                  : turn.answer || turn.partial_content || "";
              const timeLabel = formatTime(turn.created_at);
              const isLongDelegation =
                Boolean(turn.input_text)
                && turn.trigger_source !== "user_direct"
                && (turn.input_text.length > 180 || turn.input_text.split("\n").length > 4);
              const promptExpanded = Boolean(expandedPromptIds[turn.run_id]);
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
                      <div
                        className={`subagent-turn-input-text${isLongDelegation && !promptExpanded ? " is-clamped" : ""}`}
                      >
                        {turn.input_text}
                      </div>
                      {isLongDelegation && (
                        <button
                          type="button"
                          className="subagent-turn-input-toggle"
                          onClick={() =>
                            setExpandedPromptIds((prev) => ({
                              ...prev,
                              [turn.run_id]: !prev[turn.run_id],
                            }))
                          }
                        >
                          {promptExpanded ? "收起委派指令" : "展开完整委派指令"}
                        </button>
                      )}
                      {turn.attachments.length > 0 && <MessageFiles files={turn.attachments} />}
                    </div>
                  )}
                  <div className="subagent-turn-output">
                    <div className="subagent-turn-meta">
                      <strong>{detail.agent_name || detail.display_name || "子代理"}</strong>
                      <Tag color={runStateTone(turnState)} style={{ marginInlineEnd: 0 }}>
                        {runStateLabel(turnState, turnInterrupt)}
                      </Tag>
                      <Button
                        type="text"
                        size="small"
                        icon={<History size={13} />}
                        onClick={() => navigate(`/observability/runs/${turn.run_id}`)}
                      >
                        回放
                      </Button>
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
                    <RunActivity state={process} active={isTurnActive} interruptKind={turnInterrupt} defaultExpanded />
                    {answer && (
                      <div className="subagent-turn-answer">
                        <MessageContent text={answer} streaming={isTurnActive} runId={turn.run_id} />
                      </div>
                    )}
                    {turn.failure_code && (
                      <div className="sessions-subagent-error">{runFailureMessage(turn.failure_code)}</div>
                    )}
                    {isDirectForTurn ? (
                      <RunToolResults
                        key={`${turn.run_id}:${directSnapshot.resourceTick}`}
                        runId={turn.run_id}
                        active={isTurnActive}
                        allArtifacts
                      />
                    ) : liveTurn ? (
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

            {showOptimisticTurn && optimisticTurn && directRun && (
              <section key={optimisticTurn.runId} className="subagent-turn">
                <div className="subagent-turn-input">
                  <div className="subagent-turn-meta">
                    <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                      {triggerSourceLabel("user_direct")}
                    </Tag>
                    {formatTime(optimisticTurn.createdAt) && (
                      <time dateTime={optimisticTurn.createdAt}>{formatTime(optimisticTurn.createdAt)}</time>
                    )}
                  </div>
                  <div className="subagent-turn-input-text">{optimisticTurn.text}</div>
                  {optimisticTurn.attachments.length > 0 && (
                    <MessageFiles
                      files={optimisticTurn.attachments.map((item) => ({
                        artifact_id: item.id,
                        filename: item.filename,
                        available: true,
                      }))}
                    />
                  )}
                </div>
                <div className="subagent-turn-output">
                  <div className="subagent-turn-meta">
                    <strong>{detail.agent_name || detail.display_name || "子代理"}</strong>
                    <Tag color={runStateTone(directRun.state)} style={{ marginInlineEnd: 0 }}>
                      {runStateLabel(directRun.state, directRun.interrupt_kind)}
                    </Tag>
                  </div>
                  {isHumanInterruptWaiting(directRun.state, directRun.interrupt_kind) && (
                    <RunInterruptPanel
                      runId={directRun.id}
                      onRefreshRun={() => {
                        onRefreshParent();
                        if (effectiveThreadId) void loadDetail(effectiveThreadId, undefined, true);
                      }}
                    />
                  )}
                  <RunActivity
                    state={directSnapshot.process}
                    active={!isTerminalRunState(directRun.state)}
                    interruptKind={directRun.interrupt_kind}
                    defaultExpanded
                  />
                  {processAnswer(directSnapshot.process) && (
                    <div className="subagent-turn-answer">
                      <MessageContent
                        text={processAnswer(directSnapshot.process)}
                        streaming={!isTerminalRunState(directRun.state)}
                        runId={directRun.id}
                      />
                    </div>
                  )}
                  <RunToolResults
                    key={`${directRun.id}:${directSnapshot.resourceTick}`}
                    runId={directRun.id}
                    active={!isTerminalRunState(directRun.state)}
                    allArtifacts
                  />
                </div>
              </section>
            )}
          </div>
        )}
      </div>

      <footer className="subagent-workspace-composer">
        {queuedForThread && effectiveThreadId && (
          <div className="subagent-workspace-queue" role="status">
            <span className="subagent-workspace-queue-text" title={queuedForThread.text}>
              已排队，待主控本轮汇总完成后自动发送：{queuedForThread.text}
            </span>
            <Button
              type="text"
              size="small"
              onClick={() =>
                setPendingByThread((prev) => {
                  const next = { ...prev };
                  delete next[effectiveThreadId];
                  return next;
                })
              }
            >
              取消
            </Button>
          </div>
        )}

        <div className="subagent-workspace-composer-box">
          {attachments.length > 0 && (
            <div className="sessions-attachments">
              {attachments.map((item) => (
                <Tag
                  key={item.id}
                  closable
                  onClose={() => setAttachments((prev) => prev.filter((a) => a.id !== item.id))}
                >
                  {item.filename}
                </Tag>
              ))}
            </div>
          )}
          <Input.TextArea
            value={inputValue}
            autoSize={{ minRows: 1, maxRows: 4 }}
            disabled={composerDisabled}
            placeholder={composerPlaceholder}
            onChange={(event) => setInputValue(event.target.value)}
            onPressEnter={(event) => {
              if (!event.shiftKey && !event.nativeEvent.isComposing) {
                event.preventDefault();
                void handleSend();
              }
            }}
          />
          <div className="subagent-workspace-composer-bar">
            <div className="subagent-workspace-composer-tools">
              <input
                ref={fileInputRef}
                type="file"
                hidden
                onChange={(event) => {
                  const file = event.target.files?.[0];
                  event.target.value = "";
                  if (file) void handleUploadFile(file);
                }}
              />
              {!canSteer && (
                <Tooltip title="上传附件给当前子代理">
                  <Button
                    type="text"
                    size="small"
                    icon={<Paperclip size={14} />}
                    loading={uploading}
                    disabled={composerDisabled}
                    aria-label="上传附件"
                    onClick={() => fileInputRef.current?.click()}
                  />
                </Tooltip>
              )}
            </div>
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
                disabled={composerDisabled || (!inputValue.trim() && attachments.length === 0)}
                onClick={() => void handleSend()}
              >
                {sendLabel}
              </Button>
            </div>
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
        width="min(620px, 94vw)"
        closable={false}
        styles={{ body: { padding: 0, display: "flex", flexDirection: "column", height: "100%" } }}
      >
        {content}
      </Drawer>
    );
  }

  return <aside className="sessions-subagent-pane" aria-label="子代理协作工作区">{content}</aside>;
}
