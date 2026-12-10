import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, Button, Drawer, Empty, Input, Modal, Select, Skeleton, Space, Tag, Tooltip, message } from "antd";
import { Bot, GitBranch, History, Menu, PanelRight, Sparkles } from "lucide-react";
import { Link, useNavigate, useParams, useSearchParams } from "react-router-dom";
import type { Message, RunAgentInput } from "@ag-ui/core";
import {
  ApiError,
  cancelRun,
  checkSessionAttachments,
  createSession,
  createSessionBranch,
  deleteSession,
  getAgUiThread,
  getRun,
  getRunChildren,
  getSession,
  listChatAgents,
  listSessionModels,
  listSessionRuns,
  listSessions,
  listSkills,
  openAgUiRun,
  updateSession,
  uploadChatFile,
  type AgentSession,
  type AgUiThread,
  type AskUserAnswer,
  type ChatAgentOption,
  type InterruptActionDecision,
  type InterruptDecision,
  type SessionApprovalScope,
  type SessionModelOption,
  type SessionRun,
  type Skill,
} from "@/lib/api";
import { observeProcess, processAnswer } from "@/lib/ag-ui";
import { isTerminalRunState, runFailureMessage, runStateLabel } from "@/lib/run-labels";
import { MessageContent } from "@/components/MessageContent";
import RunActivity, { HistoricalRunActivity } from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunMetrics from "@/components/RunMetrics";
import RunToolResults from "@/components/RunToolResults";
import { useMediaMatch } from "@/hooks/useMediaMatch";
import { usePageLocation } from "@/layout/page-location";
import { runHref, sessionHistoryHref } from "@/features/runs/run-view";
import ChatComposer, { type ComposerAttachment } from "./ChatComposer";
import ConversationRail from "./ConversationRail";
import RunInspector from "./RunInspector";
import { RunStreamStore, useRunStreamSnapshot } from "./run-stream-store";
import SessionApprovalPolicy from "./SessionApprovalPolicy";
import SessionMetrics from "./SessionMetrics";
import SubagentCard from "./SubagentCard";
import "@/styles/sessions.css";

const CONTEXT_MEDIA_TYPES = new Set([
  "text/plain",
  "text/markdown",
  "text/csv",
  "application/json",
  "image/png",
  "image/jpeg",
]);

function makeClientId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function messageText(msg: Message): string {
  if (typeof msg.content === "string") return msg.content;
  if (Array.isArray(msg.content)) {
    return msg.content
      .map((part) => (typeof part === "object" && part !== null && "text" in part ? String(part.text ?? "") : ""))
      .join("");
  }
  return "";
}

export default function Sessions() {
  const { sessionId: routeSessionId } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();
  const compact = useMediaMatch("(width < 960px)");

  const [agents, setAgents] = useState<ChatAgentOption[]>([]);
  const [skills, setSkills] = useState<Skill[]>([]);
  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [sessionTotal, setSessionTotal] = useState(0);
  const [sessionPage, setSessionPage] = useState(1);
  const [archived, setArchived] = useState(false);
  const [searchText, setSearchText] = useState("");
  const [loadingList, setLoadingList] = useState(false);
  const [creating, setCreating] = useState(false);

  const [selected, setSelected] = useState<AgentSession | null>(null);
  const [loadingSession, setLoadingSession] = useState(false);
  const [thread, setThread] = useState<AgUiThread | null>(null);
  const [models, setModels] = useState<SessionModelOption[]>([]);
  const [latestRun, setLatestRun] = useState<SessionRun | null>(null);
  const [error, setError] = useState("");

  const [inputValue, setInputValue] = useState("");
  const [attachments, setAttachments] = useState<ComposerAttachment[]>([]);
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [requireMcpApproval, setRequireMcpApproval] = useState(false);
  const [sending, setSending] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [switchingModel, setSwitchingModel] = useState(false);
  const [metricsTick, setMetricsTick] = useState(0);

  const [railOpen, setRailOpen] = useState(false);
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [renameTarget, setRenameTarget] = useState<AgentSession | null>(null);
  const [renameValue, setRenameValue] = useState("");

  const streamStoreRef = useRef<RunStreamStore | null>(null);
  if (streamStoreRef.current === null) {
    streamStoreRef.current = new RunStreamStore();
  }
  const streamStore = streamStoreRef.current;
  const streamSnapshot = useRunStreamSnapshot(streamStore);

  const stopStreamRef = useRef<(() => void) | null>(null);
  const bottomRef = useRef<HTMLDivElement | null>(null);
  const handledAgentParamRef = useRef<string | null>(null);

  usePageLocation({ title: selected?.title || "对话" });

  useEffect(() => {
    return () => {
      stopStreamRef.current?.();
      streamStore.dispose();
    };
  }, [streamStore]);

  // Load chat agents & visible skills once
  useEffect(() => {
    const controller = new AbortController();
    listChatAgents(controller.signal)
      .then((rows) => setAgents(rows))
      .catch(() => undefined);
    listSkills({ limit: 100 })
      .then((rows) => {
        if (!controller.signal.aborted) setSkills(rows);
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, []);

  const refreshList = useCallback(
    async (page = sessionPage, isArchived = archived, query = searchText) => {
      setLoadingList(true);
      try {
        const res = await listSessions({ page, pageSize: 20, archived: isArchived, search: query });
        setSessions(res.items);
        setSessionTotal(res.total);
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "加载对话列表失败");
      } finally {
        setLoadingList(false);
      }
    },
    [sessionPage, archived, searchText],
  );

  useEffect(() => {
    void refreshList(sessionPage, archived, searchText);
  }, [refreshList, sessionPage, archived, searchText]);

  const handleCreateSession = useCallback(
    async (agentId: number | null) => {
      if (creating) return;
      setCreating(true);
      setError("");
      try {
        const created = await createSession({
          agent_id: agentId,
          title: agentId != null ? undefined : "新对话",
        });
        setArchived(false);
        setSessionPage(1);
        setRailOpen(false);
        navigate(`/chat/${encodeURIComponent(created.id)}`, { replace: false });
        void refreshList(1, false, searchText);
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "创建对话失败");
      } finally {
        setCreating(false);
      }
    },
    [creating, navigate, refreshList, searchText],
  );

  // Handle ?agent=<id> entry point from Agent Studio / Agent Cards
  useEffect(() => {
    const agentParam = searchParams.get("agent");
    if (!agentParam || routeSessionId) return;
    if (handledAgentParamRef.current === agentParam) return;
    const parsedId = Number(agentParam);
    if (!Number.isSafeInteger(parsedId) || parsedId <= 0) return;
    handledAgentParamRef.current = agentParam;
    const nextParams = new URLSearchParams(searchParams);
    nextParams.delete("agent");
    setSearchParams(nextParams, { replace: true });
    void handleCreateSession(parsedId);
  }, [searchParams, routeSessionId, setSearchParams, handleCreateSession]);

  const loadSessionContext = useCallback(
    async (sessionId: string, signal?: AbortSignal) => {
      const [sessionData, threadData, modelOptions, runsPage] = await Promise.all([
        getSession(sessionId, signal),
        getAgUiThread(sessionId, signal),
        listSessionModels(sessionId, signal).catch(() => []),
        listSessionRuns(sessionId, 1, signal).catch(() => ({ items: [], total: 0, page: 1, page_size: 20 })),
      ]);
      if (signal?.aborted) return null;
      setSelected(sessionData);
      setThread(threadData);
      setModels(modelOptions);
      const newest = runsPage.items[0] ?? null;
      setLatestRun(newest);
      setSessions((prev) =>
        prev.map((item) => (item.id === sessionData.id ? sessionData : item)),
      );
      return { sessionData, threadData, newest };
    },
    [],
  );

  const attachStream = useCallback(
    (runId: string, sessionId: string, initialStream?: Awaited<ReturnType<typeof openAgUiRun>>) => {
      stopStreamRef.current?.();
      streamStore.reset(runId);

      // Hydrate any already-spawned subagents for this run
      void getRunChildren(runId)
        .then((children) => {
          for (const child of children) {
            streamStore.applySubagentState(child);
          }
        })
        .catch(() => undefined);

      stopStreamRef.current = observeProcess(
        runId,
        {
          onFrame: (frame, replay) => {
            streamStore.applyMainFrame(frame, replay);
            if (frame.event.type === "RUN_FINISHED" || frame.event.type === "RUN_ERROR") {
              setMetricsTick((v) => v + 1);
              void getRun(runId)
                .then((updated) => {
                  setLatestRun(updated);
                  streamStore.syncMainRun(updated, !isTerminalRunState(updated.state));
                  if (isTerminalRunState(updated.state)) {
                    void loadSessionContext(sessionId);
                  }
                })
                .catch(() => undefined);
            }
          },
          onRun: (run) => {
            setLatestRun(run);
            streamStore.syncMainRun(run, !isTerminalRunState(run.state));
            if (isTerminalRunState(run.state)) {
              setMetricsTick((v) => v + 1);
              void loadSessionContext(sessionId);
            }
          },
          onConnection: (fallback) => streamStore.setConnectionFallback(fallback),
          onResource: () => streamStore.bumpResource(),
          onSubagentState: (childRun) => streamStore.applySubagentState(childRun),
          onSubagentFrame: (childRunId, frame) => streamStore.applySubagentFrame(childRunId, frame),
          onSubagentResource: (childRunId) => streamStore.bumpSubagentResource(childRunId),
          shouldSubscribe: (snapshot) => !isTerminalRunState(snapshot.run.state),
        },
        true,
        false,
        initialStream,
      );
    },
    [streamStore, loadSessionContext],
  );

  // Load selected session when URL changes
  useEffect(() => {
    stopStreamRef.current?.();
    stopStreamRef.current = null;
    streamStore.reset(null);
    setError("");
    if (!routeSessionId) {
      setSelected(null);
      setThread(null);
      setModels([]);
      setLatestRun(null);
      return;
    }
    const controller = new AbortController();
    setLoadingSession(true);
    loadSessionContext(routeSessionId, controller.signal)
      .then((loaded) => {
        if (!loaded || controller.signal.aborted) return;
        if (loaded.newest && !isTerminalRunState(loaded.newest.state)) {
          attachStream(loaded.newest.id, routeSessionId);
        }
      })
      .catch((failure) => {
        if (!controller.signal.aborted) {
          setError(failure instanceof Error ? failure.message : "加载对话失败");
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoadingSession(false);
      });
    return () => {
      controller.abort();
      stopStreamRef.current?.();
      stopStreamRef.current = null;
    };
  }, [routeSessionId, loadSessionContext, attachStream, streamStore]);

  const activeRun = latestRun && !isTerminalRunState(latestRun.state) ? latestRun : null;
  const isWaitingHumanInterrupt =
    activeRun?.state === "interrupted" && activeRun.interrupt_kind !== "delegation";

  const handleSend = useCallback(async () => {
    const trimmed = inputValue.trim();
    if (!trimmed || sending || activeRun) return;
    setSending(true);
    setError("");
    try {
      let currentSession = selected;
      let currentVersion = thread?.version ?? selected?.version ?? 1;
      let currentMessages = thread?.messages ?? [];

      if (!currentSession) {
        currentSession = await createSession({ title: trimmed.slice(0, 40) });
        currentVersion = currentSession.version;
        currentMessages = [];
        setSelected(currentSession);
        navigate(`/chat/${encodeURIComponent(currentSession.id)}`, { replace: true });
        void refreshList(1, false, searchText);
      }

      const artifactIds = attachments.map((item) => item.id);
      const contextArtifactIds = attachments.filter((item) => item.includedInContext).map((item) => item.id);
      if (artifactIds.length > 0) {
        await checkSessionAttachments(currentSession.id, {
          artifact_ids: artifactIds,
          context_artifact_ids: contextArtifactIds,
        });
      }

      const userMessageId = makeClientId();
      const protocolRunId = makeClientId();
      const userMessage: Message = { id: userMessageId, role: "user", content: trimmed };

      const payload: RunAgentInput = {
        threadId: currentSession.id,
        runId: protocolRunId,
        messages: [...currentMessages, userMessage],
        tools: [],
        context: [],
        state: {},
        forwardedProps: {
          expected_session_version: currentVersion,
          ...(currentSession.model_id != null ? { model_id: currentSession.model_id } : {}),
          ...(artifactIds.length ? { artifact_ids: artifactIds, context_artifact_ids: contextArtifactIds } : {}),
          ...(selectedSkillIds.length ? { skill_ids: selectedSkillIds } : {}),
          ...(requireMcpApproval ? { require_mcp_approval: true } : {}),
        },
      };

      const stream = await openAgUiRun(payload);
      setInputValue("");
      setAttachments([]);
      setThread((prev) => ({
        threadId: currentSession!.id,
        version: (prev?.version ?? currentVersion) + 1,
        messages: [...(prev?.messages ?? currentMessages), userMessage],
        approvalPolicy: prev?.approvalPolicy,
        messageDetails: prev?.messageDetails ?? {},
      }));
      setLatestRun({
        id: stream.runId,
        session_id: currentSession.id,
        agent_id: currentSession.agent_id,
        model_id: currentSession.model_id,
        state: "queued",
        failure_code: null,
        create_time: new Date().toISOString(),
        update_time: new Date().toISOString(),
      });
      attachStream(stream.runId, currentSession.id, stream);
      setMetricsTick((v) => v + 1);
      window.setTimeout(() => bottomRef.current?.scrollIntoView({ behavior: "smooth" }), 50);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "发送消息失败");
      if (failure instanceof ApiError && failure.status === 409 && selected) {
        void loadSessionContext(selected.id);
      }
    } finally {
      setSending(false);
    }
  }, [
    inputValue,
    sending,
    activeRun,
    selected,
    thread,
    attachments,
    selectedSkillIds,
    requireMcpApproval,
    navigate,
    refreshList,
    searchText,
    attachStream,
    loadSessionContext,
  ]);

  const handleResumeMainInterrupt = useCallback(
    async (
      interruptId: string,
      decision: InterruptDecision,
      decisions?: InterruptActionDecision[],
      scope: SessionApprovalScope = "once",
      answer?: AskUserAnswer,
    ) => {
      if (!selected || !thread) return;
      const protocolRunId = makeClientId();
      const input = {
        threadId: selected.id,
        runId: protocolRunId,
        messages: thread.messages,
        tools: [],
        context: [],
        state: {},
        resume: [
          {
            interruptId,
            status: decision === "reject" ? "cancelled" : "resolved",
            payload: {
              decision,
              ...(decisions ? { decisions } : {}),
              ...(answer ? { answer } : {}),
              scope,
            },
          },
        ],
      } as unknown as RunAgentInput;
      const stream = await openAgUiRun(input);
      attachStream(stream.runId, selected.id, stream);
      setMetricsTick((v) => v + 1);
    },
    [selected, thread, attachStream],
  );

  const handleCancel = useCallback(async () => {
    if (!activeRun || cancelling) return;
    setCancelling(true);
    try {
      const updated = await cancelRun(activeRun.id);
      setLatestRun(updated);
      streamStore.syncMainRun(updated, !isTerminalRunState(updated.state));
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "停止运行失败");
    } finally {
      setCancelling(false);
    }
  }, [activeRun, cancelling, streamStore]);

  const handleUploadFile = useCallback(async (file: File) => {
    setUploading(true);
    setError("");
    try {
      const uploaded = await uploadChatFile(file);
      const supportsContext = CONTEXT_MEDIA_TYPES.has(uploaded.media_type);
      setAttachments((prev) => [
        ...prev,
        { ...uploaded, supportsContext, includedInContext: supportsContext },
      ]);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "上传文件失败");
    } finally {
      setUploading(false);
    }
  }, []);

  const handleModelChange = useCallback(
    async (modelId: number) => {
      if (!selected || switchingModel) return;
      setSwitchingModel(true);
      try {
        const updated = await updateSession(selected, { model_id: modelId });
        setSelected(updated);
        setSessions((prev) => prev.map((item) => (item.id === updated.id ? updated : item)));
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "切换模型失败");
      } finally {
        setSwitchingModel(false);
      }
    },
    [selected, switchingModel],
  );

  const handleBranch = useCallback(
    async (runId: string) => {
      if (!selected) return;
      try {
        const branched = await createSessionBranch(selected.id, runId, makeClientId());
        void message.success("已创建分支对话");
        navigate(`/chat/${encodeURIComponent(branched.id)}`);
        void refreshList(1, false, searchText);
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "创建分支失败");
      }
    },
    [selected, navigate, refreshList, searchText],
  );

  const handleConfirmRename = useCallback(async () => {
    if (!renameTarget || !renameValue.trim()) return;
    try {
      const updated = await updateSession(renameTarget, { title: renameValue.trim() });
      setRenameTarget(null);
      if (selected?.id === updated.id) setSelected(updated);
      setSessions((prev) => prev.map((item) => (item.id === updated.id ? updated : item)));
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "重命名失败");
    }
  }, [renameTarget, renameValue, selected]);

  const handleToggleArchive = useCallback(
    async (item: AgentSession) => {
      try {
        const updated = await updateSession(item, { archived: !item.archived });
        if (selected?.id === updated.id) setSelected(updated);
        void refreshList();
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "更新归档状态失败");
      }
    },
    [selected, refreshList],
  );

  const handleDeleteSession = useCallback(
    (item: AgentSession) => {
      Modal.confirm({
        title: "删除对话",
        content: `确认删除「${item.title}」？删除后不可恢复。`,
        okText: "删除",
        okButtonProps: { danger: true },
        cancelText: "取消",
        onOk: async () => {
          await deleteSession(item.id);
          if (selected?.id === item.id) {
            navigate("/chat", { replace: true });
          }
          void refreshList();
        },
      });
    },
    [selected, navigate, refreshList],
  );

  const liveAnswer = useMemo(() => processAnswer(streamSnapshot.process), [streamSnapshot.process]);

  const railNode = (
    <ConversationRail
      sessions={sessions}
      total={sessionTotal}
      page={sessionPage}
      pageSize={20}
      loading={loadingList}
      archived={archived}
      search={searchText}
      activeSessionId={selected?.id}
      agents={agents}
      creating={creating}
      onSearchChange={(val) => {
        setSearchText(val);
        setSessionPage(1);
      }}
      onArchivedChange={(val) => {
        setArchived(val);
        setSessionPage(1);
      }}
      onPageChange={setSessionPage}
      onSelectSession={(item) => {
        setRailOpen(false);
        navigate(`/chat/${encodeURIComponent(item.id)}`);
      }}
      onCreateGeneral={() => void handleCreateSession(null)}
      onCreateWithAgent={(agentId) => void handleCreateSession(agentId)}
      onRenameSession={(item) => {
        setRenameTarget(item);
        setRenameValue(item.title);
      }}
      onToggleArchive={(item) => void handleToggleArchive(item)}
      onDeleteSession={handleDeleteSession}
    />
  );

  const selectableAgents = useMemo(() => agents.filter((item) => item.enabled), [agents]);

  return (
    <div className="sessions-shell">
      {!compact && <aside className="sessions-rail">{railNode}</aside>}
      {compact && (
        <Drawer title="对话列表" placement="left" open={railOpen} onClose={() => setRailOpen(false)} width={300}>
          {railNode}
        </Drawer>
      )}

      <main className="sessions-main">
        <header className="sessions-current-header">
          {compact && (
            <Button type="text" icon={<Menu size={18} />} aria-label="打开对话列表" onClick={() => setRailOpen(true)} />
          )}
          <div style={{ display: "flex", alignItems: "center", gap: 8, minWidth: 0, flex: 1 }}>
            <strong title={selected?.title || "新对话"}>{selected?.title || "统一对话"}</strong>
            {selected && (
              selected.agent_id != null ? (
                <Tag icon={<Bot size={12} />}>{selected.agent_name || `Agent #${selected.agent_id}`}</Tag>
              ) : (
                <Tag icon={<Sparkles size={12} />}>通用对话 · 支持多 Agent 委派</Tag>
              )
            )}
            {selected?.archived && <Tag color="default">已归档</Tag>}
          </div>
          <Space size={8} wrap>
            {selected && models.length > 0 && (
              <Select
                size="small"
                value={selected.model_id ?? undefined}
                loading={switchingModel}
                disabled={Boolean(activeRun) || selected.archived}
                style={{ minWidth: 180 }}
                placeholder="选择模型"
                options={models.map((item) => ({
                  value: item.id,
                  label: `${item.display_name} (${item.provider_name})`,
                  disabled: !item.selectable,
                }))}
                onChange={(val) => void handleModelChange(val)}
              />
            )}
            {selected && (
              <Tooltip title="查看此对话的执行历史">
                <Link
                  className="sessions-history-link"
                  to={sessionHistoryHref(selected.id, selected.archived)}
                  aria-label="查看执行历史"
                >
                  <History size={16} />
                </Link>
              </Tooltip>
            )}
            {selected && (
              <Tooltip title="展开本轮执行详情">
                <Button
                  type="text"
                  icon={<PanelRight size={17} />}
                  aria-label="展开本轮执行详情"
                  onClick={() => setInspectorOpen(true)}
                />
              </Tooltip>
            )}
          </Space>
        </header>

        {selected && (
          <div style={{ paddingInline: 16 }}>
            <SessionMetrics sessionId={selected.id} refreshKey={metricsTick} active={Boolean(activeRun)} />
            {selected.agent_id != null && (
              <SessionApprovalPolicy sessionId={selected.id} revision={`${selected.version}:${metricsTick}`} />
            )}
          </div>
        )}

        {error && (
          <div style={{ padding: "8px 16px 0" }}>
            <Alert type="error" showIcon closable message={error} onClose={() => setError("")} />
          </div>
        )}

        {streamSnapshot.connectionFallback && activeRun && (
          <div style={{ padding: "8px 16px 0" }}>
            <Alert type="warning" showIcon message="实时事件流暂时中断，正在自动重连并同步最新状态…" />
          </div>
        )}

        <div className="sessions-history" aria-label="消息记录">
          {loadingSession ? (
            <Skeleton active paragraph={{ rows: 6 }} />
          ) : !selected ? (
            <div style={{ paddingBlock: 48, textAlign: "center" }}>
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description="直接输入问题即可开启通用对话（自动按需委派专职 Agent 或临时子代理），或选择一位专职 Agent 开始对话"
              />
              {selectableAgents.length > 0 && (
                <Space wrap style={{ marginTop: 16, justifyContent: "center" }}>
                  {selectableAgents.slice(0, 6).map((agent) => (
                    <Button
                      key={agent.id}
                      icon={<Bot size={14} />}
                      disabled={!agent.selectable || creating}
                      onClick={() => void handleCreateSession(agent.id)}
                    >
                      {agent.name}
                    </Button>
                  ))}
                </Space>
              )}
            </div>
          ) : (
            <>
              {(thread?.messages ?? []).map((msg) => {
                const detail = msg.id ? thread?.messageDetails?.[msg.id] : undefined;
                const text = messageText(msg);
                const subagents = detail?.subagents ?? [];
                const isAssistant = msg.role === "assistant";
                const runId = detail?.run_id;
                return (
                  <article
                    key={msg.id}
                    data-message-id={msg.id}
                    className={isAssistant ? "session-message is-assistant" : "session-message is-user"}
                  >
                    <div className="session-message-main">
                      {isAssistant && runId && (
                        <HistoricalRunActivity
                          runId={runId}
                          taskList={detail?.task_list ?? undefined}
                          runState={detail?.run_state ?? undefined}
                        />
                      )}
                      {isAssistant && subagents.length > 0 && (
                        <div className="sessions-subagent-group" aria-label="委派子代理协作记录">
                          {subagents.map((sub) => (
                            <SubagentCard key={sub.run_id} summary={sub} />
                          ))}
                        </div>
                      )}
                      {text ? (
                        <MessageContent text={text} runId={runId} />
                      ) : detail?.partial_content ? (
                        <MessageContent text={detail.partial_content} runId={runId} />
                      ) : null}
                      {detail?.failure_code && (
                        <Alert
                          type="warning"
                          showIcon
                          style={{ marginTop: 8 }}
                          message={runFailureMessage(detail.failure_code)}
                        />
                      )}
                      {isAssistant && runId && (
                        <RunToolResults runId={runId} active={false} allArtifacts />
                      )}
                      {isAssistant && runId && (
                        <div style={{ display: "flex", alignItems: "center", gap: 8, marginTop: 6, flexWrap: "wrap" }}>
                          <RunMetrics metrics={detail?.metrics} runId={runId} />
                          <Link className="session-trace-link" to={runHref(runId)}>
                            追踪
                          </Link>
                          {detail?.run_state === "completed" && !selected.archived && (
                            <Button
                              type="link"
                              size="small"
                              icon={<GitBranch size={13} />}
                              onClick={() => void handleBranch(runId)}
                            >
                              从此分支
                            </Button>
                          )}
                        </div>
                      )}
                    </div>
                  </article>
                );
              })}

              {activeRun && (
                <article className="session-message is-assistant is-streaming">
                  <div className="session-message-main">
                    <RunActivity state={streamSnapshot.process} active defaultExpanded />
                    {streamSnapshot.subagentOrder.length > 0 && (
                      <div className="sessions-subagent-group" aria-label="实时子代理协作">
                        {streamSnapshot.subagentOrder.map((childId) => {
                          const liveChild = streamSnapshot.subagents[childId];
                          if (!liveChild) return null;
                          return (
                            <SubagentCard
                              key={childId}
                              live={liveChild}
                              onRefreshParent={() => {
                                if (selected) void loadSessionContext(selected.id);
                              }}
                            />
                          );
                        })}
                      </div>
                    )}
                    {isWaitingHumanInterrupt && (
                      <RunInterruptPanel
                        runId={activeRun.id}
                        onResume={handleResumeMainInterrupt}
                        onRefreshRun={() => {
                          if (selected) void loadSessionContext(selected.id);
                        }}
                      />
                    )}
                    {liveAnswer && <MessageContent text={liveAnswer} streaming runId={activeRun.id} />}
                    <RunToolResults
                      key={`${activeRun.id}:${streamSnapshot.resourceTick}`}
                      runId={activeRun.id}
                      active
                      allArtifacts
                    />
                  </div>
                </article>
              )}
              <div ref={bottomRef} />
            </>
          )}
        </div>

        <ChatComposer
          value={inputValue}
          disabled={Boolean(selected?.archived)}
          sending={sending}
          running={Boolean(activeRun)}
          cancelling={cancelling}
          uploading={uploading}
          attachments={attachments}
          skills={skills}
          selectedSkillIds={selectedSkillIds}
          requireMcpApproval={requireMcpApproval}
          showMcpApprovalOption={selected?.agent_id != null}
          placeholder={
            selected?.archived
              ? "当前对话已归档，请取消归档后再发送消息"
              : selected
                ? "输入消息，Enter 发送，Shift + Enter 换行…"
                : "直接输入消息开启新对话（支持多 Agent 自动协作）…"
          }
          onChange={setInputValue}
          onSend={() => void handleSend()}
          onCancel={() => void handleCancel()}
          onUploadFile={(file) => void handleUploadFile(file)}
          onRemoveAttachment={(id) => setAttachments((prev) => prev.filter((item) => item.id !== id))}
          onToggleAttachmentContext={(id, checked) =>
            setAttachments((prev) =>
              prev.map((item) => (item.id === id ? { ...item, includedInContext: checked } : item)),
            )
          }
          onSelectedSkillsChange={setSelectedSkillIds}
          onRequireMcpApprovalChange={setRequireMcpApproval}
        />
      </main>

      <Drawer
        title="本轮执行详情"
        open={inspectorOpen}
        onClose={() => setInspectorOpen(false)}
        width="min(100vw, 440px)"
      >
        <RunInspector
          run={latestRun}
          loading={false}
          process={activeRun ? streamSnapshot.process : undefined}
          active={Boolean(activeRun)}
          status={latestRun ? runStateLabel(latestRun.state, latestRun.interrupt_kind) : undefined}
        />
      </Drawer>

      <Modal
        title="重命名对话"
        open={renameTarget !== null}
        onOk={() => void handleConfirmRename()}
        onCancel={() => setRenameTarget(null)}
        okText="保存"
        cancelText="取消"
      >
        <Input
          value={renameValue}
          maxLength={128}
          onChange={(event) => setRenameValue(event.target.value)}
          onPressEnter={() => void handleConfirmRename()}
        />
      </Modal>
    </div>
  );
}
