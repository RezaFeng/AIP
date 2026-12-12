import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, App as AntApp, Badge, Button, Drawer, Empty, Input, Modal, Skeleton, Tag } from "antd";
import { ArrowDown, Bot, FolderOpen, History, Menu, PanelRightOpen, Sparkles, Square, UserRound } from "lucide-react";
import { useNavigate, useParams, useSearchParams } from "react-router-dom";
import type { Message } from "@ag-ui/core";
import {
  ApiError,
  cancelRun,
  checkSessionAttachments,
  createSession,
  createSessionBranch,
  deleteSession,
  getAgUiThread,
  getDefaultAgent,
  getRun,
  getRunChildren,
  getSession,
  listChatAgents,
  listGeneralModels,
  listSessionFiles,
  listSessionModels,
  listSessionRuns,
  listSessionSubagents,
  listSessions,
  resolveRunInterrupt,
  submitSessionRunStream,
  updateSession,
  uploadChatFile,
  type AgentSession,
  type AgUiThread,
  type AskUserAnswer,
  type ChatAgentOption,
  type DefaultAgentSummary,
  type InterruptActionDecision,
  type InterruptDecision,
  type SessionApprovalScope,
  type SessionFile,
  type SessionModelOption,
  type SessionRun,
  type SubagentThreadSummary,
} from "@/lib/api";
import { observeProcess, processAnswer } from "@/lib/ag-ui";
import { serverTime } from "@/lib/chat-format";
import { isHumanInterruptWaiting, isTerminalRunState, runFailureMessage, runStateLabel } from "@/lib/run-labels";
import { isNearConversationEnd, scrollToConversationEnd } from "@/components/conversation-scroll";
import MessageActions from "@/components/MessageActions";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import ModelSelector from "@/components/ModelSelector";
import RunActivity from "@/components/RunActivity";
import RunInterruptPanel from "@/components/RunInterruptPanel";
import RunToolResults from "@/components/RunToolResults";
import { useMediaMatch } from "@/hooks/useMediaMatch";
import { usePageLocation } from "@/layout/page-location";
import ChatComposer, { type ComposerAttachment } from "./ChatComposer";
import ConversationRail from "./ConversationRail";
import { RunStreamStore, useRunStreamSnapshot } from "./run-stream-store";
import SessionApprovalPolicy from "./SessionApprovalPolicy";
import SessionFilesDrawer from "./SessionFilesDrawer";
import SubagentCard from "./SubagentCard";
import SubagentWorkspace from "./SubagentWorkspace";
import "@/styles/sessions.css";
import "@/styles/chat-activity.css";

const CONTEXT_MEDIA_TYPES = new Set([
  "text/plain",
  "text/markdown",
  "application/pdf",
  "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  "application/vnd.openxmlformats-officedocument.presentationml.presentation",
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

function formatMessageTime(value?: string | null): string | null {
  if (!value) return null;
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return null;
  return new Date(ts).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
}

function preferNewerRun(prev: SessionRun | null, incoming: SessionRun): SessionRun {
  if (!prev || prev.id !== incoming.id) return incoming;
  if (isTerminalRunState(prev.state) && !isTerminalRunState(incoming.state)) return prev;
  if (
    typeof prev.version === "number"
    && typeof incoming.version === "number"
    && incoming.version < prev.version
  ) {
    return prev;
  }
  if (
    typeof prev.event_seq === "number"
    && typeof incoming.event_seq === "number"
    && incoming.event_seq < prev.event_seq
    && !isTerminalRunState(incoming.state)
  ) {
    return prev;
  }
  return incoming;
}

export default function Sessions() {
  const { message, modal } = AntApp.useApp();
  const { sessionId: routeSessionId } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();
  const compact = useMediaMatch("(width < 960px)");
  const subagentDrawerMode = useMediaMatch("(width < 1360px)");

  const [defaultAgent, setDefaultAgent] = useState<DefaultAgentSummary | null>(null);
  const [agents, setAgents] = useState<ChatAgentOption[]>([]);
  const [generalModels, setGeneralModels] = useState<SessionModelOption[]>([]);
  const [draftModelId, setDraftModelId] = useState<number | undefined>(undefined);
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
  const [subagentThreads, setSubagentThreads] = useState<SubagentThreadSummary[]>([]);
  const [subagentWorkspaceOpen, setSubagentWorkspaceOpen] = useState(false);
  const [selectedSubagentThreadId, setSelectedSubagentThreadId] = useState<string | null>(null);
  const [sessionFiles, setSessionFiles] = useState<SessionFile[]>([]);
  const [filesDrawerOpen, setFilesDrawerOpen] = useState(false);
  const [error, setError] = useState("");

  const [inputValue, setInputValue] = useState("");
  const [mentionedAgents, setMentionedAgents] = useState<ChatAgentOption[]>([]);
  const [attachments, setAttachments] = useState<ComposerAttachment[]>([]);
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [requireMcpApproval, setRequireMcpApproval] = useState(false);
  const [sending, setSending] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [switchingModel, setSwitchingModel] = useState(false);
  const [policyTick, setPolicyTick] = useState(0);

  const [railOpen, setRailOpen] = useState(false);
  const [renameTarget, setRenameTarget] = useState<AgentSession | null>(null);
  const [renameValue, setRenameValue] = useState("");
  const [following, setFollowing] = useState(true);

  const streamStoreRef = useRef<RunStreamStore | null>(null);
  if (streamStoreRef.current === null) {
    streamStoreRef.current = new RunStreamStore();
  }
  const streamStore = streamStoreRef.current;
  const streamSnapshot = useRunStreamSnapshot(streamStore);

  const stopStreamRef = useRef<(() => void) | null>(null);
  const activeSessionIdRef = useRef<string | null>(null);
  const historyRef = useRef<HTMLDivElement | null>(null);
  const followingRef = useRef(true);
  const handledMentionParamRef = useRef<string | null>(null);

  usePageLocation({ title: selected?.title || "对话" });

  // Unmount-only stream cleanup
  useEffect(() => {
    return () => {
      stopStreamRef.current?.();
      stopStreamRef.current = null;
      streamStore.dispose();
    };
  }, [streamStore]);

  // Load platform default lead agent, mentionable specialist agents & default model options once
  useEffect(() => {
    const controller = new AbortController();
    getDefaultAgent(controller.signal)
      .then((info) => {
        if (!controller.signal.aborted) {
          setDefaultAgent(info);
          if (info.default_model_id != null) {
            setDraftModelId((prev) => prev ?? info.default_model_id!);
          }
        }
      })
      .catch(() => undefined);
    listChatAgents(controller.signal)
      .then((rows) => {
        if (!controller.signal.aborted) setAgents(rows);
      })
      .catch(() => undefined);
    listGeneralModels(controller.signal)
      .then((rows) => {
        if (controller.signal.aborted) return;
        setGeneralModels(rows);
        const firstSelectable = rows.find((item) => item.selectable);
        if (firstSelectable) {
          setDraftModelId((prev) => prev ?? firstSelectable.id);
        }
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, []);

  const handleAddMention = useCallback((agent: ChatAgentOption) => {
    setMentionedAgents((prev) => (prev.some((item) => item.id === agent.id) ? prev : [...prev, agent]));
  }, []);

  const handleRemoveMention = useCallback((agentId: number) => {
    setMentionedAgents((prev) => prev.filter((item) => item.id !== agentId));
  }, []);

  // Handle ?intent=create_automation entry point from Automations page
  useEffect(() => {
    const intentParam = searchParams.get("intent");
    if (intentParam !== "create_automation") return;
    const nextParams = new URLSearchParams(searchParams);
    nextParams.delete("intent");
    setSearchParams(nextParams, { replace: true });
    setInputValue((prev) =>
      prev.trim()
        ? prev
        : "帮我创建一个自动化：每天上午 9 点执行，内容是……",
    );
  }, [searchParams, setSearchParams]);

  // Handle ?mention=<id> entry point from Agents directory / Agent Studio
  useEffect(() => {
    const mentionParam = searchParams.get("mention");
    if (!mentionParam || !agents.length) return;
    if (handledMentionParamRef.current === mentionParam) return;
    const parsedId = Number(mentionParam);
    if (!Number.isSafeInteger(parsedId) || parsedId <= 0) return;
    const target = agents.find((item) => item.id === parsedId);
    if (!target) return;
    handledMentionParamRef.current = mentionParam;
    const nextParams = new URLSearchParams(searchParams);
    nextParams.delete("mention");
    setSearchParams(nextParams, { replace: true });
    handleAddMention(target);
    setInputValue((prev) => {
      const token = `@${target.name} `;
      return prev.includes(`@${target.name}`) ? prev : `${token}${prev}`;
    });
  }, [searchParams, agents, setSearchParams, handleAddMention]);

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

  const handleCreateSession = useCallback(async () => {
    if (creating) return;
    setCreating(true);
    setError("");
    try {
      const created = await createSession({
        title: "新对话",
        ...(draftModelId != null ? { model_id: draftModelId } : {}),
      });
      setArchived(false);
      setSessionPage(1);
      setRailOpen(false);
      setMentionedAgents([]);
      navigate(`/chat/${encodeURIComponent(created.id)}`, { replace: false });
      void refreshList(1, false, searchText);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "创建对话失败");
    } finally {
      setCreating(false);
    }
  }, [creating, draftModelId, navigate, refreshList, searchText]);

  const loadSessionContext = useCallback(
    async (sessionId: string, signal?: AbortSignal) => {
      const [sessionData, threadData, modelOptions, runsPage, subThreads, filesList] = await Promise.all([
        getSession(sessionId, signal),
        getAgUiThread(sessionId, signal),
        listSessionModels(sessionId, signal).catch(() => []),
        listSessionRuns(sessionId, 1, signal).catch(() => ({ items: [], total: 0, page: 1, page_size: 20 })),
        listSessionSubagents(sessionId, signal).catch(() => []),
        listSessionFiles(sessionId, signal).catch(() => []),
      ]);
      if (signal?.aborted || activeSessionIdRef.current !== sessionId) return null;
      setSelected(sessionData);
      setThread(threadData);
      setModels(modelOptions);
      setSubagentThreads(subThreads);
      setSessionFiles(filesList);
      const newest = runsPage.items[0] ?? null;
      setLatestRun((prev) => (newest ? preferNewerRun(prev, newest) : null));
      setSessions((prev) =>
        prev.map((item) => (item.id === sessionData.id ? sessionData : item)),
      );
      return { sessionData, threadData, newest };
    },
    [],
  );

  const handleOpenSubagentThread = useCallback((threadId: string) => {
    setSelectedSubagentThreadId(threadId);
    setSubagentWorkspaceOpen(true);
  }, []);

  const lastReloadedTerminalRunIdRef = useRef<string | null>(null);
  const reloadSessionContextForTerminalRun = useCallback(
    (sessionId: string, runId: string) => {
      if (lastReloadedTerminalRunIdRef.current === runId) return;
      lastReloadedTerminalRunIdRef.current = runId;
      void loadSessionContext(sessionId);
    },
    [loadSessionContext],
  );

  const attachStream = useCallback(
    (runId: string, sessionId: string, initialStream?: Awaited<ReturnType<typeof submitSessionRunStream>>) => {
      stopStreamRef.current?.();
      streamStore.reset(runId);

      void getRunChildren(runId)
        .then((children) => {
          for (const child of children) {
            streamStore.applySubagentState(child);
          }
        })
        .catch(() => undefined);

      let disposed = false;
      const stop = observeProcess(
        runId,
        {
          onFrame: (frame) => {
            if (disposed) return;
            streamStore.applyMainFrame(frame);
            if (frame.event.type === "RUN_FINISHED" || frame.event.type === "RUN_ERROR") {
              setPolicyTick((v) => v + 1);
            }
          },
          onRun: (run) => {
            if (disposed || activeSessionIdRef.current !== sessionId) return;
            setLatestRun((prev) => preferNewerRun(prev, run));
            streamStore.syncMainRun(run, !isTerminalRunState(run.state));
            if (isTerminalRunState(run.state)) {
              setPolicyTick((v) => v + 1);
              reloadSessionContextForTerminalRun(sessionId, run.id);
            }
          },
          onConnection: (fallback) => {
            if (!disposed) streamStore.setConnectionFallback(fallback);
          },
          onResource: () => {
            if (!disposed) streamStore.bumpResource();
          },
          onSubagentState: (childRun) => {
            if (disposed) return;
            streamStore.applySubagentState(childRun);
            if (childRun.state === "completed") {
              streamStore.bumpResource();
              void listSessionFiles(sessionId)
                .then((files) => {
                  if (activeSessionIdRef.current === sessionId) setSessionFiles(files);
                })
                .catch(() => undefined);
            }
            void listSessionSubagents(sessionId)
              .then((rows) => {
                if (activeSessionIdRef.current === sessionId) setSubagentThreads(rows);
              })
              .catch(() => undefined);
          },
          onSubagentFrame: (childRunId, frame) => {
            if (!disposed) streamStore.applySubagentFrame(childRunId, frame);
          },
          onSubagentResource: (childRunId) => {
            if (!disposed) {
              streamStore.bumpSubagentResource(childRunId);
              streamStore.bumpResource();
            }
          },
        },
        initialStream,
      );
      stopStreamRef.current = () => {
        disposed = true;
        stop();
      };
    },
    [streamStore, reloadSessionContextForTerminalRun],
  );

  // Load selected session when URL changes, without aborting a stream just created by handleSend
  useEffect(() => {
    if (routeSessionId && activeSessionIdRef.current === routeSessionId) {
      return;
    }
    stopStreamRef.current?.();
    stopStreamRef.current = null;
    streamStore.reset(null);
    activeSessionIdRef.current = routeSessionId ?? null;
    setError("");
    setSubagentThreads([]);
    setSubagentWorkspaceOpen(false);
    setSelectedSubagentThreadId(null);
    followingRef.current = true;
    setFollowing(true);

    if (!routeSessionId) {
      setSelected(null);
      setThread(null);
      setModels([]);
      setLatestRun(null);
      setLoadingSession(false);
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
    };
  }, [routeSessionId, loadSessionContext, attachStream, streamStore]);

  const activeRun = latestRun && !isTerminalRunState(latestRun.state) ? latestRun : null;
  const isWaitingHumanInterrupt = isHumanInterruptWaiting(activeRun?.state, activeRun?.interrupt_kind);
  const isWaitingDelegation = activeRun?.state === "interrupted" && activeRun?.interrupt_kind === "delegation";
  const hasSharedActiveSubagent = Object.values(streamSnapshot.subagents).some(
    (s) => !isTerminalRunState(s.run.state) && s.run.workspace_mode === "shared",
  );
  const canContinueWhileDelegating = Boolean(isWaitingDelegation && !hasSharedActiveSubagent);

  const liveAnswer = useMemo(() => processAnswer(streamSnapshot.process), [streamSnapshot.process]);

  const threadMessages = thread?.messages ?? [];
  const visibleMessages = useMemo(() => {
    if (!activeRun) return threadMessages;
    return threadMessages.filter((msg, index) => {
      if (msg.role !== "assistant") return true;
      const detail = msg.id ? thread?.messageDetails?.[msg.id] : undefined;
      if (detail?.run_id === activeRun.id) return false;
      if (!detail && index === threadMessages.length - 1) return false;
      return true;
    });
  }, [threadMessages, thread?.messageDetails, activeRun]);

  const trackScroll = useCallback(() => {
    const container = historyRef.current;
    if (!container) return;
    const nearEnd = isNearConversationEnd(container);
    followingRef.current = nearEnd;
    setFollowing(nearEnd);
  }, []);

  const followLatest = useCallback(() => {
    followingRef.current = true;
    setFollowing(true);
    scrollToConversationEnd(historyRef.current);
  }, []);

  useEffect(() => {
    if (followingRef.current) {
      scrollToConversationEnd(historyRef.current);
    }
  }, [visibleMessages.length, liveAnswer, streamSnapshot.subagentOrder.length, activeRun?.id]);

  const handleSend = useCallback(async () => {
    const trimmed = inputValue.trim();
    if (!trimmed || sending || (activeRun && !canContinueWhileDelegating)) return;
    const detachingDelegation = Boolean(activeRun && canContinueWhileDelegating);
    setSending(true);
    setError("");
    try {
      let currentSession = selected;
      let currentVersion = thread?.version ?? selected?.version ?? 1;
      let currentMessages = thread?.messages ?? [];

      if (!currentSession) {
        currentSession = await createSession({
          title: trimmed.slice(0, 40),
          ...(draftModelId != null ? { model_id: draftModelId } : {}),
        });
        currentVersion = currentSession.version;
        currentMessages = [];
        activeSessionIdRef.current = currentSession.id;
        setSelected(currentSession);
        setModels(generalModels);
        navigate(`/chat/${encodeURIComponent(currentSession.id)}`, { replace: true });
        void refreshList(1, false, searchText);
        void listSessionModels(currentSession.id)
          .then((rows) => {
            if (activeSessionIdRef.current === currentSession?.id) setModels(rows);
          })
          .catch(() => undefined);
      }

      const artifactIds = attachments.map((item) => item.id);
      const contextArtifactIds = attachments.filter((item) => item.includedInContext).map((item) => item.id);
      if (artifactIds.length > 0) {
        await checkSessionAttachments(currentSession.id, {
          artifact_ids: artifactIds,
          context_artifact_ids: contextArtifactIds,
        });
      }

      const resolvedMentions = [...mentionedAgents];
      const seenMentionIds = new Set(resolvedMentions.map((item) => item.id));
      const sortedCandidates = agents
        .filter((item) => item.enabled && item.selectable)
        .sort((a, b) => b.name.length - a.name.length);
      for (const candidate of sortedCandidates) {
        if (seenMentionIds.has(candidate.id) || resolvedMentions.length >= 8) continue;
        const escaped = candidate.name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
        const pattern = new RegExp(`(?:^|\\s)@${escaped}(?=$|\\s|[，。！？：；、,.:;!?])`);
        if (pattern.test(trimmed)) {
          resolvedMentions.push(candidate);
          seenMentionIds.add(candidate.id);
        }
      }
      const mentionIds = resolvedMentions.map((item) => item.id);
      const mentionSnapshot = resolvedMentions.map((item) => ({ id: item.id, name: item.name }));
      const userMessageId = makeClientId();
      const protocolRunId = makeClientId();
      const userMessage: Message = { id: userMessageId, role: "user", content: trimmed };

      const stream = await submitSessionRunStream(
        currentSession.id,
        {
          content: trimmed,
          ...(currentSession.model_id != null ? { model_id: currentSession.model_id } : {}),
          ...(artifactIds.length ? { artifact_ids: artifactIds, context_artifact_ids: contextArtifactIds } : {}),
          ...(selectedSkillIds.length ? { skill_ids: selectedSkillIds } : {}),
          ...(mentionIds.length ? { mentioned_agent_ids: mentionIds } : {}),
          ...(requireMcpApproval ? { require_mcp_approval: true } : {}),
        },
        protocolRunId,
        currentVersion,
      );
      setInputValue("");
      setAttachments([]);
      setMentionedAgents([]);
      followingRef.current = true;
      setFollowing(true);
      if (detachingDelegation) {
        stopStreamRef.current?.();
        const [freshThread, freshSubagents] = await Promise.all([
          getAgUiThread(currentSession.id),
          listSessionSubagents(currentSession.id).catch(() => []),
        ]);
        if (activeSessionIdRef.current === currentSession.id) {
          setThread(freshThread);
          setSubagentThreads(freshSubagents);
        }
      } else {
        setThread((prev) => ({
          threadId: currentSession!.id,
          version: (prev?.version ?? currentVersion) + 1,
          messages: [...(prev?.messages ?? currentMessages), userMessage],
          approvalPolicy: prev?.approvalPolicy,
          messageDetails: {
            ...(prev?.messageDetails ?? {}),
            [userMessageId]: {
              id: 0,
              run_id: stream.runId,
              create_time: new Date().toISOString(),
              mentioned_agents: mentionSnapshot,
              attachments: attachments.map((item) => ({
                artifact_id: item.id,
                filename: item.filename,
                byte_size: item.byte_size,
                available: true,
                included_in_context: item.includedInContext,
              })),
              artifacts: [],
            },
          },
        }));
      }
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
      setPolicyTick((v) => v + 1);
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
    canContinueWhileDelegating,
    selected,
    thread,
    draftModelId,
    generalModels,
    attachments,
    mentionedAgents,
    agents,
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
      if (!selected || !latestRun) return;
      const runId = latestRun.id;
      const sessionId = selected.id;
      await resolveRunInterrupt(runId, {
        interrupt_id: interruptId,
        kind: answer !== undefined ? "user_question" : "tool_approval",
        decision,
        decisions,
        scope,
        answer,
      });
      setPolicyTick((v) => v + 1);
      const streamAlreadyAttached =
        stopStreamRef.current !== null && streamStore.getSnapshot().runId === runId;
      if (!streamAlreadyAttached) {
        attachStream(runId, sessionId);
        return;
      }
      try {
        const updated = await getRun(runId);
        if (activeSessionIdRef.current !== sessionId) return;
        setLatestRun((prev) => preferNewerRun(prev, updated));
        streamStore.syncMainRun(updated, !isTerminalRunState(updated.state));
        if (isTerminalRunState(updated.state)) {
          reloadSessionContextForTerminalRun(sessionId, updated.id);
        }
      } catch {
        // Existing SSE stream stays connected and will deliver Attempt 2 / terminal frames.
      }
    },
    [selected, latestRun, attachStream, streamStore, reloadSessionContextForTerminalRun],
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
      if (!selected) {
        setDraftModelId(modelId);
        return;
      }
      if (switchingModel) return;
      setSwitchingModel(true);
      try {
        const updated = await updateSession(selected, { model_id: modelId });
        setSelected(updated);
        setSessions((prev) => prev.map((item) => (item.id === updated.id ? updated : item)));
        message.success("模型已切换，从下一条消息开始使用");
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "切换模型失败");
      } finally {
        setSwitchingModel(false);
      }
    },
    [selected, switchingModel, message],
  );

  const handleBranch = useCallback(
    async (runId: string) => {
      if (!selected) return;
      try {
        const branched = await createSessionBranch(selected.id, runId, makeClientId());
        message.success("已创建分支对话");
        navigate(`/chat/${encodeURIComponent(branched.id)}`);
        void refreshList(1, false, searchText);
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "创建分支失败");
      }
    },
    [selected, message, navigate, refreshList, searchText],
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
        message.success(updated.archived ? "对话已归档" : "对话已恢复");
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : "更新归档状态失败");
      }
    },
    [selected, refreshList, message],
  );

  const handleDeleteSession = useCallback(
    (item: AgentSession) => {
      modal.confirm({
        title: "删除对话",
        content: `确认删除「${item.title}」？删除后不可恢复。`,
        okText: "删除",
        okButtonProps: { danger: true },
        cancelText: "取消",
        onOk: async () => {
          await deleteSession(item.id, item.version);
          if (selected?.id === item.id) {
            activeSessionIdRef.current = null;
            navigate("/chat", { replace: true });
          }
          void refreshList();
          message.success("对话已删除");
        },
      });
    },
    [modal, message, selected, navigate, refreshList],
  );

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
      onCreate={() => void handleCreateSession()}
      onRenameSession={(item) => {
        setRenameTarget(item);
        setRenameValue(item.title);
      }}
      onToggleArchive={(item) => void handleToggleArchive(item)}
      onDeleteSession={handleDeleteSession}
    />
  );

  const selectableAgents = useMemo(() => agents.filter((item) => item.enabled && item.selectable), [agents]);
  const visibleModels = selected ? models : generalModels;
  const activeModelId = selected ? (selected.model_id ?? undefined) : draftModelId;
  const modelOptions = useMemo(
    () =>
      visibleModels.map((item) => ({
        value: item.id,
        label: `${item.display_name} (${item.provider_name})`,
        searchText: `${item.display_name} ${item.provider_name}`,
        disabled: !item.selectable,
      })),
    [visibleModels],
  );

  const leadAgentName = defaultAgent?.name || selected?.agent_name || "Y-Point 主控助手";
  const subagentThreadById = useMemo(
    () => new Map(subagentThreads.map((item) => [item.thread_id, item])),
    [subagentThreads],
  );
  const bgWatchersRef = useRef<Map<string, () => void>>(new Map());
  useEffect(() => {
    const sid = selected?.id ?? null;
    const watchers = bgWatchersRef.current;
    const desiredIds = new Set<string>();
    if (sid) {
      for (const t of subagentThreads) {
        if (!isTerminalRunState(t.latest_state) && !streamSnapshot.subagents[t.latest_run_id]) {
          desiredIds.add(t.latest_run_id);
        }
      }
    }
    for (const [runId, stop] of Array.from(watchers.entries())) {
      if (!desiredIds.has(runId)) {
        stop();
        watchers.delete(runId);
      }
    }
    if (!sid) return;
    for (const runId of desiredIds) {
      if (watchers.has(runId)) continue;
      const stop = observeProcess(runId, {
        onFrame: () => {},
        onRun: (run) => {
          if (isTerminalRunState(run.state)) {
            const close = watchers.get(runId);
            watchers.delete(runId);
            close?.();
            if (activeSessionIdRef.current === sid) {
              void loadSessionContext(sid);
            }
          } else if (run.state === "interrupted" || run.state === "cancel_requested") {
            if (activeSessionIdRef.current === sid) {
              void listSessionSubagents(sid)
                .then((threads) => {
                  if (activeSessionIdRef.current === sid) setSubagentThreads(threads);
                })
                .catch(() => undefined);
            }
          }
        },
      });
      watchers.set(runId, stop);
    }
  }, [selected?.id, subagentThreads, streamSnapshot.subagents, loadSessionContext]);

  useEffect(() => {
    const watchers = bgWatchersRef.current;
    return () => {
      for (const stop of watchers.values()) stop();
      watchers.clear();
    };
  }, []);

  const asyncActiveThreads = useMemo(
    () =>
      subagentThreads.filter(
        (t) => !isTerminalRunState(t.latest_state) && !streamSnapshot.subagents[t.latest_run_id],
      ),
    [subagentThreads, streamSnapshot.subagents],
  );
  const asyncPendingThreads = useMemo(
    () =>
      subagentThreads.filter(
        (t) => isTerminalRunState(t.latest_state) && (t.pending_main_sync_count ?? 0) > 0,
      ),
    [subagentThreads],
  );
  const subagentAttentionCount = useMemo(
    () =>
      subagentThreads.filter((item) => {
        const live = Object.values(streamSnapshot.subagents).find(
          (s) => s.run.thread_id === item.thread_id || s.run.id === item.latest_run_id,
        );
        const st = live?.run.state ?? item.latest_state;
        const ik = live?.run.interrupt_kind ?? item.interrupt_kind;
        return !isTerminalRunState(st) || (st === "interrupted" && ik !== "delegation");
      }).length,
    [subagentThreads, streamSnapshot.subagents],
  );

  const showSubagentSplitPane = Boolean(selected && subagentWorkspaceOpen && !subagentDrawerMode);

  return (
    <div className="workspace sessions-page">
      <div className={`sessions-surface${showSubagentSplitPane ? " has-subagent-pane" : ""}`}>
        {!compact && (
          <aside className="sessions-rail" aria-label="对话列表">
            {railNode}
          </aside>
        )}

        <section className="sessions-main" aria-label="对话内容">
          <header className="sessions-current-header">
            <div className="sessions-current-title">
              {selected && (
        <SessionFilesDrawer
          open={filesDrawerOpen}
          files={sessionFiles}
          onClose={() => setFilesDrawerOpen(false)}
          onOpenSubagentThread={handleOpenSubagentThread}
        />
      )}

      {compact && (
                <Button
                  type="text"
                  icon={<Menu size={18} />}
                  aria-label="打开对话列表"
                  onClick={() => setRailOpen(true)}
                />
              )}
              <strong title={selected?.title || "新对话"}>{selected?.title || "新对话"}</strong>
              <Tag icon={<Sparkles size={12} />}>{leadAgentName}</Tag>
              {selected?.archived && <Tag color="default">已归档</Tag>}
            </div>

            <div className="sessions-current-actions">
              {selected && sessionFiles.length > 0 && (
                <Button
                  size="small"
                  type={filesDrawerOpen ? "primary" : "default"}
                  icon={<FolderOpen size={14} />}
                  onClick={() => {
                    setFilesDrawerOpen(true);
                    void listSessionFiles(selected.id)
                      .then((files) => {
                        if (activeSessionIdRef.current === selected.id) setSessionFiles(files);
                      })
                      .catch(() => undefined);
                  }}
                >
                  会话文件 ({sessionFiles.length})
                </Button>
              )}
              {selected && subagentThreads.length > 0 && (
                <Badge count={subagentAttentionCount} size="small">
                  <Button
                    size="small"
                    type={subagentWorkspaceOpen ? "primary" : "default"}
                    icon={<PanelRightOpen size={14} />}
                    onClick={() => {
                      if (!subagentWorkspaceOpen && !selectedSubagentThreadId && subagentThreads[0]) {
                        setSelectedSubagentThreadId(subagentThreads[0].thread_id);
                      }
                      setSubagentWorkspaceOpen((prev) => !prev);
                    }}
                  >
                    子代理协作 ({subagentThreads.length})
                  </Button>
                </Badge>
              )}
              {modelOptions.length > 0 && (
                <ModelSelector
                  className="sessions-model-select"
                  size="small"
                  value={activeModelId}
                  loading={switchingModel}
                  disabled={Boolean(activeRun) || Boolean(selected?.archived)}
                  placeholder="选择模型"
                  options={modelOptions}
                  onChange={(val) => void handleModelChange(val)}
                />
              )}
            </div>
          </header>

          {selected && (
            <SessionApprovalPolicy sessionId={selected.id} revision={`${selected.version}:${policyTick}`} />
          )}

          {error && (
            <div className="sessions-banner">
              <Alert type="error" showIcon closable message={error} onClose={() => setError("")} />
            </div>
          )}

          {streamSnapshot.connectionFallback && activeRun && (
            <div className="sessions-banner">
              <Alert type="warning" showIcon message="实时事件流暂时中断，正在自动重连并同步最新状态…" />
            </div>
          )}

          <div
            className="sessions-history"
            ref={historyRef}
            onScroll={trackScroll}
            aria-label="消息记录"
          >
            {loadingSession ? (
              <div className="sessions-messages">
                <Skeleton active paragraph={{ rows: 6 }} />
              </div>
            ) : !selected ? (
              <div className="sessions-empty-stage">
                <Empty
                  image={Empty.PRESENTED_IMAGE_SIMPLE}
                  description={
                    defaultAgent?.welcome_message
                    || "直接输入问题即可与默认主控助手对话，键入 @ 可指定一位或多位专职智能体协作执行"
                  }
                />
                {selectableAgents.length > 0 && (
                  <div className="sessions-empty-agents" aria-label="快捷 @ 专职智能体">
                    {selectableAgents.slice(0, 6).map((agent) => (
                      <Button
                        key={agent.id}
                        size="small"
                        icon={<Bot size={14} />}
                        onClick={() => {
                          handleAddMention(agent);
                          setInputValue((prev) =>
                            prev.includes(`@${agent.name}`) ? prev : `@${agent.name} ${prev}`,
                          );
                        }}
                      >
                        @{agent.name}
                      </Button>
                    ))}
                  </div>
                )}
              </div>
            ) : visibleMessages.length === 0 && !activeRun ? (
              <div className="sessions-empty-stage">
                <Empty
                  image={Empty.PRESENTED_IMAGE_SIMPLE}
                  description="暂无消息，在下方直接提问，或输入 @ 指定专职智能体执行"
                />
              </div>
            ) : (
              <div className="sessions-messages">
                {visibleMessages.map((msg) => {
                  const detail = msg.id ? thread?.messageDetails?.[msg.id] : undefined;
                  const text = messageText(msg);
                  const subagents = detail?.subagents ?? [];
                  const isAssistant = msg.role === "assistant";
                  const runId = detail?.run_id;
                  const timeLabel = formatMessageTime(detail?.create_time);
                  const displayBody = text || detail?.partial_content || "";

                  if (!isAssistant) {
                    const userMentions = detail?.mentioned_agents ?? [];
                    return (
                      <article
                        key={msg.id}
                        data-message-id={msg.id}
                        className="session-message session-message-user"
                      >
                        <div className="session-message-main">
                          <div className="session-message-meta">
                            {timeLabel && <time dateTime={detail?.create_time}>{timeLabel}</time>}
                            <strong>我</strong>
                          </div>
                          {userMentions.length > 0 && (
                            <div className="session-message-mentions" aria-label="本轮 @ 指定的智能体">
                              {userMentions.map((item) => (
                                <Tag key={item.id} color="blue" icon={<Bot size={11} />}>
                                  @{item.name}
                                </Tag>
                              ))}
                            </div>
                          )}
                          {text && <div className="session-message-content">{text}</div>}
                          {detail?.attachments && detail.attachments.length > 0 && (
                            <MessageFiles files={detail.attachments} />
                          )}
                          {text && <MessageActions text={text} />}
                        </div>
                        <div className="session-message-avatar" aria-hidden="true">
                          <UserRound size={16} />
                        </div>
                      </article>
                    );
                  }

                  return (
                    <article
                      key={msg.id}
                      data-message-id={msg.id}
                      className="session-message session-message-assistant"
                    >
                      <div className="session-message-avatar" aria-hidden="true">
                        <Sparkles size={16} />
                      </div>
                      <div className="session-message-main">
                        <div className="session-message-meta">
                          <strong>{leadAgentName}</strong>
                          {detail?.model_name && (
                            <span className="session-message-model" title={detail.model_name}>
                              {detail.model_name}
                            </span>
                          )}
                          {timeLabel && <time dateTime={detail?.create_time}>{timeLabel}</time>}
                        </div>
                        {subagents.length > 0 && (
                          <div className="sessions-subagent-group" aria-label="委派子代理协作记录">
                            {subagents.map((sub) => (
                              <SubagentCard
                                key={sub.id}
                                summary={sub}
                                userTurnCount={sub.thread_id ? (subagentThreadById.get(sub.thread_id)?.user_turn_count ?? 0) : 0}
                                pendingSyncCount={sub.thread_id ? (subagentThreadById.get(sub.thread_id)?.pending_main_sync_count ?? 0) : 0}
                                onOpenThread={handleOpenSubagentThread}
                              />
                            ))}
                          </div>
                        )}
                        {displayBody && (
                          <div className="session-message-content">
                            <MessageContent text={displayBody} runId={runId ?? undefined} />
                          </div>
                        )}
                        {detail?.failure_code && (
                          <Alert
                            type="warning"
                            showIcon
                            style={{ marginTop: 8 }}
                            message={runFailureMessage(detail.failure_code)}
                          />
                        )}
                        {detail?.artifacts && detail.artifacts.length > 0 && (
                          <MessageFiles files={detail.artifacts} generated />
                        )}
                        {runId && (displayBody || isTerminalRunState(detail?.run_state) || detail?.run_state === "interrupted") && (
                          <div className="session-message-footer">
                            {displayBody && (
                              <MessageActions
                                text={displayBody}
                                onBranch={
                                  detail?.run_state === "completed" && !selected.archived
                                    ? () => void handleBranch(runId)
                                    : undefined
                                }
                              />
                            )}
                            {(isTerminalRunState(detail?.run_state) || detail?.run_state === "interrupted") && (
                              <Button
                                type="link"
                                size="small"
                                icon={<History size={14} />}
                                onClick={() => navigate(`/observability/runs/${encodeURIComponent(runId)}`)}
                              >
                                回放轨迹
                              </Button>
                            )}
                          </div>
                        )}
                      </div>
                    </article>
                  );
                })}

                {activeRun && (
                  <article className="session-message session-message-assistant is-streaming">
                    <div className="session-message-avatar" aria-hidden="true">
                      <Sparkles size={16} />
                    </div>
                    <div className="session-message-main">
                      <div className="session-message-meta">
                        <strong>{leadAgentName}</strong>
                        <Tag color="processing">{runStateLabel(activeRun.state, activeRun.interrupt_kind)}</Tag>
                      </div>
                      <RunActivity
                        state={streamSnapshot.process}
                        active
                        interruptKind={activeRun.interrupt_kind}
                        defaultExpanded
                      />
                      {streamSnapshot.subagentOrder.length > 0 && (
                        <div className="sessions-subagent-group" aria-label="实时子代理协作">
                          {streamSnapshot.subagentOrder.map((childId) => {
                            const liveChild = streamSnapshot.subagents[childId];
                            if (!liveChild) return null;
                            return (
                              <SubagentCard
                                key={childId}
                                live={liveChild}
                                userTurnCount={
                                  liveChild.run.thread_id
                                    ? (subagentThreadById.get(liveChild.run.thread_id)?.user_turn_count ?? 0)
                                    : 0
                                }
                                pendingSyncCount={
                                  liveChild.run.thread_id
                                    ? (subagentThreadById.get(liveChild.run.thread_id)?.pending_main_sync_count ?? 0)
                                    : 0
                                }
                                onOpenThread={handleOpenSubagentThread}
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
                          refreshKey={activeRun.pending_interrupt_id ?? activeRun.version}
                          onResume={handleResumeMainInterrupt}
                          onRefreshRun={() => {
                            if (selected) void loadSessionContext(selected.id);
                          }}
                        />
                      )}
                      {liveAnswer && (
                        <div className="session-message-content">
                          <MessageContent text={liveAnswer} streaming runId={activeRun.id} />
                        </div>
                      )}
                      <RunToolResults
                        key={`${activeRun.id}:${streamSnapshot.resourceTick}`}
                        runId={activeRun.id}
                        active
                        allArtifacts
                        includeChildren
                      />
                    </div>
                  </article>
                )}

                {(asyncActiveThreads.length > 0 || asyncPendingThreads.length > 0) && (
                  <section className="sessions-async-updates" aria-label="子代理后台与最新进展">
                    {asyncActiveThreads.map((item) => {
                      const title = item.display_name || item.agent_name || "后台子代理";
                      return (
                        <div key={`bg-active-${item.thread_id}`} className="sessions-async-card is-running">
                          <div className="sessions-async-card-head">
                            <span className="sessions-async-card-title">
                              <Bot size={14} aria-hidden />
                              <strong>{title}</strong>
                              <Tag color="cyan" style={{ marginInlineEnd: 0 }}>后台运行中</Tag>
                              <Tag color="processing" style={{ marginInlineEnd: 0 }}>
                                {runStateLabel(item.latest_state, item.interrupt_kind)}
                              </Tag>
                            </span>
                            <span className="sessions-async-card-actions">
                              <Button
                                type="text"
                                size="small"
                                icon={<PanelRightOpen size={13} aria-hidden />}
                                onClick={() => handleOpenSubagentThread(item.thread_id)}
                              >
                                查看过程
                              </Button>
                              <Button
                                type="text"
                                danger
                                size="small"
                                icon={<Square size={12} aria-hidden />}
                                disabled={item.latest_state === "cancel_requested"}
                                onClick={() => {
                                  void cancelRun(item.latest_run_id)
                                    .then(() => {
                                      if (selected) void loadSessionContext(selected.id);
                                    })
                                    .catch((err) => {
                                      message.error(err instanceof Error ? err.message : "停止后台子代理失败");
                                    });
                                }}
                              >
                                {item.latest_state === "cancel_requested" ? "取消中" : "停止"}
                              </Button>
                            </span>
                          </div>
                          <div className="sessions-async-card-hint">
                            正在后台独立执行，你可以继续在下方主对话提问；完成后结果与交付物将自动同步。
                          </div>
                        </div>
                      );
                    })}
                    {asyncPendingThreads.map((item) => {
                      const title = item.display_name || item.agent_name || "子代理";
                      const syncCount = item.pending_main_sync_count ?? 0;
                      const summaryLine = (item.latest_answer || "").replace(/\s+/g, " ").trim();
                      return (
                        <div key={`bg-pending-${item.thread_id}`} className="sessions-async-card is-pending">
                          <div className="sessions-async-card-head">
                            <span className="sessions-async-card-title">
                              <Bot size={14} aria-hidden />
                              <strong>{title}</strong>
                              <Tag color="gold" style={{ marginInlineEnd: 0 }}>
                                有 {syncCount} 轮新更新 · 待主控读取
                              </Tag>
                            </span>
                            <Button
                              type="text"
                              size="small"
                              icon={<PanelRightOpen size={13} aria-hidden />}
                              onClick={() => handleOpenSubagentThread(item.thread_id)}
                            >
                              查看详情
                            </Button>
                          </div>
                          {summaryLine && (
                            <div className="sessions-async-card-summary" title={summaryLine}>
                              {summaryLine}
                            </div>
                          )}
                          {item.latest_deliverables && item.latest_deliverables.length > 0 && (
                            <MessageFiles files={item.latest_deliverables} generated />
                          )}
                          <div className="sessions-async-card-hint">
                            后续主对话将自动基于此最新结果继续
                          </div>
                        </div>
                      );
                    })}
                  </section>
                )}
              </div>
            )}
          </div>

          {!following && selected && (
            <div className="sessions-jump">
              <Button size="small" icon={<ArrowDown size={14} />} onClick={followLatest}>
                回到最新消息
              </Button>
            </div>
          )}

          <ChatComposer
            value={inputValue}
            disabled={Boolean(selected?.archived)}
            sending={sending}
            running={Boolean(activeRun)}
            canSendWhileRunning={canContinueWhileDelegating}
            cancelling={cancelling}
            uploading={uploading}
            attachments={attachments}
            agents={agents}
            mentionedAgents={mentionedAgents}
            selectedSkillIds={selectedSkillIds}
            requireMcpApproval={requireMcpApproval}
            placeholder={
              selected?.archived
                ? "当前对话已归档，请取消归档后再发送消息"
                : canContinueWhileDelegating
                  ? "子代理正在执行，可直接发送消息继续对话，Enter 发送…"
                  : "输入消息，键入 @ 可指定专职智能体协作，Enter 发送…"
            }
            onChange={setInputValue}
            onAddMention={handleAddMention}
            onRemoveMention={handleRemoveMention}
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
        </section>

        {selected && (
          <SubagentWorkspace
            sessionId={selected.id}
            sessionArchived={Boolean(selected.archived)}
            open={subagentWorkspaceOpen}
            drawerMode={subagentDrawerMode}
            threads={subagentThreads}
            selectedThreadId={selectedSubagentThreadId}
            liveSubagents={streamSnapshot.subagents}
            mainRunActive={Boolean(activeRun)}
            onSelectThread={setSelectedSubagentThreadId}
            onClose={() => setSubagentWorkspaceOpen(false)}
            onRefreshParent={() => {
              if (selected) void loadSessionContext(selected.id);
            }}
          />
        )}
      </div>

      {selected && (
        <SessionFilesDrawer
          open={filesDrawerOpen}
          files={sessionFiles}
          onClose={() => setFilesDrawerOpen(false)}
          onOpenSubagentThread={handleOpenSubagentThread}
        />
      )}

      {compact && (
        <Drawer
          className="sessions-rail-drawer"
          title="对话列表"
          placement="left"
          open={railOpen}
          onClose={() => setRailOpen(false)}
          width="min(300px, 85vw)"
        >
          {railNode}
        </Drawer>
      )}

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
