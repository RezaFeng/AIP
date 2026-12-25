import { MessageSquareOff } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { useShallow } from 'zustand/react/shallow';
import {
  runApi,
  sessionApi,
  terminalStates,
  type ArtifactAnnotationOut,
  type FileRef,
  type Session,
  type SessionRewindResult,
  type ThinkingMode,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import { breakpoints } from '@/app/breakpoints';
import { Thread } from '@/components/assistant-ui/elements/thread.aui';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import {
  buildAnnotationFallbackSummary,
  chatAnnotationScope,
  dispatchAnnotationsForScope,
  toAnnotationPayload,
  useAnnotationDraftStore,
  useRegisterAnnotationSender,
  useScopeDraftAnnotations,
} from '@/features/agent-runtime/annotationDraftStore';
import { blackboardIndicatorTone } from '@/features/agent-runtime/BlackboardPanel';
import { ChatActionsContext, type ChatActions } from '@/features/agent-runtime/chatContext';
import { downloadFile } from '@/features/agent-runtime/download';
import type { ModelOption } from '@/features/agent-runtime/ModelPicker';
import type { QueuedDockItem } from '@/features/agent-runtime/QueuedMessagesDock';
import {
  answerOf,
  canRewindTurn,
  createElapsedAnchor,
  emptyReply,
  fileRefOf,
  processSteps,
  uniqueFiles,
  type Turn,
} from '@/features/agent-runtime/reply';
import { useRunObservations } from '@/features/agent-runtime/runObserver';
import {
  aggregateSubagentStatus,
  mergeLiveSubagents,
} from '@/features/agent-runtime/subagentStatus';
import { submitMessage, type ChatInput } from '@/features/agent-runtime/submit';
import { WorkspaceSplitLayout } from '@/features/agent-runtime/WorkspaceDrawerShell';
import { useProjectCache, useProjects } from '@/features/projects/queries';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useChatLayout } from '@/layouts/chatLayoutContext';
import { useUiStore } from '@/layouts/uiStore';
import { randomUuid } from '@/utils/id';
import {
  modelThinkingCapabilities,
  normalizeThinkingMode,
  toRunThinkingMode,
} from '@/utils/thinkingMode';
import { ChatHeader } from './ChatHeader';
import {
  ChatComposerContext,
  ChatComposerTopContext,
  THREAD_COMPONENTS,
  type ChatComposerState,
  type ChatComposerTopState,
} from './ChatThreadSlots';
import { useConversationMenu } from './conversationActions';
import {
  isBusy,
  liveRunOf,
  readSessionReply,
  trackRun,
  useRunning,
  useSessionSubmitting,
} from './liveRuns';
import {
  useChatAgents,
  useChatCache,
  useChatSkills,
  useDefaultAgent,
  useSession,
  useSessionBlackboard,
  useSessionFiles,
  useSessionModels,
  useSessionSubagents,
  useTurns,
} from './queries';
import { SessionRuntimeProvider } from './sessionRuntime';
import { TurnNav } from './TurnNav';
import { useBackgroundSubagents } from './useBackgroundSubagents';
import { useLiveRun } from './useLiveRun';
import { useWorkspaceTabs, Workspace } from './Workspace';

const SessionFiles = lazy(() =>
  import('./SessionFiles').then((m) => ({ default: m.SessionFiles })),
);
const SubagentList = lazy(() =>
  import('./SubagentList').then((m) => ({ default: m.SubagentList })),
);
const SubagentTab = lazy(() => import('./SubagentTab').then((m) => ({ default: m.SubagentTab })));

const TITLE_LENGTH = 30;
const NO_TURNS: Turn[] = [];

interface ViewState {
  lastSessionId: string | undefined;
  key: string;
  draftSeq: number;
  claimedSessionId?: string;
}

interface PendingDraft {
  session: Session | null;
  title: string;
  turn: Turn;
}

/**
 * 统一对话主视图：所有新对话挂在系统默认主控助手下，支持单轮 @AI员工 协作，
 * 首条消息发起后保持同一实例，输入框平滑下沉到底部。
 */
export function ChatWorkspace() {
  const navigate = useNavigate();
  const { sessionId } = useParams<{ sessionId?: string }>();
  const sessionQuery = useSession(sessionId);

  const [viewState, setViewState] = useState<ViewState>(() => ({
    lastSessionId: sessionId,
    key: sessionId ?? 'draft-0',
    draftSeq: 0,
  }));

  if (sessionId !== viewState.lastSessionId) {
    if (sessionId && sessionId === viewState.claimedSessionId) {
      setViewState({
        ...viewState,
        lastSessionId: sessionId,
        claimedSessionId: undefined,
      });
    } else if (sessionId) {
      setViewState({
        ...viewState,
        lastSessionId: sessionId,
        key: sessionId,
        claimedSessionId: undefined,
      });
    } else {
      const nextSeq = viewState.draftSeq + 1;
      setViewState({
        lastSessionId: undefined,
        key: `draft-${nextSeq}`,
        draftSeq: nextSeq,
        claimedSessionId: undefined,
      });
    }
  }

  const claimSession = useCallback((id: string) => {
    setViewState((prev) => ({ ...prev, claimedSessionId: id }));
  }, []);

  if (sessionId && sessionQuery.error) {
    return (
      <div className="grid h-full place-items-center p-4">
        <EmptyState
          icon={<MessageSquareOff className="size-6" />}
          title="对话不存在或已被删除"
          action={
            <Button type="button" onClick={() => navigate('/chat')}>
              新建对话
            </Button>
          }
        />
      </div>
    );
  }

  return (
    <ChatConversation
      key={viewState.key}
      routeSessionId={sessionId}
      session={sessionQuery.data}
      onClaimSession={claimSession}
    />
  );
}

function ChatConversation({
  routeSessionId,
  session,
  onClaimSession,
}: {
  routeSessionId?: string;
  session?: Session;
  onClaimSession: (sessionId: string) => void;
}) {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const tabs = useWorkspaceTabs();

  const { data: defaultAgent } = useDefaultAgent();
  const { data: employees = [] } = useChatAgents();
  const { data: skills = [] } = useChatSkills();
  const { data: projects = [] } = useProjects(false);
  const projectCache = useProjectCache();
  const sessionModels = useSessionModels();
  const menuFor = useConversationMenu();

  const rawInitialMention = Number(searchParams.get('mention'));
  const initialMentionId =
    Number.isInteger(rawInitialMention) && rawInitialMention > 0 ? rawInitialMention : undefined;
  const queryProjectId = searchParams.get('project') || null;
  const [mentionedAgentIds, setMentionedAgentIds] = useState<number[]>(() =>
    initialMentionId ? [initialMentionId] : [],
  );
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [pendingDraft, setPendingDraft] = useState<PendingDraft | null>(null);
  const [draftModelId, setDraftModelId] = useState<number>();
  const [thinkingMode, setThinkingMode] = useState<ThinkingMode>('auto');
  const [draftProjectId, setDraftProjectId] = useState<string | null>(queryProjectId);
  const [lastQueryProjectId, setLastQueryProjectId] = useState<string | null>(queryProjectId);
  const { openProjectDrawer } = useChatLayout();

  if (queryProjectId !== lastQueryProjectId) {
    setLastQueryProjectId(queryProjectId);
    setDraftProjectId(queryProjectId);
  }

  const effectiveSession = session ?? pendingDraft?.session ?? undefined;
  const effectiveSessionId = routeSessionId ?? effectiveSession?.id;
  const annotationScope = chatAnnotationScope(effectiveSessionId);
  const draftAnnotations = useScopeDraftAnnotations(annotationScope);
  const turns = useTurns(effectiveSessionId);
  const sessionFilesQuery = useSessionFiles(effectiveSessionId);
  const subagentsQuery = useSessionSubagents(effectiveSessionId);
  const viewportRef = useRef<HTMLDivElement>(null);
  const unmountedRef = useRef(false);
  const rewindingRef = useRef(false);

  useEffect(() => {
    unmountedRef.current = false;
    return () => {
      unmountedRef.current = true;
    };
  }, []);

  const hasLoadedTurns = Boolean(turns.data && turns.data.length > 0);
  const activeDraft = hasLoadedTurns ? null : pendingDraft;

  const usableModels = sessionModels.data?.filter((m) => m.selectable);
  const selectedDraftProject = draftProjectId
    ? projects.find((p) => p.id === draftProjectId)
    : undefined;
  const projectDefaultModelId =
    selectedDraftProject?.default_model_id &&
    usableModels?.some((m) => m.id === selectedDraftProject.default_model_id)
      ? selectedDraftProject.default_model_id
      : undefined;
  const chatDefaultModelId =
    usableModels?.find((m) => m.default_slots.includes('chat_default'))?.id ??
    usableModels?.[0]?.id;
  const agentDefaultModelId =
    defaultAgent?.default_model_id &&
    usableModels?.some((m) => m.id === defaultAgent.default_model_id)
      ? defaultAgent.default_model_id
      : chatDefaultModelId;
  const draftSelectedModel = draftModelId ?? projectDefaultModelId ?? agentDefaultModelId;
  const activeModelId = effectiveSession
    ? (effectiveSession.model_id ?? agentDefaultModelId)
    : draftSelectedModel;
  const activeModel = sessionModels.data?.find((m) => m.id === activeModelId);
  const thinkingCaps = useMemo(() => modelThinkingCapabilities(activeModel), [activeModel]);
  const effectiveThinkingMode = normalizeThinkingMode(thinkingMode, thinkingCaps);
  const submittedThinkingMode = toRunThinkingMode(thinkingMode, thinkingCaps);

  const history = useMemo(
    () => (hasLoadedTurns ? turns.data! : activeDraft ? [activeDraft.turn] : NO_TURNS),
    [activeDraft, hasLoadedTurns, turns.data],
  );
  const last = history.at(-1)?.reply;
  const currentProjectId = effectiveSession?.project_id;
  const activeTurn = useMemo(
    () => history.find((t) => !terminalStates.has(t.reply.state)),
    [history],
  );
  const refreshProjectFiles = useMemo(
    () => (currentProjectId ? () => projectCache.refreshProjectFiles(currentProjectId) : undefined),
    [currentProjectId, projectCache],
  );
  const { send, decide, cancel } = useLiveRun(
    effectiveSessionId,
    activeTurn?.runId,
    refreshProjectFiles,
  );

  const liveRunning = useRunning(effectiveSessionId);
  const liveSubmitting = useSessionSubmitting(effectiveSessionId);
  // 仅订阅粗粒度运行状态切片，避免主回答与并行 AI员工流式逐字增量触发整页重渲染
  const liveSlice = useRunObservations(
    useShallow((s) => {
      const reply = effectiveSessionId ? readSessionReply(s, effectiveSessionId) : undefined;
      let subagentsMetaKey = '';
      if (reply?.subagents.length) {
        for (const sub of reply.subagents) {
          subagentsMetaKey += `${sub.id}|${sub.threadId}|${sub.state}|${sub.interruptKind ?? ''}|${sub.failureCode ?? ''}|${sub.name}|${sub.calls.length}|${sub.workspaceMode}|${sub.executionMode ?? ''};`;
        }
      }
      return {
        runId: reply?.runId,
        state: reply?.state,
        interruptKind: reply?.interruptKind,
        approval: reply?.approval,
        taskList: reply?.taskList,
        subagentsMetaKey,
      };
    }),
  );
  const liveRunId = liveSlice.runId;
  const pendingApproval = liveSlice.approval;
  const liveTaskList = liveSlice.taskList;
  const liveSubagents = useMemo(() => {
    if (!effectiveSessionId || !liveSlice.subagentsMetaKey) return undefined;
    return readSessionReply(useRunObservations.getState(), effectiveSessionId)?.subagents;
  }, [effectiveSessionId, liveSlice.subagentsMetaKey]);
  const activeTaskList = liveTaskList?.items?.length
    ? liveTaskList
    : last?.taskList?.items?.length
      ? last.taskList
      : undefined;
  const running = liveRunning || Boolean(activeDraft && !activeDraft.session);

  const activeRunningRunId =
    liveSlice.runId && liveSlice.state && !terminalStates.has(liveSlice.state)
      ? liveSlice.runId
      : activeTurn?.runId;
  const activeRunState =
    liveSlice.runId && liveSlice.state && !terminalStates.has(liveSlice.state)
      ? liveSlice.state
      : activeTurn?.reply.state;
  const canSteerActive = Boolean(
    activeRunningRunId &&
    activeRunState &&
    !terminalStates.has(activeRunState) &&
    activeRunState !== 'cancel_requested',
  );

  const dockedQueuedTurns = useMemo(
    () =>
      history.filter(
        (t) =>
          t.reply.state === 'queued' &&
          t.runId !== activeRunningRunId &&
          !t.question.handoffFromRunId &&
          !t.reply.handoffFromRunId &&
          processSteps(t.reply).length === 0 &&
          !answerOf(t.reply).trim(),
      ),
    [activeRunningRunId, history],
  );
  const hiddenQueuedRunIds = useMemo(
    () =>
      dockedQueuedTurns.length > 0 ? new Set(dockedQueuedTurns.map((t) => t.runId)) : EMPTY_RUN_IDS,
    [dockedQueuedTurns],
  );
  const queuedDockItems = useMemo<QueuedDockItem[]>(
    () =>
      dockedQueuedTurns.map((t) => {
        const hasAttachments = t.question.attachments.length > 0;
        return {
          id: t.runId,
          text: t.question.content,
          version: t.reply.version,
          attachmentCount: t.question.attachments.length,
          canEdit: true,
          canSendNow: canSteerActive && !hasAttachments,
          sendNowDisabledReason: hasAttachments
            ? '含附件的排队消息暂不支持插话立即发送'
            : '当前轮次状态不支持插话，稍后将自动开始',
        };
      }),
    [canSteerActive, dockedQueuedTurns],
  );

  const handleRefreshQueued = useCallback(
    () =>
      effectiveSessionId
        ? Promise.all([cache.refreshSession(effectiveSessionId), cache.refreshConversations()])
        : Promise.resolve(),
    [cache, effectiveSessionId],
  );

  const handleCancelQueued = useCallback(
    async (item: QueuedDockItem) => {
      if (!effectiveSessionId) return;
      try {
        await runApi.cancel(item.id);
        await handleRefreshQueued();
        toast.success('已取消排队');
      } catch (error) {
        await handleRefreshQueued();
        toast.error(error instanceof Error ? error.message : '取消排队失败');
      }
    },
    [effectiveSessionId, handleRefreshQueued],
  );

  const handleSendQueuedNow = useCallback(
    async (item: QueuedDockItem) => {
      if (!effectiveSessionId) return;
      const current = liveRunOf(effectiveSessionId);
      const targetRunId =
        current && !terminalStates.has(current.state) && current.state !== 'cancel_requested'
          ? current.runId
          : activeTurn &&
              !terminalStates.has(activeTurn.reply.state) &&
              activeTurn.reply.state !== 'cancel_requested' &&
              activeTurn.runId !== item.id
            ? activeTurn.runId
            : null;
      if (!targetRunId) {
        await handleRefreshQueued();
        toast.info('当前轮次已结束，排队消息将自动开始');
        return;
      }
      try {
        await runApi.steer(targetRunId, item.text, 'asap');
        try {
          await runApi.cancel(item.id);
        } catch {
          // 排队运行若已抢先启动则忽略取消错误，交由刷新同步状态
        }
        await handleRefreshQueued();
        toast.success('已立即插话发送');
      } catch (error) {
        await handleRefreshQueued();
        toast.error(error instanceof Error ? error.message : '立即发送失败');
      }
    },
    [activeTurn, effectiveSessionId, handleRefreshQueued],
  );

  const mergedSubagents = useMemo(
    () => mergeLiveSubagents(subagentsQuery.data ?? [], liveSubagents ?? []),
    [subagentsQuery.data, liveSubagents],
  );
  const isWaitingDelegation = Boolean(
    liveSlice.state &&
    !terminalStates.has(liveSlice.state) &&
    liveSlice.interruptKind === 'delegation',
  );
  const hasSharedActiveSubagent = mergedSubagents.some(
    (s) => !terminalStates.has(s.latest_state) && s.workspace_mode === 'shared',
  );
  const canContinueWhileDelegating = Boolean(
    effectiveSession &&
    !effectiveSession.archived &&
    isWaitingDelegation &&
    !hasSharedActiveSubagent,
  );
  const subagentsByThreadId = useMemo(
    () => new Map(mergedSubagents.map((item) => [item.thread_id, item])),
    [mergedSubagents],
  );
  const subagentAggregate = useMemo(
    () => aggregateSubagentStatus(mergedSubagents),
    [mergedSubagents],
  );

  const hasActiveSubagents = mergedSubagents.some((s) => !terminalStates.has(s.latest_state));
  const isSubagentsDrawerVisible = tabs.open && tabs.section === 'subagents';
  const blackboardQuery = useSessionBlackboard(effectiveSessionId, {
    liveRunning,
    pollWhenIdle: hasActiveSubagents || isSubagentsDrawerVisible,
  });
  const effectiveBlackboard = blackboardQuery.data ?? null;

  const subagentRunIdKey = useRunObservations((s) => {
    if (!effectiveSessionId) return '';
    let key = '';
    for (const [bindKey, binding] of Object.entries(s.bindings)) {
      if (bindKey.startsWith('thread:') && binding.scope === effectiveSessionId) {
        key += key ? `,${binding.runId}` : binding.runId;
      }
    }
    return key;
  });
  const activeTrackedRunIds = useMemo(() => {
    const ids = new Set<string>();
    if (liveRunning) {
      for (const s of liveSubagents ?? []) ids.add(s.id);
    }
    if (subagentRunIdKey) {
      for (const id of subagentRunIdKey.split(',')) ids.add(id);
    }
    return ids.size > 0 ? ids : EMPTY_RUN_IDS;
  }, [liveRunning, liveSubagents, subagentRunIdKey]);
  useBackgroundSubagents(effectiveSessionId, subagentsQuery.data, activeTrackedRunIds);

  const isNewChat = !effectiveSessionId && !activeDraft;
  const uploads = useMemo(
    () =>
      sessionFilesQuery.data !== undefined
        ? sessionFilesQuery.data.filter((f) => f.source === 'upload').map(fileRefOf)
        : uniqueFiles(history.flatMap((t) => t.question.attachments)),
    [history, sessionFilesQuery.data],
  );
  const generated = useMemo(
    () =>
      sessionFilesQuery.data !== undefined
        ? sessionFilesQuery.data.filter((f) => f.source === 'generated').map(fileRefOf)
        : uniqueFiles(history.flatMap((t) => t.reply.artifacts)),
    [history, sessionFilesQuery.data],
  );
  const latestGeneratedByName = useMemo(
    () => new Map(generated.map((f) => [f.filename, f])),
    [generated],
  );
  const uploadIds = useMemo(() => new Set(uploads.map((f) => f.artifact_id)), [uploads]);
  const activeResolvedFileId = useMemo(() => {
    if (!tabs.activeFileId) return undefined;
    const activeTab = tabs.dynamicTabs.find(
      (t) => t.kind === 'file' && t.file.artifact_id === tabs.activeFileId,
    );
    if (!activeTab || activeTab.kind !== 'file' || uploadIds.has(activeTab.file.artifact_id)) {
      return tabs.activeFileId;
    }
    return latestGeneratedByName.get(activeTab.file.filename)?.artifact_id ?? tabs.activeFileId;
  }, [latestGeneratedByName, tabs.activeFileId, tabs.dynamicTabs, uploadIds]);

  const changeModel = useCallback(
    async (modelId: number) => {
      const nextCaps = modelThinkingCapabilities(sessionModels.data?.find((m) => m.id === modelId));
      if (!effectiveSession) {
        setDraftModelId(modelId);
        setThinkingMode((prev) => normalizeThinkingMode(prev, nextCaps));
        return;
      }
      try {
        cache.putSession(await sessionApi.update(effectiveSession, { model_id: modelId }));
        setThinkingMode((prev) => normalizeThinkingMode(prev, nextCaps));
      } catch (error) {
        void cache.refreshSession(effectiveSession.id);
        toast.error((error as Error).message);
      }
    },
    [cache, effectiveSession, sessionModels.data],
  );

  const sendFirst = useCallback(
    async (input: ChatInput, files: FileRef[], annotationOuts: ArtifactAnnotationOut[] = []) => {
      const titleSource = input.text.trim() || buildAnnotationFallbackSummary(annotationOuts);
      const title = titleSource.slice(0, TITLE_LENGTH);
      const questionId = randomUuid();
      const draftRunId = randomUuid();
      const mentioned = employees
        .filter((e) => (input.mentionedAgentIds ?? []).includes(e.id))
        .map((e) => ({ id: e.id, name: e.name }));
      const directAgent =
        mentioned.length === 1 ? { agentId: mentioned[0].id, agentName: mentioned[0].name } : {};
      const elapsedAnchor = createElapsedAnchor(0);
      const optimisticTurn: Turn = {
        runId: draftRunId,
        question: {
          id: questionId,
          content: input.text,
          attachments: files,
          annotations: annotationOuts,
          mentionedAgents: mentioned,
          createTime: new Date().toISOString(),
        },
        reply: { ...emptyReply(draftRunId), ...directAgent, elapsedAnchor },
      };

      setPendingDraft({ session: null, title, turn: optimisticTurn });

      try {
        const created = await sessionApi.create(title, input.modelId ?? null, draftProjectId);
        const stream = await submitMessage(created.id, input, {
          expectedVersion: created.version,
        });
        if (input.files.length > 0) {
          void cache.refreshFiles(created.id);
        }
        if (draftProjectId) {
          void projectCache.refreshAll();
        }
        useAnnotationDraftStore
          .getState()
          .migrateScope(chatAnnotationScope(null), chatAnnotationScope(created.id));
        void trackRun(
          created.id,
          { ...emptyReply(stream.runId), ...directAgent, elapsedAnchor },
          stream,
          {
            onFinish: () =>
              Promise.all([
                cache.refreshSession(created.id),
                cache.refreshConversations(),
                projectCache.refreshAll(),
              ]),
            onResource: () => {
              void cache.refreshFiles(created.id);
              void projectCache.refreshAll();
            },
            onSubagentChange: () => void cache.refreshSubagents(created.id),
            onBlackboard: (snapshot) => cache.putBlackboard(created.id, snapshot),
          },
        );
        const submittedSession: Session = { ...created, version: created.version + 1 };
        cache.putSession(submittedSession);
        if (!unmountedRef.current) {
          setMentionedAgentIds([]);
          setSelectedSkillIds([]);
          setPendingDraft((prev) =>
            prev
              ? {
                  ...prev,
                  session: submittedSession,
                  title: submittedSession.title,
                  turn: {
                    ...prev.turn,
                    runId: stream.runId,
                    reply: { ...prev.turn.reply, runId: stream.runId },
                  },
                }
              : prev,
          );
          onClaimSession(created.id);
          void navigate(`/chat/${created.id}`);
        }
        void Promise.all([cache.refreshConversations(), projectCache.refreshAll()]);
      } catch (error) {
        if (!unmountedRef.current) setPendingDraft(null);
        throw error;
      }
    },
    [cache, draftProjectId, employees, navigate, onClaimSession, projectCache],
  );

  const handleNewMessage = useCallback(
    async (input: ChatInput, files: FileRef[], annotationOuts: ArtifactAnnotationOut[] = []) => {
      if (effectiveSessionId) {
        const mentioned = employees
          .filter((e) => (input.mentionedAgentIds ?? []).includes(e.id))
          .map((e) => ({ id: e.id, name: e.name }));
        await send(input, files, mentioned, annotationOuts);
        if (!unmountedRef.current) {
          setMentionedAgentIds([]);
          setSelectedSkillIds([]);
        }
      } else {
        await sendFirst(input, files, annotationOuts);
      }
    },
    [effectiveSessionId, employees, send, sendFirst],
  );

  const sendAnnotationsDirect = useCallback(
    async (items: ArtifactAnnotationOut[], { clearDrafts }: { clearDrafts: boolean }) => {
      if (effectiveSession?.archived) {
        toast.info('当前对话已归档，请取消归档后再发送批注');
        throw new Error('当前对话已归档');
      }
      const normalizedInput: ChatInput = {
        text: '',
        modelId: effectiveSession ? (effectiveSession.model_id ?? undefined) : draftSelectedModel,
        files: [],
        annotations: toAnnotationPayload(items),
        mentionedAgentIds: mentionedAgentIds.length > 0 ? mentionedAgentIds : undefined,
        skillIds: selectedSkillIds.length > 0 ? selectedSkillIds : undefined,
        thinkingMode: submittedThinkingMode,
      };
      await handleNewMessage(normalizedInput, [], items);
      if (clearDrafts) {
        useAnnotationDraftStore.getState().clearScope(annotationScope);
      }
    },
    [
      annotationScope,
      draftSelectedModel,
      effectiveSession,
      handleNewMessage,
      mentionedAgentIds,
      selectedSkillIds,
      submittedThinkingMode,
    ],
  );
  useRegisterAnnotationSender(annotationScope, sendAnnotationsDirect);

  const resend = useCallback(
    async (turn: Turn, text?: string) => {
      if (!effectiveSession || rewindingRef.current) return;
      if (effectiveSession.archived) {
        toast.info('当前对话已归档，请取消归档后再操作');
        return;
      }
      if (!canRewindTurn(turn)) {
        toast.info('分叉继承的历史消息不支持原地回退');
        return;
      }
      if (isBusy(effectiveSession.id)) {
        toast.info('请等待当前回答完成');
        return;
      }

      rewindingRef.current = true;
      try {
        const currentVersion =
          cache.sessionVersion(effectiveSession.id) ?? effectiveSession.version;
        let res: SessionRewindResult;
        try {
          res = await sessionApi.rewind(
            { id: effectiveSession.id, version: currentVersion },
            turn.runId,
          );
        } catch (error) {
          if (error instanceof ApiError && error.status === 412) {
            void cache.refreshSession(effectiveSession.id);
            toast.error('对话状态已变化，已自动刷新，请重试');
            return;
          }
          if (error instanceof ApiError && error.status === 409) {
            void cache.refreshSession(effectiveSession.id);
          }
          toast.error(error instanceof Error ? error.message : '回退对话失败，请重试');
          return;
        }

        cache.applyRewind(res);
        void refreshProjectFiles?.();
        if (res.workspace_preserved !== false) {
          toast.info('已回退该轮及后续对话上下文，工作区文件与已执行的外部工具操作不会被撤销');
        }

        try {
          await send(
            resendInput(turn, res.session.model_id, text, submittedThinkingMode),
            turn.question.attachments,
            turn.question.mentionedAgents,
          );
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '重新发送失败，请重试');
        }
      } finally {
        rewindingRef.current = false;
      }
    },
    [cache, effectiveSession, refreshProjectFiles, send, submittedThinkingMode],
  );

  const sendDisabled =
    Boolean(effectiveSession?.archived) ||
    Boolean(routeSessionId && !effectiveSession) ||
    liveSubmitting;

  const runtimeOptions = useMemo(
    () => ({
      sessionId: effectiveSessionId,
      turns: history,
      hiddenRunIds: hiddenQueuedRunIds,
      isLoading: Boolean(effectiveSessionId) && turns.isPending && !activeDraft,
      running: effectiveSessionId ? false : running,
      sendDisabled,
      modelId: effectiveSession ? effectiveSession.model_id : (draftSelectedModel ?? null),
      employees,
      skills,
      mentionedAgentIds,
      skillIds: selectedSkillIds,
      thinkingMode: submittedThinkingMode,
      onNew: handleNewMessage,
      onEdit: resend,
      onReload: (turn: Turn) => resend(turn),
      onCancel: cancel,
    }),
    [
      activeDraft,
      cancel,
      draftSelectedModel,
      effectiveSession,
      effectiveSessionId,
      employees,
      handleNewMessage,
      hiddenQueuedRunIds,
      history,
      mentionedAgentIds,
      resend,
      running,
      selectedSkillIds,
      sendDisabled,
      skills,
      submittedThinkingMode,
      turns.isPending,
    ],
  );

  const lastTurnId = history.at(-1)?.runId;
  const prevLastTurnRef = useRef<string | undefined>(lastTurnId);
  useEffect(() => {
    const prev = prevLastTurnRef.current;
    prevLastTurnRef.current = lastTurnId;
    if (lastTurnId && lastTurnId !== prev && liveRunId === lastTurnId) {
      viewportRef.current?.scrollTo({
        top: viewportRef.current.scrollHeight,
        behavior: 'smooth',
      });
    }
  }, [lastTurnId, liveRunId]);

  const jumpTo = useCallback((turn: Turn) => {
    const el = viewportRef.current;
    if (!el) return;
    const target = [...el.querySelectorAll<HTMLElement>('[data-turn-id]')].find(
      (node) => node.dataset.turnId === turn.runId,
    );
    if (!target) return;
    const top =
      target.getBoundingClientRect().top - el.getBoundingClientRect().top + el.scrollTop - 24;
    el.scrollTo({ top: Math.max(0, top), behavior: 'smooth' });
  }, []);

  const actions = useMemo<ChatActions>(
    () => ({
      sessionId: effectiveSessionId ?? '',
      annotationScope,
      agentName: defaultAgent?.name || '元贝助手',
      decide,
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
      openSubagent: tabs.openSubagent,
    }),
    [
      effectiveSessionId,
      annotationScope,
      defaultAgent?.name,
      decide,
      tabs.openPreview,
      tabs.openSubagent,
    ],
  );

  const modelOptions = useMemo<ModelOption[]>(
    () =>
      (sessionModels.data ?? []).map((m) => ({
        id: m.id,
        label: m.display_name,
        provider: m.provider_name || undefined,
        disabled: !m.selectable,
      })),
    [sessionModels.data],
  );

  const openCreateProjectDrawer = useCallback(() => {
    openProjectDrawer({
      onCreated: (created) => setDraftProjectId(created.id),
    });
  }, [openProjectDrawer]);

  const openCurrentProjectDrawer = useCallback(() => {
    if (!currentProjectId) return;
    openProjectDrawer({ projectId: currentProjectId });
  }, [currentProjectId, openProjectDrawer]);

  const openSiblingSession = useCallback(
    (targetSessionId: string) => {
      if (!targetSessionId || targetSessionId === effectiveSessionId) return;
      void navigate(`/chat/${targetSessionId}`);
    },
    [effectiveSessionId, navigate],
  );

  const headerMenu = useMemo(
    () => (effectiveSession ? menuFor(effectiveSession) : undefined),
    [effectiveSession, menuFor],
  );
  const blackboardTone = useMemo(
    () => (effectiveSessionId ? blackboardIndicatorTone(effectiveBlackboard) : undefined),
    [effectiveBlackboard, effectiveSessionId],
  );

  const composerTopState = useMemo<ChatComposerTopState>(
    () => ({
      annotationScope,
      pendingApproval,
      activeTaskList,
      subagents: mergedSubagents,
      activeSubagentThreadId: tabs.open ? tabs.activeSubagentThreadId : undefined,
      onOpenSubagent: tabs.openSubagent,
      onOpenSubagentList: tabs.openSubagents,
      queuedItems: queuedDockItems,
      onSendQueuedNow: handleSendQueuedNow,
      onCancelQueued: handleCancelQueued,
      onQueuedUpdated: handleRefreshQueued,
    }),
    [
      annotationScope,
      pendingApproval,
      activeTaskList,
      mergedSubagents,
      tabs.open,
      tabs.activeSubagentThreadId,
      tabs.openSubagent,
      tabs.openSubagents,
      queuedDockItems,
      handleSendQueuedNow,
      handleCancelQueued,
      handleRefreshQueued,
    ],
  );

  const composerState = useMemo<ChatComposerState>(
    () => ({
      defaultAgent,
      employees,
      mentionedAgentIds,
      onMentionIdsChange: setMentionedAgentIds,
      initialMentionId,
      skills,
      selectedSkillIds,
      onSkillIdsChange: setSelectedSkillIds,
      models: modelOptions,
      modelId: effectiveSession ? (effectiveSession.model_id ?? undefined) : draftSelectedModel,
      onModelChange: changeModel,
      thinkingCapabilities: thinkingCaps,
      thinkingMode: effectiveThinkingMode,
      onThinkingModeChange: setThinkingMode,
      thinkingDisabled:
        Boolean(effectiveSession?.archived) || (running && !canContinueWhileDelegating),
      running,
      isNewChat,
      projects,
      projectId: draftProjectId,
      onProjectChange: setDraftProjectId,
      onCreateProject: openCreateProjectDrawer,
    }),
    [
      defaultAgent,
      employees,
      mentionedAgentIds,
      initialMentionId,
      skills,
      selectedSkillIds,
      modelOptions,
      effectiveSession,
      draftSelectedModel,
      changeModel,
      thinkingCaps,
      effectiveThinkingMode,
      canContinueWhileDelegating,
      running,
      isNewChat,
      projects,
      draftProjectId,
      openCreateProjectDrawer,
    ],
  );

  const main = (
    <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <ChatHeader
        bordered={!isNewChat}
        title={isNewChat ? undefined : (effectiveSession?.title ?? activeDraft?.title)}
        projectName={!isNewChat ? effectiveSession?.project_name : null}
        onOpenProject={effectiveSession?.project_id ? openCurrentProjectDrawer : undefined}
        menu={headerMenu}
        subagentSummary={effectiveSessionId ? subagentAggregate : undefined}
        blackboardTone={blackboardTone}
        activeSection={tabs.section}
        workspaceOpen={tabs.open}
        onToggleSection={effectiveSessionId ? tabs.toggleSection : undefined}
        fileCount={uploads.length + generated.length}
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <Thread
          turnAnchor="bottom"
          autoFocus={isNewChat}
          allowEmptySend={draftAnnotations.length > 0}
          onEmptySend={
            draftAnnotations.length > 0 && !sendDisabled
              ? () =>
                  dispatchAnnotationsForScope(annotationScope, draftAnnotations, {
                    clearDrafts: true,
                  }).then(() => undefined)
              : undefined
          }
          cancelAction={
            effectiveSessionId && running ? { onCancel: () => void cancel() } : undefined
          }
          placeholder={
            effectiveSession?.archived
              ? '当前对话已归档，请取消归档后再发送消息'
              : draftAnnotations.length > 0
                ? `已暂存 ${draftAnnotations.length} 处批注，按 Enter 可直接发送，也可补充修订说明…`
                : isNewChat
                  ? '描述你想完成的任务，可通过 @AI员工 指定协作专家或 + 添加附件'
                  : canContinueWhileDelegating
                    ? 'AI员工正在执行，可直接发送消息继续对话…'
                    : running
                      ? queuedDockItems.length > 0
                        ? '继续输入将追加到排队列表，或点击上方「立即发送」插话引导…'
                        : '当前回答生成中，输入新问题可自动排队等待执行…'
                      : '继续提问，可通过 @AI员工 指定协作专家或 + 添加附件'
          }
          components={THREAD_COMPONENTS}
          viewportRef={viewportRef}
          overlay={
            isDesktop && !tabs.open && !isNewChat && !turns.isPending ? (
              <TurnNav turns={history} viewportRef={viewportRef} onJump={jumpTo} />
            ) : null
          }
        />
      </div>
    </section>
  );

  const renderWorkspace = () => (
    <Workspace
      tabs={tabs}
      fileCount={uploads.length + generated.length}
      subagentCount={mergedSubagents.length}
      filesRefreshing={sessionFilesQuery.isFetching}
      onRefreshFiles={
        effectiveSession ? () => void cache.refreshFiles(effectiveSession.id) : undefined
      }
      subagentsRefreshing={subagentsQuery.isFetching || blackboardQuery.isFetching}
      onRefreshSubagents={
        effectiveSession
          ? () => {
              void cache.refreshSubagents(effectiveSession.id);
              void cache.refreshBlackboard(effectiveSession.id);
            }
          : undefined
      }
      subagentsByThreadId={subagentsByThreadId}
      latestGeneratedByName={latestGeneratedByName}
      uploadIds={uploadIds}
      annotationScope={annotationScope}
      files={
        <Suspense fallback={null}>
          <SessionFiles
            uploads={uploads}
            generated={generated}
            selectedId={activeResolvedFileId}
            onPreview={actions.previewFile}
            onDownload={actions.downloadFile}
            onOpenSubagent={tabs.openSubagent}
          />
        </Suspense>
      }
      subagents={
        <Suspense fallback={null}>
          <SubagentList
            threads={mergedSubagents}
            selectedThreadId={tabs.activeSubagentThreadId}
            onOpenSubagent={tabs.openSubagent}
            blackboard={effectiveBlackboard}
            isProjectSession={Boolean(currentProjectId)}
            onOpenSession={openSiblingSession}
            onOpenFile={tabs.openPreview}
          />
        </Suspense>
      }
      renderSubagent={(threadId, title) =>
        effectiveSessionId ? (
          <Suspense fallback={null}>
            <SubagentTab
              key={threadId}
              sessionId={effectiveSessionId}
              threadId={threadId}
              fallbackTitle={title}
              sessionArchived={Boolean(effectiveSession?.archived)}
              mainRunActive={running}
              summary={subagentsByThreadId.get(threadId)}
              onBack={tabs.openSubagents}
            />
          </Suspense>
        ) : null
      }
      onDownload={actions.downloadFile}
    />
  );

  return (
    <SessionRuntimeProvider {...runtimeOptions}>
      <ChatActionsContext.Provider value={actions}>
        <ChatComposerContext.Provider value={composerState}>
          <ChatComposerTopContext.Provider value={composerTopState}>
            <WorkspaceSplitLayout
              open={Boolean(effectiveSession && tabs.open)}
              onCollapse={tabs.collapse}
              onExpand={effectiveSession ? tabs.expand : undefined}
              width={workspaceWidth}
              onWidthCommit={(next) => resizeChatPanel('workspace', next)}
              panelId="workspace"
              sheetTitle="对话工作区"
              sheetDescription="查看和预览当前对话的文件与交付物"
              main={main}
              renderDrawer={renderWorkspace}
            />
          </ChatComposerTopContext.Provider>
        </ChatComposerContext.Provider>
      </ChatActionsContext.Provider>
    </SessionRuntimeProvider>
  );
}

const EMPTY_RUN_IDS: ReadonlySet<string> = new Set();

function resendInput(
  { question }: Turn,
  modelId: number | null,
  text = question.content,
  thinkingMode?: ThinkingMode | null,
): ChatInput {
  return {
    text,
    modelId: modelId ?? undefined,
    files: question.attachments
      .filter((f) => f.available)
      .map((f) => ({ id: f.artifact_id, inContext: Boolean(f.included_in_context) })),
    mentionedAgentIds: question.mentionedAgents.map((a) => a.id),
    thinkingMode: thinkingMode ?? null,
  };
}
