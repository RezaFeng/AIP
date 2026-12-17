import { AssistantRuntimeProvider } from '@assistant-ui/react';
import { MessageSquareOff } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import {
  sessionApi,
  terminalStates,
  type FileRef,
  type Session,
  type SessionFile,
  type SessionRewindResult,
  type ThinkingMode,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import { breakpoints } from '@/app/breakpoints';
import { Thread } from '@/components/assistant-ui/elements/thread.aui';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from '@/components/ui/resizable';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { randomUuid } from '@/utils/id';
import { ChatActionsContext, type ChatActions } from './chatContext';
import { ChatHeader } from './ChatHeader';
import { ChatComposerContext, THREAD_COMPONENTS, type ChatComposerState } from './ChatThreadSlots';
import { useConversationMenu } from './conversationActions';
import { downloadFile } from './download';
import { useLiveRuns, useRunning, isBusy, trackRun } from './liveRuns';
import type { ModelOption } from './ModelPicker';
import { blackboardIndicatorTone } from './BlackboardPanel';
import { DeleteProjectDialog } from './projects/DeleteProjectDialog';
import { ProjectDrawer } from './projects/ProjectDrawer';
import { useProjectCache, useProjects } from './projects/queries';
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
import { canRewindTurn, emptyReply, type Turn } from './reply';
import { modelThinkingCapabilities, normalizeThinkingMode, toRunThinkingMode } from './reasoning';
import { SessionFiles } from './SessionFiles';
import { SubagentList } from './SubagentList';
import { useSubagentLiveRuns } from './subagentLiveRuns';
import { aggregateSubagentStatus, mergeLiveSubagents } from './subagentStatus';
import { SubagentTab } from './SubagentTab';
import { submitMessage, type ChatInput } from './submit';
import { TurnNav } from './TurnNav';
import { useBackgroundSubagents } from './useBackgroundSubagents';
import { useLiveRun } from './useLiveRun';
import { useWorkspaceTabs, Workspace } from './Workspace';
import { useYPointRuntime } from './yPointRuntime';

const TITLE_LENGTH = 30;
const NO_TURNS: Turn[] = [];
const BOTTOM_THRESHOLD = 80;
const CURRENT_OFFSET = 96;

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
  const { agentId, sessionId } = useParams<{ agentId?: string; sessionId?: string }>();
  const sessionQuery = useSession(sessionId);

  // 兼容旧版 /chat/:agentId/:sessionId 书签链接，静默规范化为 /chat/:sessionId
  useEffect(() => {
    if (agentId && sessionId) {
      void navigate(`/chat/${sessionId}`, { replace: true });
    }
  }, [agentId, sessionId, navigate]);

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

  if (sessionId) {
    if (sessionQuery.error) {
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
    if (!sessionQuery.data) return <SessionLoadingSkeleton />;
  }

  return (
    <ChatConversation
      key={viewState.key}
      session={sessionQuery.data}
      onClaimSession={claimSession}
    />
  );
}

function ChatConversation({
  session,
  onClaimSession,
}: {
  session?: Session;
  onClaimSession: (sessionId: string) => void;
}) {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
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

  const rawInitialMention = Number(searchParams.get('mention') || searchParams.get('agent'));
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
  const [projectDrawerOpen, setProjectDrawerOpen] = useState(false);
  const [projectDrawerId, setProjectDrawerId] = useState<string | undefined>();
  const [projectDrawerKey, setProjectDrawerKey] = useState(0);
  const [deletingProject, setDeletingProject] = useState<import('@/api/projects').Project | null>(
    null,
  );

  if (queryProjectId !== lastQueryProjectId) {
    setLastQueryProjectId(queryProjectId);
    setDraftProjectId(queryProjectId);
  }

  const effectiveSession = session ?? pendingDraft?.session ?? undefined;
  const effectiveSessionId = effectiveSession?.id;
  const turns = useTurns(effectiveSessionId);
  const sessionFilesQuery = useSessionFiles(effectiveSessionId);
  const subagentsQuery = useSessionSubagents(effectiveSessionId);
  const workspaceWidthRef = useRef(workspaceWidth);
  const viewportRef = useRef<HTMLDivElement>(null);
  const [atBottom, setAtBottom] = useState(true);
  const [current, setCurrent] = useState(0);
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
  const liveReply = useLiveRuns((s) =>
    effectiveSessionId ? s.runs[effectiveSessionId] : undefined,
  );
  const liveSubmitting = useLiveRuns((s) =>
    Boolean(effectiveSessionId && effectiveSessionId in s.submitting),
  );
  const liveRunId = liveReply?.runId;
  const pendingApproval = liveReply?.approval;
  const liveTaskList = liveReply?.taskList;
  const liveSubagents = liveReply?.subagents;
  const activeTaskList = liveTaskList?.items?.length
    ? liveTaskList
    : last?.taskList?.items?.length
      ? last.taskList
      : undefined;
  const running = liveRunning || Boolean(activeDraft && !activeDraft.session);

  const mergedSubagents = useMemo(
    () => mergeLiveSubagents(subagentsQuery.data ?? [], liveSubagents ?? []),
    [subagentsQuery.data, liveSubagents],
  );
  const isWaitingDelegation = Boolean(
    liveReply && !terminalStates.has(liveReply.state) && liveReply.interruptKind === 'delegation',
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

  const prevBlackboardStateRef = useRef<{
    sessionId?: string;
    fingerprint?: string;
    pendingInboxCount: number;
  }>({ sessionId: effectiveSessionId, pendingInboxCount: 0 });
  useEffect(() => {
    const prev = prevBlackboardStateRef.current;
    if (prev.sessionId !== effectiveSessionId) {
      prevBlackboardStateRef.current = {
        sessionId: effectiveSessionId,
        fingerprint: effectiveBlackboard?.fingerprint,
        pendingInboxCount: effectiveBlackboard?.pending_inbox_count ?? 0,
      };
      return;
    }
    if (!effectiveSessionId || !effectiveBlackboard) return;
    const nextFp = effectiveBlackboard.fingerprint;
    const nextPending = effectiveBlackboard.pending_inbox_count ?? 0;
    const changed = Boolean(prev.fingerprint && prev.fingerprint !== nextFp);
    const inboxConsumed = prev.pendingInboxCount > 0 && nextPending < prev.pendingInboxCount;
    prevBlackboardStateRef.current = {
      sessionId: effectiveSessionId,
      fingerprint: nextFp,
      pendingInboxCount: nextPending,
    };
    if (!running && (inboxConsumed || changed)) {
      void cache.refreshSession(effectiveSessionId);
    }
  }, [cache, effectiveBlackboard, effectiveSessionId, running]);

  const subagentLiveEntries = useSubagentLiveRuns((s) => s.entries);
  const activeTrackedRunIds = useMemo(() => {
    const ids = new Set<string>();
    if (liveRunning) {
      for (const s of liveSubagents ?? []) ids.add(s.id);
    }
    if (effectiveSessionId) {
      for (const entry of Object.values(subagentLiveEntries)) {
        if (entry.sessionId === effectiveSessionId) ids.add(entry.runId);
      }
    }
    return ids.size > 0 ? ids : EMPTY_RUN_IDS;
  }, [effectiveSessionId, liveRunning, liveSubagents, subagentLiveEntries]);
  useBackgroundSubagents(effectiveSessionId, subagentsQuery.data, activeTrackedRunIds);

  const isNewChat = !effectiveSession && !activeDraft;
  const uploads = useMemo(
    () =>
      sessionFilesQuery.data !== undefined
        ? sessionFilesQuery.data.filter((f) => f.source === 'upload').map(sessionFileToRef)
        : uniqueFiles(history.flatMap((t) => t.question.attachments)),
    [history, sessionFilesQuery.data],
  );
  const generated = useMemo(
    () =>
      sessionFilesQuery.data !== undefined
        ? sessionFilesQuery.data.filter((f) => f.source === 'generated').map(sessionFileToRef)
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
    async (input: ChatInput, files: FileRef[]) => {
      const title = input.text.slice(0, TITLE_LENGTH);
      const questionId = randomUuid();
      const draftRunId = randomUuid();
      const mentioned = employees
        .filter((e) => (input.mentionedAgentIds ?? []).includes(e.id))
        .map((e) => ({ id: e.id, name: e.name }));
      const directAgent =
        mentioned.length === 1 ? { agentId: mentioned[0].id, agentName: mentioned[0].name } : {};
      const optimisticTurn: Turn = {
        runId: draftRunId,
        question: {
          id: questionId,
          content: input.text,
          attachments: files,
          mentionedAgents: mentioned,
          createTime: new Date().toISOString(),
        },
        reply: { ...emptyReply(draftRunId), ...directAgent },
      };

      setPendingDraft({ session: null, title, turn: optimisticTurn });

      try {
        const created = await sessionApi.create(title, input.modelId ?? null, draftProjectId);
        const stream = await submitMessage(created.id, input, {
          expectedVersion: created.version,
        });
        void trackRun(
          created.id,
          { ...emptyReply(stream.runId), ...directAgent },
          stream,
          () =>
            Promise.all([
              cache.refreshSession(created.id),
              cache.refreshConversations(),
              projectCache.refreshAll(),
            ]),
          () => void cache.refreshSubagents(created.id),
          (snapshot) => cache.putBlackboard(created.id, snapshot),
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
        void Promise.all([
          cache.refreshSession(created.id),
          cache.refreshConversations(),
          projectCache.refreshAll(),
        ]);
      } catch (error) {
        if (!unmountedRef.current) setPendingDraft(null);
        throw error;
      }
    },
    [cache, draftProjectId, employees, navigate, onClaimSession, projectCache],
  );

  const handleNewMessage = useCallback(
    async (input: ChatInput, files: FileRef[]) => {
      if (effectiveSession) {
        await send(input);
        if (!unmountedRef.current) {
          setMentionedAgentIds([]);
          setSelectedSkillIds([]);
        }
      } else {
        await sendFirst(input, files);
      }
    },
    [effectiveSession, send, sendFirst],
  );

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
          await send(resendInput(turn, res.session.model_id, text, submittedThinkingMode));
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '重新发送失败，请重试');
        }
      } finally {
        rewindingRef.current = false;
      }
    },
    [cache, effectiveSession, refreshProjectFiles, send, submittedThinkingMode],
  );

  const runtime = useYPointRuntime({
    sessionId: effectiveSessionId,
    turns: history,
    isLoading: Boolean(effectiveSession) && turns.isPending && !activeDraft,
    running: effectiveSession ? false : running,
    sendDisabled: Boolean(effectiveSession?.archived) || liveSubmitting,
    modelId: effectiveSession ? effectiveSession.model_id : (draftSelectedModel ?? null),
    mentionedAgentIds,
    skillIds: selectedSkillIds,
    thinkingMode: submittedThinkingMode,
    onNew: handleNewMessage,
    onEdit: resend,
    onReload: (turn) => resend(turn),
    onCancel: cancel,
  });

  const trackCurrent = useCallback(() => {
    const el = viewportRef.current;
    if (!el) return;
    setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < BOTTOM_THRESHOLD);
    const line = el.getBoundingClientRect().top + CURRENT_OFFSET;
    const markers = el.querySelectorAll<HTMLElement>('[data-turn-index]');
    const index = [...markers].findLastIndex((node) => node.getBoundingClientRect().top <= line);
    setCurrent(Math.max(0, index));
  }, []);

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
      agentName: defaultAgent?.name || '元贝助手',
      decide,
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
      openSubagent: tabs.openSubagent,
    }),
    [effectiveSessionId, defaultAgent?.name, decide, tabs.openPreview, tabs.openSubagent],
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
    setProjectDrawerId(undefined);
    setProjectDrawerKey((k) => k + 1);
    setProjectDrawerOpen(true);
  }, []);

  const openCurrentProjectDrawer = useCallback(() => {
    if (!currentProjectId) return;
    setProjectDrawerId(currentProjectId);
    setProjectDrawerKey((k) => k + 1);
    setProjectDrawerOpen(true);
  }, [currentProjectId]);

  const openSiblingSession = useCallback(
    (targetSessionId: string) => {
      if (!targetSessionId || targetSessionId === effectiveSessionId) return;
      void navigate(`/chat/${targetSessionId}`);
    },
    [effectiveSessionId, navigate],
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
      pendingApproval,
      activeTaskList,
      subagents: mergedSubagents,
      activeSubagentThreadId: tabs.open ? tabs.activeSubagentThreadId : undefined,
      onOpenSubagent: tabs.openSubagent,
      onOpenSubagentList: tabs.openSubagents,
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
      pendingApproval,
      activeTaskList,
      mergedSubagents,
      tabs.open,
      tabs.activeSubagentThreadId,
      tabs.openSubagent,
      tabs.openSubagents,
    ],
  );

  const main = (
    <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <ChatHeader
        bordered={!isNewChat}
        title={isNewChat ? undefined : (effectiveSession?.title ?? activeDraft?.title)}
        projectName={!isNewChat ? effectiveSession?.project_name : null}
        onOpenProject={effectiveSession?.project_id ? openCurrentProjectDrawer : undefined}
        menu={effectiveSession ? menuFor(effectiveSession) : undefined}
        subagentSummary={effectiveSession ? subagentAggregate : undefined}
        blackboardTone={effectiveSession ? blackboardIndicatorTone(effectiveBlackboard) : undefined}
        activeSection={tabs.section}
        workspaceOpen={tabs.open}
        onToggleSection={effectiveSession ? tabs.toggleSection : undefined}
        fileCount={uploads.length + generated.length}
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <Thread
          turnAnchor="bottom"
          autoFocus={isNewChat}
          cancelAction={effectiveSession && running ? { onCancel: () => void cancel() } : undefined}
          placeholder={
            effectiveSession?.archived
              ? '当前对话已归档，请取消归档后再发送消息'
              : isNewChat
                ? '描述你想完成的任务，可通过 @AI员工 指定协作专家或 + 添加附件'
                : canContinueWhileDelegating
                  ? '协作成员正在执行，可直接发送消息继续对话…'
                  : running
                    ? '当前回答生成中，输入新问题可自动排队等待执行…'
                    : '继续提问，可通过 @AI员工 指定协作专家或 + 添加附件'
          }
          components={THREAD_COMPONENTS}
          viewportRef={viewportRef}
          onViewportScroll={trackCurrent}
          overlay={
            isDesktop && !tabs.open && !isNewChat && !turns.isPending ? (
              <TurnNav
                turns={history}
                current={atBottom ? history.length - 1 : current}
                onJump={jumpTo}
              />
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
      files={
        <SessionFiles
          uploads={uploads}
          generated={generated}
          selectedId={activeResolvedFileId}
          onPreview={actions.previewFile}
          onDownload={actions.downloadFile}
          onOpenSubagent={tabs.openSubagent}
        />
      }
      subagents={
        <SubagentList
          threads={mergedSubagents}
          selectedThreadId={tabs.activeSubagentThreadId}
          onOpenSubagent={tabs.openSubagent}
          blackboard={effectiveBlackboard}
          isProjectSession={Boolean(currentProjectId)}
          onOpenSession={openSiblingSession}
          onOpenFile={tabs.openPreview}
        />
      }
      renderSubagent={(threadId, title) =>
        effectiveSessionId ? (
          <SubagentTab
            key={threadId}
            sessionId={effectiveSessionId}
            threadId={threadId}
            fallbackTitle={title}
            sessionArchived={Boolean(effectiveSession?.archived)}
            mainRunActive={running}
            summary={subagentsByThreadId.get(threadId)}
            liveSubagent={(liveSubagents ?? []).find((s) => s.threadId === threadId)}
            onBack={tabs.openSubagents}
          />
        ) : null
      }
      onDownload={actions.downloadFile}
    />
  );

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <ChatActionsContext.Provider value={actions}>
        <ChatComposerContext.Provider value={composerState}>
          {isDesktop ? (
            <ResizablePanelGroup
              orientation="horizontal"
              className="h-full min-h-0"
              onLayoutChanged={() => {
                if (tabs.open) resizeChatPanel('workspace', workspaceWidthRef.current);
              }}
            >
              <ResizablePanel id="chat-main" minSize={480} style={{ overflow: 'hidden' }}>
                {main}
              </ResizablePanel>
              {effectiveSession && tabs.open && (
                <>
                  <ResizableHandle />
                  <ResizablePanel
                    id="workspace"
                    defaultSize={workspaceWidth}
                    minSize={360}
                    style={{ overflow: 'hidden' }}
                    onResize={(size) => {
                      workspaceWidthRef.current = size.inPixels;
                    }}
                  >
                    {renderWorkspace()}
                  </ResizablePanel>
                </>
              )}
            </ResizablePanelGroup>
          ) : (
            <>
              {main}
              {effectiveSession && (
                <Sheet open={tabs.open} onOpenChange={(next) => !next && tabs.collapse()}>
                  <SheetContent
                    side="right"
                    showCloseButton={false}
                    className={
                      isTablet
                        ? 'w-full gap-0 p-0 sm:max-w-[min(720px,92vw)]'
                        : 'w-full max-w-full gap-0 p-0 sm:max-w-full'
                    }
                  >
                    <SheetTitle className="sr-only">对话工作区</SheetTitle>
                    <SheetDescription className="sr-only">
                      查看和预览当前对话的文件与交付物
                    </SheetDescription>
                    {renderWorkspace()}
                  </SheetContent>
                </Sheet>
              )}
            </>
          )}
          <ProjectDrawer
            open={projectDrawerOpen}
            projectId={projectDrawerId}
            sessionKey={projectDrawerKey}
            onOpenChange={setProjectDrawerOpen}
            onCreated={(created) => setDraftProjectId(created.id)}
            onRequestDelete={setDeletingProject}
          />
          <DeleteProjectDialog
            project={deletingProject}
            onClose={() => setDeletingProject(null)}
            onDeleted={(project, deletedSessions) => {
              if (draftProjectId === project.id) setDraftProjectId(null);
              if (deletedSessions && effectiveSession?.project_id === project.id) {
                void navigate('/chat');
              }
            }}
          />
        </ChatComposerContext.Provider>
      </ChatActionsContext.Provider>
    </AssistantRuntimeProvider>
  );
}

function SessionLoadingSkeleton() {
  return (
    <div className="mx-auto flex w-full max-w-[calc(var(--nw-content-width)+32px)] flex-col gap-6 px-4 pt-6 pb-8">
      <Skeleton className="ml-auto h-11 w-[min(340px,80%)] rounded-2xl" />
      <div className="flex items-start gap-3">
        <Skeleton className="size-7 shrink-0 rounded-lg" />
        <div className="flex flex-1 flex-col gap-2">
          <Skeleton className="h-4 w-1/3" />
          <Skeleton className="h-4 w-full" />
          <Skeleton className="h-4 w-5/6" />
          <Skeleton className="h-4 w-2/3" />
        </div>
      </div>
    </div>
  );
}

const EMPTY_RUN_IDS: ReadonlySet<string> = new Set();

function sessionFileToRef(item: SessionFile): FileRef {
  return {
    artifact_id: item.artifact_id,
    filename: item.filename,
    media_type: item.media_type,
    byte_size: item.byte_size,
    available: item.available,
    visibility: item.visibility,
    producer_name: item.producer_name,
    producer_thread_id: item.producer_thread_id,
    version_count: item.version_count,
  };
}

const uniqueFiles = (files: FileRef[]) => [
  ...new Map(files.map((f) => [f.artifact_id, f])).values(),
];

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
