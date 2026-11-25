import { AssistantRuntimeProvider } from '@assistant-ui/react';
import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { AlertTriangle, MessageSquareOff, Sparkles } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { sessionApi, terminalStates, type FileRef, type Session } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from '@/components/ui/resizable';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { randomUuid } from '@/utils/id';
import { ApprovalCard } from './ApprovalCard';
import { isAssistant } from './assistant';
import { ChatActionsContext, type ChatActions } from './chatContext';
import { ChatHeader } from './ChatHeader';
import { ComposerStartControls } from './Composer';
import { useConversationMenu } from './conversationActions';
import { downloadFile } from './download';
import { isBusy, trackRun, useLiveRuns, useRunning } from './liveRuns';
import { YPointAssistantMessage, YPointUserMessage } from './MessageList';
import { ModelPicker, type ModelOption } from './ModelPicker';
import {
  useAvailableModels,
  useChatAgents,
  useChatCache,
  useSession,
  useSessionModels,
  useTurns,
  type AgentSummary,
} from './queries';
import { emptyReply, type Approval, type Turn } from './reply';
import { ScrollToBottom } from './ScrollToBottom';
import { SessionFiles } from './SessionFiles';
import { submitMessage, type ChatInput } from './submit';
import { TurnNav } from './TurnNav';
import { useLiveRun } from './useLiveRun';
import { useWorkspaceTabs, Workspace } from './Workspace';
import { useYPointRuntime } from './yPointRuntime';

/** 新会话默认标题截取长度。 */
const TITLE_LENGTH = 30;

/** 历史尚未加载时的空轮次，保持引用不变。 */
const NO_TURNS: Turn[] = [];

/** 离底部小于该距离时，提问导航高亮最新一轮。 */
const BOTTOM_THRESHOLD = 80;

/** 提问顶部越过视口顶部下方这段距离，即视为进入该轮（跳转后提问停在顶部，正好落在线内）。 */
const CURRENT_OFFSET = 96;

interface ChatComposerState {
  agent?: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  running: boolean;
  isNewChat: boolean;
  pendingApproval?: Approval;
}

const ChatComposerContext = createContext<ChatComposerState>({
  models: [],
  onModelChange: () => undefined,
  running: false,
  isNewChat: false,
});

function ChatWelcome() {
  const { agent, isNewChat } = useContext(ChatComposerContext);
  if (!isNewChat || !agent) return null;

  return (
    <div className="mb-6 flex flex-col items-center gap-3 px-2 text-center">
      <h2 className="flex max-w-full items-center justify-center gap-2 text-xl font-semibold text-foreground sm:gap-2.5 sm:text-2xl">
        <Sparkles className="size-6 shrink-0 text-primary sm:size-7" />
        <span>{isAssistant(agent) ? '嗨，我是你的专属AI' : agent.name}</span>
      </h2>
      {!isAssistant(agent) && (agent.welcome_message || agent.description) && (
        <p className="max-w-lg text-sm text-muted-foreground">
          {agent.welcome_message || agent.description}
        </p>
      )}
    </div>
  );
}

function SessionScrollToBottom() {
  const { running } = useContext(ChatComposerContext);
  return <ScrollToBottom hasNew={running} />;
}

function SessionComposerTop() {
  const { pendingApproval } = useContext(ChatComposerContext);
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);

  return (
    <AnimatePresence initial={false}>
      {pendingApproval && (
        <motion.div
          key={pendingApproval.id}
          initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
          animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
          exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
          transition={popTransition}
          className="relative z-10 mb-2.5 origin-bottom"
        >
          <ApprovalCard approval={pendingApproval} />
        </motion.div>
      )}
    </AnimatePresence>
  );
}

function SessionComposerStart() {
  const { agent, isNewChat } = useContext(ChatComposerContext);
  if (!agent) return null;
  return <ComposerStartControls agent={agent} showWorkspace={isNewChat} />;
}

function SessionComposerEnd() {
  const { agent, models, modelId, onModelChange, running } = useContext(ChatComposerContext);
  if (!agent) return null;
  return (
    <ModelPicker
      agent={agent}
      models={models}
      modelId={modelId}
      onModelChange={onModelChange}
      disabled={running}
    />
  );
}

/** 保持引用稳定，避免父组件重渲染导致 Thread 消息子树重挂载。 */
const THREAD_COMPONENTS: ThreadComponents = {
  Welcome: ChatWelcome,
  UserMessage: YPointUserMessage,
  AssistantMessage: YPointAssistantMessage,
  ScrollToBottom: SessionScrollToBottom,
  ComposerTop: SessionComposerTop,
  ComposerActionStart: SessionComposerStart,
  ComposerActionEnd: SessionComposerEnd,
};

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
 * 对话主视图：统一承载新对话与已有对话，首条消息发起后保持同一实例与 DOM 树，
 * 使输入框从居中位置平滑下沉到底部，无整页重构或骨架屏闪烁。
 */
export function ChatWorkspace() {
  const navigate = useNavigate();
  const { agentId, sessionId } = useParams<{ agentId?: string; sessionId?: string }>();
  const agents = useChatAgents();
  const sessionQuery = useSession(agentId ? Number(agentId) : undefined, sessionId);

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
  } else {
    if (agents.error) {
      return (
        <div className="grid h-full place-items-center p-4">
          <EmptyState
            icon={<AlertTriangle className="size-6 text-[var(--nw-warning)]" />}
            title={agents.error.message}
          />
        </div>
      );
    }
    if (!agents.data) return null;
  }

  return (
    <ChatConversation
      key={viewState.key}
      session={sessionQuery.data}
      agents={agents.data}
      onClaimSession={claimSession}
    />
  );
}

function ChatConversation({
  session,
  agents,
  onClaimSession,
}: {
  session?: Session;
  agents?: NonNullable<ReturnType<typeof useChatAgents>['data']>;
  onClaimSession: (sessionId: string) => void;
}) {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  // 文件栏默认收起，由用户主动打开（或点击文件预览时打开）
  const tabs = useWorkspaceTabs();
  const [pendingDraft, setPendingDraft] = useState<PendingDraft | null>(null);
  const [draftModelId, setDraftModelId] = useState<number>();

  const effectiveSession = session ?? pendingDraft?.session ?? undefined;
  const turns = useTurns(effectiveSession);
  const sessionModels = useSessionModels(effectiveSession);
  const availableModels = useAvailableModels();
  const menuFor = useConversationMenu();
  const workspaceWidthRef = useRef(workspaceWidth);
  const viewportRef = useRef<HTMLDivElement>(null);
  const [atBottom, setAtBottom] = useState(true);
  const [current, setCurrent] = useState(0);
  const unmountedRef = useRef(false);

  useEffect(() => {
    unmountedRef.current = false;
    return () => {
      unmountedRef.current = true;
    };
  }, []);

  const hasLoadedTurns = Boolean(turns.data && turns.data.length > 0);
  const activeDraft = hasLoadedTurns ? null : pendingDraft;

  const requestedAgentId = Number(searchParams.get('agent'));
  const agent = effectiveSession
    ? agents?.all.find((a) => a.id === effectiveSession.agent_id)
    : (agents?.all.find((a) => a.id === requestedAgentId) ?? agents?.assistant);

  const usableAvailable = availableModels.data?.filter((m) => m.selectable);
  const draftSelectedModel =
    draftModelId ??
    (usableAvailable?.some((m) => m.id === agent?.default_model_id)
      ? agent?.default_model_id
      : usableAvailable?.[0]?.id);

  const agentRef = useRef(agent);
  useEffect(() => {
    agentRef.current = agent;
  }, [agent]);

  // 历史轮次引用稳定（见 useTurns）：流式输出与刷新历史时，已完成的回答跳过重渲染
  const history = hasLoadedTurns ? turns.data! : activeDraft ? [activeDraft.turn] : NO_TURNS;
  const last = history.at(-1)?.reply;
  const { send, decide, cancel } = useLiveRun(
    effectiveSession,
    last && !terminalStates.has(last.state) ? last.runId : undefined,
  );

  const effectiveSessionId = effectiveSession?.id;
  // 只订阅“是否在运行”、实时运行 ID 与当前待审批中断：实时回复由对应回答按轮次更新
  const liveRunning = useRunning(effectiveSessionId ?? '');
  const liveRunId = useLiveRuns((s) =>
    effectiveSessionId ? s.runs[effectiveSessionId]?.runId : undefined,
  );
  const pendingApproval = useLiveRuns((s) =>
    effectiveSessionId ? s.runs[effectiveSessionId]?.approval : undefined,
  );
  const running =
    Boolean(effectiveSessionId && liveRunning) || Boolean(activeDraft && !activeDraft.session);

  const isNewChat = !effectiveSession && !activeDraft;
  const uploads = uniqueFiles(history.flatMap((t) => t.question.attachments));
  const generated = uniqueFiles(history.flatMap((t) => t.reply.artifacts));

  const changeModel = useCallback(
    async (modelId: number) => {
      if (!effectiveSession) {
        setDraftModelId(modelId);
        return;
      }
      try {
        cache.putSession(await sessionApi.update(effectiveSession, { model_id: modelId }));
      } catch (error) {
        toast.error((error as Error).message);
      }
    },
    [cache, effectiveSession],
  );

  const sendFirst = useCallback(
    async (input: ChatInput, files: FileRef[]) => {
      const currentAgent = agentRef.current;
      if (!currentAgent) return;

      const title = input.text.slice(0, TITLE_LENGTH);
      const questionId = randomUuid();
      const draftRunId = randomUuid();
      const optimisticTurn: Turn = {
        runId: draftRunId,
        question: {
          id: questionId,
          content: input.text,
          attachments: files,
          createTime: new Date().toISOString(),
        },
        reply: emptyReply(draftRunId),
      };

      // 先落入一条乐观轮次，让同一个 Thread 立刻把输入框从居中过渡到底部
      setPendingDraft({ session: null, title, turn: optimisticTurn });

      try {
        let created = await sessionApi.create(currentAgent.id, title);
        if (input.modelId && input.modelId !== created.model_id) {
          created = await sessionApi.update(created, { model_id: input.modelId });
        }
        const stream = await submitMessage(created, input, {
          known: { messages: [], version: created.version },
          messageId: questionId,
        });
        void trackRun(
          created.id,
          emptyReply(stream.runId),
          () => stream.frames,
          () => Promise.all([cache.refreshSession(created.id), cache.refreshConversations()]),
        );
        cache.putSession(created);
        if (!unmountedRef.current) {
          setPendingDraft((prev) =>
            prev
              ? {
                  ...prev,
                  session: created,
                  title: created.title,
                  turn: {
                    ...prev.turn,
                    runId: stream.runId,
                    reply: { ...prev.turn.reply, runId: stream.runId },
                  },
                }
              : prev,
          );
          onClaimSession(created.id);
          navigate(`/chat/${currentAgent.id}/${created.id}`);
        }
        void Promise.all([cache.refreshSession(created.id), cache.refreshConversations()]);
      } catch (error) {
        if (!unmountedRef.current) setPendingDraft(null);
        throw error;
      }
    },
    [cache, navigate, onClaimSession],
  );

  const handleNewMessage = useCallback(
    async (input: ChatInput, files: FileRef[]) => {
      if (effectiveSession) {
        await send(input);
      } else {
        await sendFirst(input, files);
      }
    },
    [effectiveSession, send, sendFirst],
  );

  const resend = useCallback(
    (turn: Turn, text?: string) => {
      if (!effectiveSession) return;
      if (isBusy(effectiveSession.id)) {
        toast.info('请等待当前回答完成');
        return;
      }
      send(resendInput(turn, effectiveSession.model_id, text)).catch((error: Error) =>
        toast.error(error.message),
      );
    },
    [effectiveSession, send],
  );

  const runtime = useYPointRuntime({
    sessionId: effectiveSessionId,
    turns: history,
    isLoading: Boolean(effectiveSession) && turns.isPending && !activeDraft,
    running,
    sendDisabled: !agent,
    modelId: effectiveSession ? effectiveSession.model_id : (draftSelectedModel ?? null),
    onNew: handleNewMessage,
    onEdit: resend,
    onReload: (turn) => resend(turn),
    onCancel: cancel,
  });

  /** 提问锚点高亮视口顶部所在的那一轮；停在底部时为最新一轮。 */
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
    // 仅滚动消息视口自身，防止 scrollIntoView 连带滚动外层分栏容器导致页头移出视口
    const top =
      target.getBoundingClientRect().top - el.getBoundingClientRect().top + el.scrollTop - 24;
    el.scrollTo({ top: Math.max(0, top), behavior: 'smooth' });
  }, []);

  // 气泡内的操作经 context 下发，保持引用稳定（不随运行开始、结束而变化）
  const actions = useMemo<ChatActions>(
    () => ({
      sessionId: effectiveSessionId ?? '',
      agentName: agent?.name ?? 'AI员工',
      decide,
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
    }),
    [effectiveSessionId, agent?.name, decide, tabs.openPreview],
  );

  const modelOptions = useMemo<ModelOption[]>(() => {
    if (effectiveSession && sessionModels.data) {
      return sessionModels.data.map((m) => ({
        id: m.id,
        label: m.display_name,
        provider: m.provider_name,
        disabled: !m.selectable,
      }));
    }
    return (availableModels.data ?? []).map((m) => ({
      id: m.id,
      label: m.display_name,
      disabled: !m.selectable,
    }));
  }, [effectiveSession, sessionModels.data, availableModels.data]);

  const composerState = useMemo<ChatComposerState>(
    () => ({
      agent,
      models: modelOptions,
      modelId: effectiveSession ? (effectiveSession.model_id ?? undefined) : draftSelectedModel,
      onModelChange: changeModel,
      running,
      isNewChat,
      pendingApproval,
    }),
    [
      agent,
      modelOptions,
      effectiveSession,
      draftSelectedModel,
      changeModel,
      running,
      isNewChat,
      pendingApproval,
    ],
  );

  const main = (
    <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <ChatHeader
        bordered={!isNewChat}
        title={isNewChat ? undefined : (effectiveSession?.title ?? activeDraft?.title)}
        menu={effectiveSession ? menuFor(effectiveSession) : undefined}
        onOpenFiles={effectiveSession && !tabs.open ? tabs.openFiles : undefined}
        fileCount={uploads.length + generated.length}
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <Thread
          turnAnchor="bottom"
          autoFocus={isNewChat}
          placeholder={
            isNewChat
              ? '描述你想完成的任务，可通过 + 添加附件或切换 AI员工'
              : '继续提问，可通过 + 添加附件'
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

  const files = (
    <SessionFiles
      title={effectiveSession?.title ?? activeDraft?.title ?? ''}
      uploads={uploads}
      generated={generated}
      selectedId={tabs.activeFileId}
      refreshing={turns.isFetching}
      onRefresh={() => effectiveSession && cache.refreshSession(effectiveSession.id)}
      onPreview={actions.previewFile}
      onDownload={actions.downloadFile}
    />
  );

  const workspace = <Workspace tabs={tabs} files={files} onDownload={actions.downloadFile} />;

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
                    {workspace}
                  </ResizablePanel>
                </>
              )}
            </ResizablePanelGroup>
          ) : (
            <>
              {main}
              {/* 平板上占右侧大半屏，手机上全屏 */}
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
                    <SheetTitle className="sr-only">会话工作区</SheetTitle>
                    <SheetDescription className="sr-only">
                      查看和预览当前对话的文件与交付物
                    </SheetDescription>
                    {workspace}
                  </SheetContent>
                </Sheet>
              )}
            </>
          )}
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

const uniqueFiles = (files: FileRef[]) => [
  ...new Map(files.map((f) => [f.artifact_id, f])).values(),
];

/** 重新生成或编辑后重发：以原提问（或编辑后的文字）与原附件发起新一轮运行。 */
function resendInput(
  { question }: Turn,
  modelId: number | null,
  text = question.content,
): ChatInput {
  return {
    text,
    modelId: modelId ?? undefined,
    files: question.attachments
      .filter((f) => f.available)
      .map((f) => ({ id: f.artifact_id, inContext: Boolean(f.included_in_context) })),
  };
}
