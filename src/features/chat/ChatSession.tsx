import { AssistantRuntimeProvider } from '@assistant-ui/react';
import { MessageSquareOff } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { sessionApi, terminalStates, type FileRef, type Session } from '@/api/chat';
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
import { isBusy, trackRun, useLiveRuns, useRunning } from './liveRuns';
import type { ModelOption } from './ModelPicker';
import {
  useChatAgents,
  useChatCache,
  useChatSkills,
  useConnectionCatalog,
  useDefaultAgent,
  useSession,
  useSessionModels,
  useTurns,
} from './queries';
import { emptyReply, type Turn } from './reply';
import { SessionFiles } from './SessionFiles';
import { submitMessage, type ChatInput } from './submit';
import { TurnNav } from './TurnNav';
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
  const { data: connectors = [] } = useConnectionCatalog();
  const sessionModels = useSessionModels();
  const menuFor = useConversationMenu();

  const initialMention = Number(searchParams.get('mention') || searchParams.get('agent'));
  const [mentionedAgentIds, setMentionedAgentIds] = useState<number[]>(() =>
    Number.isInteger(initialMention) && initialMention > 0 ? [initialMention] : [],
  );
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [pendingDraft, setPendingDraft] = useState<PendingDraft | null>(null);
  const [draftModelId, setDraftModelId] = useState<number>();

  const effectiveSession = session ?? pendingDraft?.session ?? undefined;
  const effectiveSessionId = effectiveSession?.id;
  const turns = useTurns(effectiveSessionId);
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

  const usableModels = sessionModels.data?.filter((m) => m.selectable);
  const draftSelectedModel =
    draftModelId ??
    (usableModels?.some((m) => m.id === defaultAgent?.default_model_id)
      ? (defaultAgent?.default_model_id ?? undefined)
      : usableModels?.[0]?.id);

  const history = hasLoadedTurns ? turns.data! : activeDraft ? [activeDraft.turn] : NO_TURNS;
  const last = history.at(-1)?.reply;
  const { send, decide, cancel } = useLiveRun(
    effectiveSessionId,
    last && !terminalStates.has(last.state) ? last.runId : undefined,
  );

  const liveRunning = useRunning(effectiveSessionId);
  const liveRunId = useLiveRuns((s) =>
    effectiveSessionId ? s.runs[effectiveSessionId]?.runId : undefined,
  );
  const pendingApproval = useLiveRuns((s) =>
    effectiveSessionId ? s.runs[effectiveSessionId]?.approval : undefined,
  );
  const running = liveRunning || Boolean(activeDraft && !activeDraft.session);

  const isNewChat = !effectiveSession && !activeDraft;
  const uploads = uniqueFiles(history.flatMap((t) => t.question.attachments));
  const generated = uniqueFiles(history.flatMap((t) => t.reply.artifacts));

  const toggleMention = useCallback((agentId: number) => {
    setMentionedAgentIds((prev) => {
      if (prev.includes(agentId)) return prev.filter((id) => id !== agentId);
      if (prev.length >= 8) {
        toast.warning('单轮最多 @ 指定 8 位 AI员工');
        return prev;
      }
      return [...prev, agentId];
    });
  }, []);

  const addMention = useCallback((agentId: number) => {
    setMentionedAgentIds((prev) => {
      if (prev.includes(agentId)) return prev;
      if (prev.length >= 8) {
        toast.warning('单轮最多 @ 指定 8 位 AI员工');
        return prev;
      }
      return [...prev, agentId];
    });
  }, []);

  const toggleSkill = useCallback((skillId: number) => {
    setSelectedSkillIds((prev) =>
      prev.includes(skillId) ? prev.filter((id) => id !== skillId) : [...prev, skillId],
    );
  }, []);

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
      const title = input.text.slice(0, TITLE_LENGTH);
      const questionId = randomUuid();
      const draftRunId = randomUuid();
      const mentioned = employees
        .filter((e) => (input.mentionedAgentIds ?? []).includes(e.id))
        .map((e) => ({ id: e.id, name: e.name }));
      const optimisticTurn: Turn = {
        runId: draftRunId,
        question: {
          id: questionId,
          content: input.text,
          attachments: files,
          mentionedAgents: mentioned,
          createTime: new Date().toISOString(),
        },
        reply: emptyReply(draftRunId),
      };

      setPendingDraft({ session: null, title, turn: optimisticTurn });

      try {
        const created = await sessionApi.create(title, input.modelId ?? null);
        const stream = await submitMessage(created.id, input, {
          expectedVersion: created.version,
        });
        void trackRun(created.id, emptyReply(stream.runId), stream, () =>
          Promise.all([cache.refreshSession(created.id), cache.refreshConversations()]),
        );
        cache.putSession(created);
        if (!unmountedRef.current) {
          setMentionedAgentIds([]);
          setSelectedSkillIds([]);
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
          void navigate(`/chat/${created.id}`);
        }
        void Promise.all([cache.refreshSession(created.id), cache.refreshConversations()]);
      } catch (error) {
        if (!unmountedRef.current) setPendingDraft(null);
        throw error;
      }
    },
    [cache, employees, navigate, onClaimSession],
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
    modelId: effectiveSession ? effectiveSession.model_id : (draftSelectedModel ?? null),
    mentionedAgentIds,
    skillIds: selectedSkillIds,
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
      agentName: defaultAgent?.name || '南枢助手',
      decide,
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
    }),
    [effectiveSessionId, defaultAgent?.name, decide, tabs.openPreview],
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

  const composerState = useMemo<ChatComposerState>(
    () => ({
      defaultAgent,
      employees,
      mentionedAgentIds,
      onToggleMention: toggleMention,
      onAddMention: addMention,
      skills,
      selectedSkillIds,
      onToggleSkill: toggleSkill,
      connectors,
      models: modelOptions,
      modelId: effectiveSession ? (effectiveSession.model_id ?? undefined) : draftSelectedModel,
      onModelChange: changeModel,
      running,
      isNewChat,
      pendingApproval,
    }),
    [
      defaultAgent,
      employees,
      mentionedAgentIds,
      toggleMention,
      addMention,
      skills,
      selectedSkillIds,
      toggleSkill,
      connectors,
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
              ? '描述你想完成的任务，可通过 @AI员工 指定协作专家或 + 添加附件'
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
      files={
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
    mentionedAgentIds: question.mentionedAgents.map((a) => a.id),
  };
}
