import { AssistantRuntimeProvider } from '@assistant-ui/react';
import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { MessageSquareOff } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { useCallback, useMemo, useRef } from 'react';
import { useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import { sessionApi, terminalStates, type FileRef, type Session } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from '@/components/ui/resizable';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ApprovalCard } from './ApprovalCard';
import { ChatActionsContext, type ChatActions } from './chatContext';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useConversationMenu } from './conversationActions';
import { downloadFile } from './download';
import { isBusy, useLiveRuns, useRunning } from './liveRuns';
import { MessageList } from './MessageList';
import { useChatAgents, useChatCache, useSession, useSessionModels, useTurns } from './queries';
import type { Turn } from './reply';
import { SessionFiles } from './SessionFiles';
import type { ChatInput } from './submit';
import { useLiveRun } from './useLiveRun';
import { useWorkspaceTabs, Workspace } from './Workspace';
import { useYPointRuntime } from './yPointRuntime';

/** 历史尚未加载时的空轮次，保持引用不变。 */
const NO_TURNS: Turn[] = [];

export function ChatSession() {
  const navigate = useNavigate();
  const { agentId, sessionId } = useParams() as { agentId: string; sessionId: string };
  const session = useSession(Number(agentId), sessionId);

  if (session.error) {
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
  if (!session.data) return <MessagesSkeleton />;
  // 按会话重新挂载：文件栏、预览标签等界面状态只属于当前对话，切换对话时复位
  return <SessionView key={session.data.id} session={session.data} />;
}

function SessionView({ session }: { session: Session }) {
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  // 文件栏默认收起，由用户主动打开（或点击文件预览时打开）
  const tabs = useWorkspaceTabs();
  const turns = useTurns(session);
  const models = useSessionModels(session);
  const agents = useChatAgents();
  const menuFor = useConversationMenu();
  const workspaceWidthRef = useRef(workspaceWidth);

  // 历史轮次引用稳定（见 useTurns）：流式输出与刷新历史时，已完成的回答跳过重渲染
  const history = turns.data ?? NO_TURNS;
  const last = history.at(-1)?.reply;
  const { send, decide, cancel } = useLiveRun(
    session,
    last && !terminalStates.has(last.state) ? last.runId : undefined,
  );
  // 只订阅“是否在运行”与当前待审批中断：实时回复由对应回答按轮次更新
  const running = useRunning(session.id);
  const pendingApproval = useLiveRuns((s) => s.runs[session.id]?.approval);
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);

  const uploads = uniqueFiles(history.flatMap((t) => t.question.attachments));
  const generated = uniqueFiles(history.flatMap((t) => t.reply.artifacts));
  const agent = agents.data?.all.find((a) => a.id === session.agent_id);

  const changeModel = async (modelId: number) => {
    try {
      cache.putSession(await sessionApi.update(session, { model_id: modelId }));
    } catch (error) {
      toast.error((error as Error).message);
    }
  };

  const resend = useCallback(
    (turn: Turn, text?: string) => {
      if (isBusy(session.id)) {
        toast.info('请等待当前回答完成');
        return;
      }
      send(resendInput(turn, session.model_id, text)).catch((error: Error) =>
        toast.error(error.message),
      );
    },
    [session.id, session.model_id, send],
  );

  const runtime = useYPointRuntime({
    sessionId: session.id,
    turns: history,
    running,
    onEdit: resend,
    onReload: (turn) => resend(turn),
    onCancel: cancel,
  });

  // 气泡内的操作经 context 下发，保持引用稳定（不随运行开始、结束而变化）
  const actions = useMemo<ChatActions>(
    () => ({
      sessionId: session.id,
      agentName: agent?.name ?? 'AI员工',
      decide,
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
    }),
    [session.id, agent?.name, decide, tabs.openPreview],
  );

  const main = (
    <section className="flex h-full min-h-0 min-w-0 flex-col bg-background">
      <ChatHeader
        title={session.title}
        menu={menuFor(session)}
        onOpenFiles={tabs.open ? undefined : tabs.openFiles}
        fileCount={uploads.length + generated.length}
      />
      <div className="min-h-0 flex-1">
        {turns.isPending ? (
          <MessagesSkeleton />
        ) : (
          <MessageList turns={history} showNav={isDesktop && !tabs.open} />
        )}
      </div>
      <div className="relative mx-auto w-full max-w-[calc(var(--nw-content-width)+48px)] px-3 pt-1 pb-[max(0.75rem,env(safe-area-inset-bottom))] before:pointer-events-none before:absolute before:inset-x-0 before:-top-7 before:h-7 before:bg-gradient-to-b before:from-transparent before:to-background md:px-6 md:pb-4">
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
        {agent && (
          <Composer
            agent={agent}
            models={(models.data ?? []).map((m) => ({
              id: m.id,
              label: m.display_name,
              provider: m.provider_name,
              disabled: !m.selectable,
            }))}
            modelId={session.model_id ?? undefined}
            onModelChange={changeModel}
            onSend={send}
            running={running}
            onCancel={cancel}
            placeholder="继续提问，可通过 + 添加附件"
          />
        )}
      </div>
    </section>
  );

  const files = (
    <SessionFiles
      title={session.title}
      uploads={uploads}
      generated={generated}
      selectedId={tabs.activeFileId}
      refreshing={turns.isFetching}
      onRefresh={() => cache.refreshSession(session.id)}
      onPreview={actions.previewFile}
      onDownload={actions.downloadFile}
    />
  );

  const workspace = <Workspace tabs={tabs} files={files} onDownload={actions.downloadFile} />;

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <ChatActionsContext.Provider value={actions}>
        {isDesktop ? (
          <ResizablePanelGroup
            orientation="horizontal"
            className="h-full min-h-0"
            onLayoutChanged={() => {
              if (tabs.open) resizeChatPanel('workspace', workspaceWidthRef.current);
            }}
          >
            <ResizablePanel id="chat-main" minSize={480}>
              {main}
            </ResizablePanel>
            {tabs.open && (
              <>
                <ResizableHandle />
                <ResizablePanel
                  id="workspace"
                  defaultSize={workspaceWidth}
                  minSize={360}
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
          </>
        )}
      </ChatActionsContext.Provider>
    </AssistantRuntimeProvider>
  );
}

function MessagesSkeleton() {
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
