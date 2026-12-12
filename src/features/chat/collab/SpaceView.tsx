import {
  AssistantRuntimeProvider,
  useAui,
  useExternalStoreRuntime,
  type ThreadMessageLike,
} from '@assistant-ui/react';
import { FileText, MessageSquareOff, Users, X } from 'lucide-react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { useParams } from 'react-router';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import { terminalStates, type FileRef, type TaskListSnapshot } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import {
  spaceApi,
  type SpaceAutomationCard,
  type SpaceFileItem,
  type SpaceMessage,
} from '@/api/spaces';
import { breakpoints } from '@/app/breakpoints';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from '@/components/ui/resizable';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ChatActionsContext, type ChatActions } from '../chatContext';
import { ComposerStartControls } from '../Composer';
import { downloadFile } from '../download';
import { ComposerMentionInput, type MentionMember } from '../MentionInput';
import { ModelPicker, type ModelOption } from '../ModelPicker';
import { PinnedTaskList } from '../PinnedTaskList';
import { useChatSkills, useSessionModels } from '../queries';
import { ScrollToBottom } from '../ScrollToBottom';
import { isHumanInterrupt, type SubagentTone } from '../subagentStatus';
import { resolveInterrupt } from '../submit';
import { createYPointAttachmentAdapter, extractAppendPayload } from '../yPointRuntime';
import { CreateSpaceDialog } from './CreateSpaceDialog';
import {
  useSpace,
  useSpaceAgents,
  useSpaceAutomations,
  useSpaceCache,
  useSpaceFiles,
  useSpaceMembers,
  useSpaceMessages,
  useSpaceRuns,
} from './queries';
import { SpaceAutomationDetailTab } from './SpaceAutomationDetailTab';
import { automationStatusView, SpaceAutomationsPanel } from './SpaceAutomationsPanel';
import { SpaceFilesPanel } from './SpaceFilesPanel';
import { SpaceHeader } from './SpaceHeader';
import { SpaceMembersPanel } from './SpaceMembersPanel';
import {
  SpaceMessageActionsContext,
  SpaceTimelineItem,
  SpaceUserMessage,
  type SpaceMessageActions,
} from './SpaceMessages';
import { SpaceTasksPanel } from './SpaceTasksPanel';
import { SpaceTaskTab } from './SpaceTaskTab';
import { SpaceWorkspace, useSpaceWorkspaceTabs } from './SpaceWorkspace';
import { useSpaceEvents } from './useSpaceEvents';

interface SpaceComposerContextValue {
  employees: Agent[];
  members: MentionMember[];
  mentionedAgentIds: number[];
  onMentionIdsChange: (ids: number[]) => void;
  mentionedUserIds: number[];
  onMentionUserIdsChange: (ids: number[]) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onSkillIdsChange: (ids: number[]) => void;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  referencedFiles: SpaceFileItem[];
  onRemoveReferencedFile: (id: string) => void;
  pendingQuoteText: string | null;
  onConsumeQuoteText: () => void;
  taskList?: TaskListSnapshot;
  onOpenTasks: () => void;
}

const SpaceComposerContext = createContext<SpaceComposerContextValue>({
  employees: [],
  members: [],
  mentionedAgentIds: [],
  onMentionIdsChange: () => undefined,
  mentionedUserIds: [],
  onMentionUserIdsChange: () => undefined,
  skills: [],
  selectedSkillIds: [],
  onSkillIdsChange: () => undefined,
  models: [],
  onModelChange: () => undefined,
  referencedFiles: [],
  onRemoveReferencedFile: () => undefined,
  pendingQuoteText: null,
  onConsumeQuoteText: () => undefined,
  onOpenTasks: () => undefined,
});

function SpaceScrollToBottom() {
  return <ScrollToBottom hasNew={false} />;
}

function SpaceComposerTop() {
  const { referencedFiles, onRemoveReferencedFile, taskList, onOpenTasks } =
    useContext(SpaceComposerContext);

  return (
    <>
      {taskList?.items && taskList.items.length > 0 && (
        <PinnedTaskList taskList={taskList} onOpenSubagentList={onOpenTasks} />
      )}
      {referencedFiles.length > 0 && (
        <div className="mb-2 flex flex-wrap items-center gap-1.5">
          {referencedFiles.map((file) => (
            <Badge
              key={file.id}
              variant="outline"
              className="gap-1.5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              <FileText className="size-3" />
              <span className="max-w-44 truncate">{file.filename}</span>
              <button
                type="button"
                aria-label={`取消引用 ${file.filename}`}
                onClick={() => onRemoveReferencedFile(file.id)}
                className="cursor-pointer opacity-75 hover:opacity-100"
              >
                <X className="size-3" />
              </button>
            </Badge>
          ))}
        </div>
      )}
    </>
  );
}

function SpaceComposerInput({
  autoFocus,
  placeholder,
}: {
  autoFocus: boolean;
  placeholder?: string | undefined;
}) {
  const aui = useAui();
  const {
    employees,
    members,
    mentionedAgentIds,
    onMentionIdsChange,
    mentionedUserIds,
    onMentionUserIdsChange,
    skills,
    selectedSkillIds,
    onSkillIdsChange,
    pendingQuoteText,
    onConsumeQuoteText,
  } = useContext(SpaceComposerContext);

  useEffect(() => {
    if (!pendingQuoteText) return;
    const current = aui.composer().getState().text;
    const next = current ? `${current}\n${pendingQuoteText}` : pendingQuoteText;
    aui.composer().setText(next);
    onConsumeQuoteText();
  }, [aui, onConsumeQuoteText, pendingQuoteText]);

  return (
    <ComposerMentionInput
      autoFocus={autoFocus}
      placeholder={placeholder}
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      onMentionIdsChange={onMentionIdsChange}
      members={members}
      mentionedUserIds={mentionedUserIds}
      onMentionUserIdsChange={onMentionUserIdsChange}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
      onSkillIdsChange={onSkillIdsChange}
    />
  );
}

function SpaceComposerStart() {
  const { employees, mentionedAgentIds, skills, selectedSkillIds } =
    useContext(SpaceComposerContext);
  return (
    <ComposerStartControls
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
    />
  );
}

function SpaceComposerEnd() {
  const { models, modelId, onModelChange } = useContext(SpaceComposerContext);
  return <ModelPicker models={models} modelId={modelId} onModelChange={onModelChange} />;
}

/** 模块级稳定引用，防止 Thread 消息子树重挂载。 */
const SPACE_THREAD_COMPONENTS: ThreadComponents = {
  UserMessage: SpaceUserMessage,
  AssistantMessage: SpaceTimelineItem,
  ScrollToBottom: SpaceScrollToBottom,
  ComposerTop: SpaceComposerTop,
  ComposerInput: SpaceComposerInput,
  ComposerActionStart: SpaceComposerStart,
  ComposerActionEnd: SpaceComposerEnd,
};

/** 协作群聊主视图入口：未选中时展示引导空态，选中后挂载具体协作群实例。 */
export function SpaceView() {
  const { spaceId } = useParams<{ spaceId?: string }>();
  const [createOpen, setCreateOpen] = useState(false);

  if (!spaceId) {
    return (
      <div className="grid h-full place-items-center p-6">
        <EmptyState
          icon={<Users className="size-6" />}
          title="协作群聊"
          description="在左侧选择协作群，或新建多人多AI员工协作群"
          action={
            <Button type="button" onClick={() => setCreateOpen(true)}>
              新建协作群
            </Button>
          }
        />
        <CreateSpaceDialog open={createOpen} onOpenChange={setCreateOpen} />
      </div>
    );
  }

  return <SpaceConversation key={spaceId} spaceId={spaceId} />;
}

function SpaceConversation({ spaceId }: { spaceId: string }) {
  const cache = useSpaceCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const workspaceWidthRef = useRef(workspaceWidth);
  const viewportRef = useRef<HTMLDivElement>(null);
  const tabs = useSpaceWorkspaceTabs();

  const { data: currentUser } = useCurrentUser();
  const { data: skills = [] } = useChatSkills();
  const sessionModels = useSessionModels();
  const spaceQuery = useSpace(spaceId);
  const messagesQuery = useSpaceMessages(spaceId);
  const runsQuery = useSpaceRuns(spaceId);
  const filesQuery = useSpaceFiles(spaceId);
  const automationsQuery = useSpaceAutomations(spaceId);
  const membersQuery = useSpaceMembers(spaceId);
  const agentsQuery = useSpaceAgents(spaceId);

  const space = spaceQuery.data;
  useSpaceEvents(space?.id, space?.last_seq ?? 0);

  const [mentionedAgentIds, setMentionedAgentIds] = useState<number[]>([]);
  const [mentionedUserIds, setMentionedUserIds] = useState<number[]>([]);
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [referencedFiles, setReferencedFiles] = useState<SpaceFileItem[]>([]);
  const [pendingQuoteText, setPendingQuoteText] = useState<string | null>(null);
  const [sending, setSending] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const [attachmentAdapter] = useState(() => createYPointAttachmentAdapter());

  const spaceAgents = useMemo(() => agentsQuery.data ?? [], [agentsQuery.data]);
  const spaceMembers = useMemo(() => membersQuery.data ?? [], [membersQuery.data]);
  const spaceRuns = useMemo(() => runsQuery.data ?? [], [runsQuery.data]);
  const spaceFiles = useMemo(() => filesQuery.data ?? [], [filesQuery.data]);
  const spaceAutomations = useMemo(() => automationsQuery.data ?? [], [automationsQuery.data]);
  const spaceMessages = useMemo(() => messagesQuery.data?.items ?? [], [messagesQuery.data]);

  const mentionEmployees = useMemo<Agent[]>(
    () =>
      spaceAgents.map(
        (a) =>
          ({
            id: a.agent_id,
            name: a.agent_name,
            description: a.description ?? null,
            enabled: a.enabled,
          }) as Agent,
      ),
    [spaceAgents],
  );

  const mentionMembers = useMemo<MentionMember[]>(
    () =>
      spaceMembers.map((m) => ({
        id: m.user_id,
        name: m.display_name,
        department: m.department ?? null,
      })),
    [spaceMembers],
  );

  const taskTone = useMemo<SubagentTone>(() => {
    if (spaceRuns.some((r) => isHumanInterrupt(r.state, r.interrupt_kind))) return 'warning';
    if (spaceRuns.some((r) => !terminalStates.has(r.state))) return 'running';
    if (spaceRuns.some((r) => r.state === 'failed' || r.state === 'timed_out')) return 'error';
    return spaceRuns.length > 0 ? 'success' : 'muted';
  }, [spaceRuns]);

  const automationTone = useMemo<SubagentTone>(() => {
    const tones = spaceAutomations.map((a) => automationStatusView(a).tone);
    if (tones.includes('error')) return 'error';
    if (tones.includes('warning')) return 'warning';
    if (tones.includes('running')) return 'running';
    return tones.includes('success') ? 'success' : 'muted';
  }, [spaceAutomations]);

  const convertMessage = useCallback(
    (msg: SpaceMessage): ThreadMessageLike => {
      const isMe = msg.sender_type === 'user' && msg.sender_user_id === currentUser?.id;
      const createdAt = msg.created_at ? new Date(msg.created_at) : undefined;
      return {
        id: msg.id,
        role: isMe ? 'user' : 'assistant',
        content: msg.content ? [{ type: 'text', text: msg.content }] : [],
        createdAt: createdAt && !Number.isNaN(createdAt.getTime()) ? createdAt : undefined,
        status: isMe ? undefined : ({ type: 'complete', reason: 'stop' } as const),
        metadata: { custom: { spaceMsg: msg } },
      };
    },
    [currentUser?.id],
  );

  const sendStateRef = useRef({
    mentionedAgentIds,
    mentionedUserIds,
    selectedSkillIds,
    referencedFiles,
    modelId: space?.default_model_id ?? undefined,
  });
  useEffect(() => {
    sendStateRef.current = {
      mentionedAgentIds,
      mentionedUserIds,
      selectedSkillIds,
      referencedFiles,
      modelId: space?.default_model_id ?? undefined,
    };
  }, [
    mentionedAgentIds,
    mentionedUserIds,
    referencedFiles,
    selectedSkillIds,
    space?.default_model_id,
  ]);

  const runtime = useExternalStoreRuntime<SpaceMessage>({
    isLoading: messagesQuery.isPending && spaceMessages.length === 0,
    isRunning: false,
    isSendDisabled: Boolean(space?.archived) || sending,
    messages: spaceMessages,
    convertMessage,
    adapters: { attachments: attachmentAdapter },
    onNew: async (msg) => {
      const snap = sendStateRef.current;
      const { input } = extractAppendPayload(
        msg,
        snap.modelId,
        snap.mentionedAgentIds,
        snap.selectedSkillIds,
      );
      attachmentAdapter.reset();
      setSending(true);
      try {
        const artifactIds = [
          ...input.files.map((f) => f.id),
          ...snap.referencedFiles.map((f) => f.artifact_id),
        ];
        await spaceApi.sendMessage(spaceId, {
          content: input.text,
          mention_agent_ids: snap.mentionedAgentIds,
          mention_user_ids: snap.mentionedUserIds,
          artifact_ids: artifactIds.length > 0 ? [...new Set(artifactIds)] : undefined,
          skill_ids: snap.selectedSkillIds.length > 0 ? snap.selectedSkillIds : undefined,
          model_id: snap.modelId,
        });
        setMentionedAgentIds([]);
        setMentionedUserIds([]);
        setSelectedSkillIds([]);
        setReferencedFiles([]);
        await Promise.all([
          cache.refreshMessages(spaceId),
          cache.refreshRuns(spaceId),
          cache.refreshList(),
        ]);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '发送消息失败');
        throw error;
      } finally {
        setSending(false);
      }
    },
  });

  const handleModelChange = useCallback(
    async (nextModelId: number) => {
      if (!space) return;
      try {
        await spaceApi.update(space, { default_model_id: nextModelId });
        await cache.refreshMembers(space.id);
        toast.success('已切换群默认模型');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '切换模型失败');
      }
    },
    [cache, space],
  );

  const locateMessage = useCallback((seq: number) => {
    const el = viewportRef.current?.querySelector<HTMLElement>(`[data-space-seq="${seq}"]`);
    el?.scrollIntoView({ behavior: 'smooth', block: 'center' });
  }, []);

  const handleApproveAutomation = useCallback(
    async (card: SpaceAutomationCard, decision: 'once' | 'standing_grant' | 'reject') => {
      if (!card.approval_run_id || !card.approval_interrupt_id) {
        toast.error('缺少审批标识');
        return;
      }
      try {
        await resolveInterrupt(
          card.approval_run_id,
          card.approval_interrupt_id,
          decision === 'reject'
            ? { kind: 'tool_approval', decision: 'reject_continue' }
            : {
                kind: 'tool_approval',
                decision: 'approve',
                scope: decision === 'standing_grant' ? 'tool' : 'once',
              },
        );
        await Promise.all([
          cache.refreshAutomations(spaceId),
          cache.refreshMessages(spaceId),
          cache.refreshList(),
        ]);
        toast.success(
          decision === 'reject'
            ? '已拒绝本次调用'
            : decision === 'standing_grant'
              ? '已批准并授予常驻放行'
              : '已允许本次执行',
        );
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '审批操作失败');
      }
    },
    [cache, spaceId],
  );

  const handleRetryAutomation = useCallback(
    async (automationId: string) => {
      try {
        await spaceApi.toggleAutomation(spaceId, automationId, 'trigger');
        await Promise.all([cache.refreshAutomations(spaceId), cache.refreshMessages(spaceId)]);
        toast.success('已发起重试');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '重试失败');
      }
    },
    [cache, spaceId],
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

  const { openFilePreview, openTaskTab, openAutomationTab } = tabs;

  const chatActions = useMemo<ChatActions>(
    () => ({
      sessionId: spaceId,
      agentName: space?.title ?? '协作群',
      decide: async () => undefined,
      previewFile: openFilePreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
      openSubagent: (target) => openTaskTab(target.threadId, target.title, 'running'),
    }),
    [openFilePreview, openTaskTab, space?.title, spaceId],
  );

  const messageActions = useMemo<SpaceMessageActions>(
    () => ({
      onOpenTask: openTaskTab,
      onOpenAutomation: openAutomationTab,
      onQuoteFollowUp: (agentName, summaryTitle) =>
        setPendingQuoteText(`@${agentName} 关于「${summaryTitle}」，`),
      onApproveAutomation: handleApproveAutomation,
      onRetryAutomation: handleRetryAutomation,
      onPreviewFile: openFilePreview,
    }),
    [
      handleApproveAutomation,
      handleRetryAutomation,
      openAutomationTab,
      openFilePreview,
      openTaskTab,
    ],
  );

  const composerCtx = useMemo<SpaceComposerContextValue>(
    () => ({
      employees: mentionEmployees,
      members: mentionMembers,
      mentionedAgentIds,
      onMentionIdsChange: setMentionedAgentIds,
      mentionedUserIds,
      onMentionUserIdsChange: setMentionedUserIds,
      skills,
      selectedSkillIds,
      onSkillIdsChange: setSelectedSkillIds,
      models: modelOptions,
      modelId: space?.default_model_id ?? undefined,
      onModelChange: (id) => void handleModelChange(id),
      referencedFiles,
      onRemoveReferencedFile: (id) =>
        setReferencedFiles((prev) => prev.filter((item) => item.id !== id)),
      pendingQuoteText,
      onConsumeQuoteText: () => setPendingQuoteText(null),
      taskList: messagesQuery.data?.task_list ?? undefined,
      onOpenTasks: () => tabs.openRoot('tasks'),
    }),
    [
      handleModelChange,
      mentionEmployees,
      mentionMembers,
      mentionedAgentIds,
      mentionedUserIds,
      messagesQuery.data?.task_list,
      modelOptions,
      pendingQuoteText,
      referencedFiles,
      selectedSkillIds,
      skills,
      space?.default_model_id,
      tabs,
    ],
  );

  if (spaceQuery.error) {
    return (
      <div className="grid h-full place-items-center p-6">
        <EmptyState
          icon={<MessageSquareOff className="size-6" />}
          title="协作群不存在或后端接口暂未开放"
          action={
            <Button type="button" onClick={() => setCreateOpen(true)}>
              新建协作群
            </Button>
          }
        />
        <CreateSpaceDialog open={createOpen} onOpenChange={setCreateOpen} />
      </div>
    );
  }

  if (!space) {
    return (
      <div className="flex flex-col gap-4 p-6">
        <Skeleton className="h-8 w-56" />
        <Skeleton className="h-20 w-full rounded-xl" />
        <Skeleton className="h-28 w-4/5 rounded-xl" />
      </div>
    );
  }

  const canManageAutomations =
    space.automation_manage_policy === 'all_members' ||
    space.my_role === 'owner' ||
    space.my_role === 'admin';

  const mainPane = (
    <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <SpaceHeader
        space={space}
        activeRootTab={tabs.activeRootTab}
        workspaceOpen={tabs.open}
        taskCount={spaceRuns.length}
        taskTone={taskTone}
        automationCount={spaceAutomations.length}
        automationTone={automationTone}
        fileCount={spaceFiles.length}
        memberCount={spaceMembers.length + spaceAgents.length}
        onOpenRootTab={tabs.openRoot}
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <Thread
          turnAnchor="bottom"
          autoFocus={false}
          placeholder={
            space.archived
              ? '当前协作群已归档，请取消归档后再发送消息'
              : '发送消息，@ AI员工或同事，/ 使用技能'
          }
          components={SPACE_THREAD_COMPONENTS}
          viewportRef={viewportRef}
        />
      </div>
    </section>
  );

  const renderWorkspace = () => (
    <SpaceWorkspace
      tabs={tabs}
      taskCount={spaceRuns.length}
      taskTone={taskTone}
      fileCount={spaceFiles.length}
      automationCount={spaceAutomations.length}
      automationTone={automationTone}
      memberCount={spaceMembers.length + spaceAgents.length}
      tasksPanel={
        <SpaceTasksPanel
          runs={spaceRuns}
          refreshing={runsQuery.isFetching}
          onRefresh={() => void cache.refreshRuns(spaceId)}
          onOpenTask={tabs.openTaskTab}
        />
      }
      filesPanel={
        <SpaceFilesPanel
          spaceId={spaceId}
          files={spaceFiles}
          refreshing={filesQuery.isFetching}
          onRefresh={() => void cache.refreshFiles(spaceId)}
          onPreview={tabs.openFilePreview}
          onReference={(file) => {
            setReferencedFiles((prev) =>
              prev.some((f) => f.id === file.id) ? prev : [...prev, file],
            );
            toast.success(`已引用「${file.filename}」`);
          }}
          onOpenRun={(runId, title) => tabs.openTaskTab(runId, title, 'success')}
        />
      }
      automationsPanel={
        <SpaceAutomationsPanel
          spaceId={spaceId}
          automations={spaceAutomations}
          agents={spaceAgents}
          canManage={canManageAutomations}
          onOpenDetail={tabs.openAutomationTab}
        />
      }
      membersPanel={<SpaceMembersPanel space={space} agents={spaceAgents} members={spaceMembers} />}
      renderTaskTab={(runId, title) => (
        <SpaceTaskTab
          key={runId}
          spaceId={spaceId}
          runId={runId}
          fallbackTitle={title}
          onBack={() => tabs.openRoot('tasks')}
        />
      )}
      renderAutomationTab={(automationId, title) => (
        <SpaceAutomationDetailTab
          key={automationId}
          spaceId={spaceId}
          automation={spaceAutomations.find((a) => a.id === automationId)}
          fallbackTitle={title}
          canManage={canManageAutomations}
          onBack={() => tabs.openRoot('automations')}
          onLocateMessage={locateMessage}
          onOpenRun={tabs.openTaskTab}
        />
      )}
      onDownloadFile={chatActions.downloadFile}
    />
  );

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <ChatActionsContext.Provider value={chatActions}>
        <SpaceMessageActionsContext.Provider value={messageActions}>
          <SpaceComposerContext.Provider value={composerCtx}>
            {isDesktop ? (
              <ResizablePanelGroup
                orientation="horizontal"
                className="h-full min-h-0"
                onLayoutChanged={() => {
                  if (tabs.open) resizeChatPanel('workspace', workspaceWidthRef.current);
                }}
              >
                <ResizablePanel id="space-main" minSize={480} style={{ overflow: 'hidden' }}>
                  {mainPane}
                </ResizablePanel>
                {tabs.open && (
                  <>
                    <ResizableHandle />
                    <ResizablePanel
                      id="space-workspace"
                      defaultSize={workspaceWidth}
                      minSize={380}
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
                {mainPane}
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
                    <SheetTitle className="sr-only">协作工作区</SheetTitle>
                    <SheetDescription className="sr-only">
                      查看协作群任务、群文件、自动任务与成员治理
                    </SheetDescription>
                    {renderWorkspace()}
                  </SheetContent>
                </Sheet>
              </>
            )}
          </SpaceComposerContext.Provider>
        </SpaceMessageActionsContext.Provider>
      </ChatActionsContext.Provider>
    </AssistantRuntimeProvider>
  );
}
