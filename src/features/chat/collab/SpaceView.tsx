import {
  AssistantRuntimeProvider,
  useAui,
  useExternalStoreRuntime,
  type ThreadMessageLike,
} from '@assistant-ui/react';
import { FileText, Reply, Users, X } from 'lucide-react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import { terminalStates, type FileRef } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import { spaceApi, type SpaceFile, type SpaceMessage, type SpaceRunSummary } from '@/api/spaces';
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
import { notifyGlobalMessage } from '@/utils/desktopNotify';
import { ChatActionsContext, type ChatActions } from '../chatContext';
import { ComposerStartControls } from '../Composer';
import { downloadFile } from '../download';
import { ComposerMentionInput, type MentionFile, type MentionMember } from '../MentionInput';
import { ModelPicker, type ModelOption } from '../ModelPicker';
import { useChatSkills, useSessionModels } from '../queries';
import { ScrollToBottom } from '../ScrollToBottom';
import { subagentStateTone, type SubagentTone } from '../subagentStatus';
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
import { SpaceFilePicker, spaceFileSourceLabel } from './SpaceFilePicker';
import { SpaceFilesPanel } from './SpaceFilesPanel';
import { SpaceHeader } from './SpaceHeader';
import { memberDisplayName, SpaceMembersPanel } from './SpaceMembersPanel';
import {
  SpaceMessageActionsContext,
  SpaceTimelineItem,
  SpaceUserMessage,
  type SpaceMessageActions,
} from './SpaceMessages';
import { aggregateSpaceAgentTasks, SpaceTasksPanel } from './SpaceTasksPanel';
import { SpaceTaskTab } from './SpaceTaskTab';
import {
  ensureSpaceRunObserved,
  stopSpaceLiveRuns,
  subscribeSpaceRunCallbacks,
  useSpaceLiveRuns,
} from './spaceLiveRuns';
import { SpaceWorkspace, useSpaceWorkspaceTabs } from './SpaceWorkspace';
import { useSpaceEvents } from './useSpaceEvents';

export type SpaceTimelineEntry =
  { kind: 'message'; msg: SpaceMessage } | { kind: 'live_run'; run: SpaceRunSummary };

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
  spaceFiles: SpaceFile[];
  referencedFiles: SpaceFile[];
  onToggleReferencedFile: (file: SpaceFile) => void;
  onRemoveReferencedFile: (fileId: string) => void;
  onClearReferencedFiles: () => void;
  replyTarget?: SpaceMessage;
  onClearReplyTarget: () => void;
  pendingQuoteText: string | null;
  onConsumeQuoteText: () => void;
  disabled?: boolean;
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
  spaceFiles: [],
  referencedFiles: [],
  onToggleReferencedFile: () => undefined,
  onRemoveReferencedFile: () => undefined,
  onClearReferencedFiles: () => undefined,
  onClearReplyTarget: () => undefined,
  pendingQuoteText: null,
  onConsumeQuoteText: () => undefined,
  disabled: false,
});

function SpaceScrollToBottom() {
  return <ScrollToBottom hasNew={false} />;
}

function SpaceComposerTop() {
  const { referencedFiles, onRemoveReferencedFile, replyTarget, onClearReplyTarget } =
    useContext(SpaceComposerContext);

  if (!replyTarget && referencedFiles.length === 0) return null;

  return (
    <div className="mb-2 flex flex-wrap items-center gap-1.5">
      {replyTarget && (
        <Badge
          variant="outline"
          className="gap-1.5 border-border bg-muted font-normal text-foreground"
        >
          <Reply className="size-3 text-muted-foreground" />
          <span className="max-w-56 truncate">
            回复 {replyTarget.sender_name}：{replyTarget.content.slice(0, 28)}
          </span>
          <button
            type="button"
            aria-label="取消回复"
            onClick={onClearReplyTarget}
            className="cursor-pointer opacity-75 hover:opacity-100"
          >
            <X className="size-3" />
          </button>
        </Badge>
      )}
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
    spaceFiles,
    referencedFiles,
    onToggleReferencedFile,
    pendingQuoteText,
    onConsumeQuoteText,
  } = useContext(SpaceComposerContext);

  const mentionFiles = useMemo<MentionFile[]>(
    () =>
      spaceFiles.map((file) => ({
        id: file.id,
        filename: file.filename,
        versionNo: file.version_no,
        sourceLabel: spaceFileSourceLabel(file.source_type),
        description: file.producer_name,
      })),
    [spaceFiles],
  );
  const selectedFileIds = useMemo(() => referencedFiles.map((f) => f.id), [referencedFiles]);
  const handleToggleFileById = useCallback(
    (fileId: string) => {
      const target = spaceFiles.find((f) => f.id === fileId);
      if (target) onToggleReferencedFile(target);
    },
    [onToggleReferencedFile, spaceFiles],
  );

  useEffect(() => {
    if (!pendingQuoteText) return;
    aui.composer().setText(pendingQuoteText);
    onConsumeQuoteText();
  }, [aui, onConsumeQuoteText, pendingQuoteText]);

  return (
    <ComposerMentionInput
      employees={employees}
      members={members}
      mentionedAgentIds={mentionedAgentIds}
      onMentionIdsChange={onMentionIdsChange}
      mentionedUserIds={mentionedUserIds}
      onMentionUserIdsChange={onMentionUserIdsChange}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
      onSkillIdsChange={onSkillIdsChange}
      spaceFiles={mentionFiles}
      selectedFileIds={selectedFileIds}
      onToggleSpaceFile={handleToggleFileById}
      autoFocus={autoFocus}
      placeholder={placeholder}
    />
  );
}

function SpaceComposerStart() {
  const {
    employees,
    mentionedAgentIds,
    skills,
    selectedSkillIds,
    spaceFiles,
    referencedFiles,
    onToggleReferencedFile,
    onClearReferencedFiles,
    disabled,
  } = useContext(SpaceComposerContext);
  return (
    <div className="flex shrink-0 items-center gap-1">
      <ComposerStartControls
        employees={employees}
        mentionedAgentIds={mentionedAgentIds}
        skills={skills}
        selectedSkillIds={selectedSkillIds}
      />
      <SpaceFilePicker
        files={spaceFiles}
        selectedFiles={referencedFiles}
        onToggleFile={onToggleReferencedFile}
        onClearSelected={onClearReferencedFiles}
        disabled={disabled}
      />
    </div>
  );
}

function SpaceComposerEnd() {
  const { models, modelId, onModelChange } = useContext(SpaceComposerContext);
  if (models.length === 0) return null;
  return <ModelPicker models={models} modelId={modelId} onModelChange={onModelChange} />;
}

const SPACE_THREAD_COMPONENTS: ThreadComponents = {
  UserMessage: SpaceUserMessage,
  AssistantMessage: SpaceTimelineItem,
  ScrollToBottom: SpaceScrollToBottom,
  ComposerTop: SpaceComposerTop,
  ComposerInput: SpaceComposerInput,
  ComposerActionStart: SpaceComposerStart,
  ComposerActionEnd: SpaceComposerEnd,
};

/** 协作群聊主容器：未选中群时展示空态与快捷建群入口，选中后渲染群聊与右侧四标签统一工作区。 */
export function SpaceView() {
  const { spaceId } = useParams<{ spaceId?: string }>();
  const [createOpen, setCreateOpen] = useState(false);

  if (!spaceId) {
    return (
      <div className="flex h-full min-h-0 flex-1 items-center justify-center bg-background p-8">
        <EmptyState
          title="选择一个协作群或新建协作群"
          description="支持多位同事与多位 AI员工并发协作、共享群文件版本与全状态自动任务播报"
          action={
            <Button type="button" onClick={() => setCreateOpen(true)} className="gap-2">
              <Users className="size-4" />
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
  const navigate = useNavigate();
  const cache = useSpaceCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const workspaceWidthRef = useRef(workspaceWidth);
  const viewportRef = useRef<HTMLDivElement>(null);
  const lastMarkedSeqRef = useRef(0);
  const prevNotifiedSeqRef = useRef<number | null>(null);
  const [pageActive, setPageActive] = useState(
    () =>
      typeof document === 'undefined' ||
      (document.visibilityState === 'visible' && document.hasFocus()),
  );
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
  const [referencedFiles, setReferencedFiles] = useState<SpaceFile[]>([]);
  const [replyToSeq, setReplyToSeq] = useState<number | null>(null);
  const [pendingQuoteText, setPendingQuoteText] = useState<string | null>(null);
  const [sending, setSending] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const [expandedAgentKeys, setExpandedAgentKeys] = useState<Record<string, boolean>>({});
  const [attachmentAdapter] = useState(() => createYPointAttachmentAdapter());

  const spaceAgents = useMemo(() => agentsQuery.data ?? [], [agentsQuery.data]);
  const spaceMembers = useMemo(() => membersQuery.data ?? [], [membersQuery.data]);
  const spaceRuns = useMemo(() => runsQuery.data ?? [], [runsQuery.data]);
  const spaceFiles = useMemo(() => filesQuery.data ?? [], [filesQuery.data]);
  const spaceAutomations = useMemo(() => automationsQuery.data ?? [], [automationsQuery.data]);
  const spaceMessages = useMemo(() => messagesQuery.data?.items ?? [], [messagesQuery.data]);

  const filesByArtifactId = useMemo(
    () => new Map(spaceFiles.map((f) => [f.artifact_id, f])),
    [spaceFiles],
  );
  const membersByUserId = useMemo(
    () => new Map(spaceMembers.map((m) => [m.user_id, m])),
    [spaceMembers],
  );
  const messagesBySeq = useMemo(
    () => new Map(spaceMessages.map((m) => [m.seq, m])),
    [spaceMessages],
  );
  const agentMessagesByRunId = useMemo(() => {
    const map = new Map<string, SpaceMessage>();
    for (const msg of spaceMessages) {
      if (msg.run_id && msg.sender_type === 'agent') {
        map.set(msg.run_id, msg);
      }
    }
    return map;
  }, [spaceMessages]);
  const runsById = useMemo(() => new Map(spaceRuns.map((r) => [r.run_id, r])), [spaceRuns]);
  const automationsById = useMemo(
    () => new Map(spaceAutomations.map((a) => [a.id, a])),
    [spaceAutomations],
  );

  // 仅订阅正在落库交接中的 runId 列表，避免流式逐字增量触发整棵时间线重渲染
  const settlingRunKey = useSpaceLiveRuns((s) =>
    Object.values(s.entries)
      .filter((entry) => entry.spaceId === spaceId && entry.settling)
      .map((entry) => entry.runId)
      .sort()
      .join(','),
  );
  const settlingRunIds = useMemo(
    () => new Set(settlingRunKey ? settlingRunKey.split(',') : []),
    [settlingRunKey],
  );

  const timelineEntries = useMemo<SpaceTimelineEntry[]>(() => {
    const persistedRunIds = new Set<string>();
    const items: SpaceTimelineEntry[] = [];
    for (const msg of spaceMessages) {
      if (msg.run_id) persistedRunIds.add(msg.run_id);
      items.push({ kind: 'message', msg });
    }
    const liveRuns = spaceRuns
      .filter(
        (run) =>
          run.trigger_message_seq !== null &&
          run.trigger_message_seq !== undefined &&
          !persistedRunIds.has(run.run_id) &&
          (!terminalStates.has(run.state) || settlingRunIds.has(run.run_id)),
      )
      .sort((a, b) => {
        const diff = Date.parse(a.created_at) - Date.parse(b.created_at);
        if (Number.isFinite(diff) && diff !== 0) return diff;
        return a.run_id.localeCompare(b.run_id);
      });
    for (const run of liveRuns) {
      items.push({ kind: 'live_run', run });
    }
    return items;
  }, [settlingRunIds, spaceMessages, spaceRuns]);

  const activeObservedRuns = useMemo(
    () =>
      spaceRuns
        .filter(
          (run) =>
            run.trigger_message_seq !== null &&
            run.trigger_message_seq !== undefined &&
            !terminalStates.has(run.state),
        )
        .sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at))
        .slice(0, 4),
    [spaceRuns],
  );

  // 自动订阅当前群内活跃交互任务的共享 AG-UI 流，主时间线与任务标签页共用单连接
  useEffect(() => {
    if (activeObservedRuns.length === 0) return;
    const unsubscribes = activeObservedRuns.map((run) => {
      const unsub = subscribeSpaceRunCallbacks(run.run_id, {
        onFinish: () =>
          Promise.all([
            cache.refreshMessages(spaceId),
            cache.refreshRuns(spaceId),
            cache.refreshFiles(spaceId),
            cache.refreshList(),
          ]),
        onStateChange: () => {
          void cache.refreshRuns(spaceId);
          void cache.refreshList();
        },
        onResource: () => {
          void cache.refreshFiles(spaceId);
        },
      });
      ensureSpaceRunObserved(spaceId, run.run_id, {
        initialStartedAt: Date.parse(run.created_at) || undefined,
      });
      return unsub;
    });
    return () => {
      for (const unsub of unsubscribes) unsub();
    };
  }, [activeObservedRuns, cache, spaceId]);

  useEffect(() => () => stopSpaceLiveRuns(spaceId), [spaceId]);

  useEffect(() => {
    const syncActive = () =>
      setPageActive(document.visibilityState === 'visible' && document.hasFocus());
    document.addEventListener('visibilitychange', syncActive);
    window.addEventListener('focus', syncActive);
    window.addEventListener('blur', syncActive);
    return () => {
      document.removeEventListener('visibilitychange', syncActive);
      window.removeEventListener('focus', syncActive);
      window.removeEventListener('blur', syncActive);
    };
  }, []);

  // 自动上报当前用户已读游标（仅窗口可见且聚焦时标已读，切回窗口后自动补标）
  useEffect(() => {
    const maxSeq = spaceMessages.reduce((acc, m) => Math.max(acc, m.seq), 0);
    if (!space || !pageActive || maxSeq === 0) return;
    if (maxSeq <= lastMarkedSeqRef.current && (space.unread_count ?? 0) === 0) return;
    lastMarkedSeqRef.current = maxSeq;
    void spaceApi.markRead(space.id, maxSeq).then(() => {
      void cache.refreshList();
    });
  }, [cache, pageActive, space, spaceMessages]);

  // 当前群处于后台/失焦时收到他人或 AI 新消息，立即通过 SSE 触发原生系统桌面提醒
  useEffect(() => {
    const maxSeq = spaceMessages.reduce((acc, m) => Math.max(acc, m.seq), 0);
    if (prevNotifiedSeqRef.current === null) {
      if (messagesQuery.isFetched) prevNotifiedSeqRef.current = maxSeq;
      return;
    }
    const prevSeq = prevNotifiedSeqRef.current;
    if (maxSeq <= prevSeq) return;
    prevNotifiedSeqRef.current = maxSeq;

    if (!space) return;
    if (document.visibilityState === 'visible' && document.hasFocus()) return;

    const incoming = spaceMessages.filter(
      (m) => m.seq > prevSeq && !m.withdrawn && m.sender_user_id !== currentUser?.id,
    );
    const latest = incoming.at(-1);
    if (!latest) return;

    const mentionedMe = (latest.mentions ?? []).some(
      (m) => m.type === 'user' && currentUser?.id !== undefined && m.id === currentUser.id,
    );
    notifyGlobalMessage({
      title: mentionedMe ? `${space.title}（有人 @ 了你）` : space.title,
      body: `${latest.sender_name}: ${latest.content || '发来一条消息'}`,
      tag: `space-msg:${space.id}:${latest.seq}`,
      onClick: () => void navigate(`/chat/spaces/${space.id}`),
    });
  }, [currentUser?.id, messagesQuery.isFetched, navigate, space, spaceMessages]);

  const mentionEmployees = useMemo<Agent[]>(
    () =>
      spaceAgents
        .filter((a) => a.enabled)
        .map(
          (a) =>
            ({
              id: a.agent_id,
              name: a.name,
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
        name: memberDisplayName(m),
        department: null,
      })),
    [spaceMembers],
  );

  const agentTaskGroups = useMemo(
    () => aggregateSpaceAgentTasks(spaceAgents, spaceRuns),
    [spaceAgents, spaceRuns],
  );

  const taskTone = useMemo<SubagentTone>(() => {
    if (agentTaskGroups.some((g) => g.tone === 'warning')) return 'warning';
    if (agentTaskGroups.some((g) => g.tone === 'running')) return 'running';
    if (agentTaskGroups.some((g) => g.tone === 'error')) return 'error';
    return spaceRuns.length > 0 ? 'success' : 'muted';
  }, [agentTaskGroups, spaceRuns.length]);

  const automationTone = useMemo<SubagentTone>(() => {
    const tones = spaceAutomations.map((a) => automationStatusView(a).tone);
    if (tones.includes('error')) return 'error';
    if (tones.includes('warning')) return 'warning';
    if (tones.includes('running')) return 'running';
    return tones.includes('success') ? 'success' : 'muted';
  }, [spaceAutomations]);

  const convertMessage = useCallback(
    (entry: SpaceTimelineEntry): ThreadMessageLike => {
      if (entry.kind === 'live_run') {
        const createdAt = entry.run.created_at ? new Date(entry.run.created_at) : undefined;
        return {
          id: `live-run:${entry.run.run_id}`,
          role: 'assistant',
          content: [],
          createdAt: createdAt && !Number.isNaN(createdAt.getTime()) ? createdAt : undefined,
          status: { type: 'complete', reason: 'stop' } as const,
          metadata: { custom: { spaceLiveRun: entry.run } },
        };
      }
      const { msg } = entry;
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
    replyToSeq,
  });
  useEffect(() => {
    sendStateRef.current = {
      mentionedAgentIds,
      mentionedUserIds,
      selectedSkillIds,
      referencedFiles,
      replyToSeq,
    };
  }, [mentionedAgentIds, mentionedUserIds, referencedFiles, replyToSeq, selectedSkillIds]);

  const runtime = useExternalStoreRuntime<SpaceTimelineEntry>({
    isLoading: messagesQuery.isPending && spaceMessages.length === 0,
    isRunning: false,
    isSendDisabled: Boolean(space?.archived) || sending,
    messages: timelineEntries,
    convertMessage,
    adapters: { attachments: attachmentAdapter },
    onNew: async (msg) => {
      const snap = sendStateRef.current;
      const { input } = extractAppendPayload(
        msg,
        undefined,
        snap.mentionedAgentIds,
        snap.selectedSkillIds,
      );
      attachmentAdapter.reset();
      setSending(true);
      try {
        const artifactIds = [
          ...new Set([
            ...input.files.map((f) => f.id),
            ...snap.referencedFiles.map((f) => f.artifact_id),
          ]),
        ];
        const contextArtifactIds = [
          ...new Set([
            ...input.files.filter((f) => f.inContext).map((f) => f.id),
            ...snap.referencedFiles.map((f) => f.artifact_id),
          ]),
        ];
        const created = await spaceApi.sendMessage(spaceId, {
          content: input.text,
          mention_agent_ids: snap.mentionedAgentIds,
          mention_user_ids: snap.mentionedUserIds,
          reply_to_seq: snap.replyToSeq ?? undefined,
          artifact_ids: artifactIds,
          context_artifact_ids: contextArtifactIds,
          skill_ids: snap.selectedSkillIds,
          require_mcp_approval: false,
        });
        setMentionedAgentIds([]);
        setMentionedUserIds([]);
        setSelectedSkillIds([]);
        setReferencedFiles([]);
        setReplyToSeq(null);
        for (const spawned of created.runs ?? []) {
          ensureSpaceRunObserved(spaceId, spawned.run_id, {
            initialStartedAt: Date.parse(spawned.created_at) || undefined,
          });
        }
        await Promise.all([
          cache.refreshMessages(spaceId),
          cache.refreshRuns(spaceId),
          cache.refreshFiles(spaceId),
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

  const handlePublishMessage = useCallback(
    async (messageId: string) => {
      try {
        await spaceApi.publishMessage(spaceId, messageId, true);
        await Promise.all([cache.refreshMessages(spaceId), cache.refreshFiles(spaceId)]);
        toast.success('已公开到全群');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '公开消息失败');
      }
    },
    [cache, spaceId],
  );

  const handleWithdrawMessage = useCallback(
    async (messageId: string) => {
      try {
        await spaceApi.withdrawMessage(spaceId, messageId);
        await Promise.all([cache.refreshMessages(spaceId), cache.refreshList()]);
        toast.success('已撤回消息');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '撤回消息失败');
      }
    },
    [cache, spaceId],
  );

  const handleApproveAutomation = useCallback(
    async (runId: string, interruptId: string, decision: 'once' | 'standing_grant' | 'reject') => {
      try {
        await resolveInterrupt(
          runId,
          interruptId,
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
          cache.refreshRuns(spaceId),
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
        await spaceApi.triggerAutomation(spaceId, automationId);
        await Promise.all([cache.refreshAutomations(spaceId), cache.refreshMessages(spaceId)]);
        toast.success('已发起重试');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '重试失败');
      }
    },
    [cache, spaceId],
  );

  const handleQuoteFollowUp = useCallback((msg: SpaceMessage) => {
    setReplyToSeq(msg.seq);
    if (msg.sender_agent_id) {
      setMentionedAgentIds((prev) =>
        prev.includes(msg.sender_agent_id!) ? prev : [...prev, msg.sender_agent_id!],
      );
      setPendingQuoteText(`@${msg.sender_name} `);
    }
  }, []);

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

  const handleToggleAgentExpand = useCallback((key: string, nextOpen: boolean) => {
    setExpandedAgentKeys((prev) => ({ ...prev, [key]: nextOpen }));
  }, []);

  const handleToggleReferencedFile = useCallback((file: SpaceFile) => {
    setReferencedFiles((prev) =>
      prev.some((f) => f.id === file.id) ? prev.filter((f) => f.id !== file.id) : [...prev, file],
    );
  }, []);

  const chatActions = useMemo<ChatActions>(
    () => ({
      sessionId: spaceId,
      agentName: space?.title ?? '协作群',
      decide: async () => undefined,
      previewFile: openFilePreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
      openSubagent: (target) =>
        openTaskTab(target.runId ?? target.threadId, target.title, 'running'),
    }),
    [openFilePreview, openTaskTab, space?.title, spaceId],
  );

  const messageActions = useMemo<SpaceMessageActions>(
    () => ({
      currentUserId: currentUser?.id,
      filesByArtifactId,
      membersByUserId,
      messagesBySeq,
      runsById,
      automationsById,
      onOpenTask: openTaskTab,
      onOpenAutomation: openAutomationTab,
      onLocateMessage: locateMessage,
      onQuoteFollowUp: handleQuoteFollowUp,
      onPublishMessage: handlePublishMessage,
      onWithdrawMessage: handleWithdrawMessage,
      onApproveAutomation: handleApproveAutomation,
      onRetryAutomation: handleRetryAutomation,
    }),
    [
      automationsById,
      currentUser?.id,
      filesByArtifactId,
      handleApproveAutomation,
      handlePublishMessage,
      handleQuoteFollowUp,
      handleRetryAutomation,
      handleWithdrawMessage,
      locateMessage,
      membersByUserId,
      messagesBySeq,
      openAutomationTab,
      openTaskTab,
      runsById,
    ],
  );

  const replyTarget = replyToSeq !== null ? messagesBySeq.get(replyToSeq) : undefined;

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
      spaceFiles,
      referencedFiles,
      onToggleReferencedFile: handleToggleReferencedFile,
      onRemoveReferencedFile: (fileId) =>
        setReferencedFiles((prev) => prev.filter((f) => f.id !== fileId)),
      onClearReferencedFiles: () => setReferencedFiles([]),
      replyTarget,
      onClearReplyTarget: () => setReplyToSeq(null),
      pendingQuoteText,
      onConsumeQuoteText: () => setPendingQuoteText(null),
      disabled: Boolean(space?.archived) || sending,
    }),
    [
      handleModelChange,
      handleToggleReferencedFile,
      mentionEmployees,
      mentionMembers,
      mentionedAgentIds,
      mentionedUserIds,
      modelOptions,
      pendingQuoteText,
      referencedFiles,
      replyTarget,
      selectedSkillIds,
      sending,
      skills,
      space?.archived,
      space?.default_model_id,
      spaceFiles,
    ],
  );

  if (spaceQuery.isPending && !space) {
    return (
      <div className="flex h-full min-h-0 flex-1 flex-col gap-4 p-6">
        <Skeleton className="h-10 w-64" />
        <Skeleton className="h-24 w-full rounded-xl" />
        <Skeleton className="h-24 w-3/4 rounded-xl" />
      </div>
    );
  }

  if (!space) {
    return (
      <div className="flex h-full min-h-0 flex-1 items-center justify-center bg-background p-8">
        <EmptyState
          title="协作群暂未就绪"
          description="协作群不存在或后端接口暂未开放"
          action={
            <Button type="button" variant="outline" onClick={() => setCreateOpen(true)}>
              新建协作群
            </Button>
          }
        />
        <CreateSpaceDialog open={createOpen} onOpenChange={setCreateOpen} />
      </div>
    );
  }

  const isAdmin = space.current_user_role === 'owner' || space.current_user_role === 'admin';
  const canManageAutomations = space.automation_manage_policy === 'all_members' || isAdmin;

  const mainPane = (
    <section className="relative flex h-full min-h-0 flex-1 flex-col overflow-hidden bg-background">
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
              : '发送消息，@ AI员工或同事，# 引用群文件，/ 使用技能'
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
      resolveTaskTone={(runId, fallback) => {
        const summary = runsById.get(runId);
        return summary ? subagentStateTone(summary.state, summary.interrupt_kind) : fallback;
      }}
      tasksPanel={
        <SpaceTasksPanel
          spaceId={spaceId}
          spaceArchived={Boolean(space.archived)}
          agents={spaceAgents}
          runs={spaceRuns}
          messagesBySeq={messagesBySeq}
          expandedKeys={expandedAgentKeys}
          onToggleExpand={handleToggleAgentExpand}
          refreshing={runsQuery.isFetching}
          onRefresh={() => void cache.refreshRuns(spaceId)}
          onOpenTask={tabs.openTaskTab}
        />
      }
      filesPanel={
        <SpaceFilesPanel
          spaceId={spaceId}
          files={spaceFiles}
          members={spaceMembers}
          currentUserId={currentUser?.id}
          canManage={isAdmin}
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
      renderTaskTab={(runId, title) => {
        const summary = runsById.get(runId);
        const triggerMsg =
          summary?.trigger_message_seq !== null && summary?.trigger_message_seq !== undefined
            ? messagesBySeq.get(summary.trigger_message_seq)
            : undefined;
        return (
          <SpaceTaskTab
            key={runId}
            spaceId={spaceId}
            runId={runId}
            fallbackTitle={title}
            runSummary={summary}
            triggerMessage={triggerMsg}
            replyMessage={agentMessagesByRunId.get(runId)}
            onBack={() => tabs.openRoot('tasks')}
            onOpenFiles={() => tabs.openRoot('files')}
          />
        );
      }}
      renderAutomationTab={(automationId, title) => (
        <SpaceAutomationDetailTab
          key={automationId}
          spaceId={spaceId}
          automationId={automationId}
          automation={spaceAutomations.find((a) => a.id === automationId)}
          agents={spaceAgents}
          fallbackTitle={title}
          canManage={canManageAutomations}
          onBack={() => tabs.openRoot('automations')}
          onDeleted={() => tabs.closeTab(`automation:${automationId}`)}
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
