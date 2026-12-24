import {
  AssistantRuntimeProvider,
  useAui,
  useExternalStoreRuntime,
  type ThreadMessageLike,
} from '@assistant-ui/react';
import {
  ArrowDown,
  ArrowUp,
  Bot,
  FileText,
  MessageSquarePlus,
  Reply,
  Sparkles,
  UserPlus,
  Users,
  X,
} from 'lucide-react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ChangeEvent,
} from 'react';
import { Navigate, useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import type { Agent, ThinkingMode } from '@/api/agents';
import { terminalStates, type ArtifactAnnotationOut, type FileRef } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import {
  spaceApi,
  type SpaceFile,
  type SpaceMention,
  type SpaceMessage,
  type SpaceMessageCreateInput,
  type SpaceRunSummary,
  type SpaceSession,
  type SpaceStreamEvent,
} from '@/api/spaces';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { EmptyState } from '@/components/EmptyState';
import { GroupAvatar, type GroupAvatarSeed } from '@/components/EntityAvatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import {
  dispatchAnnotationsForScope,
  getScopeDraftAnnotations,
  spaceAnnotationScope,
  toAnnotationPayload,
  useAnnotationDraftStore,
  useRegisterAnnotationSender,
  useScopeDraftAnnotations,
} from '@/features/agent-runtime/annotationDraftStore';
import { AnnotationDraftChips } from '@/features/agent-runtime/ArtifactAnnotationsCard';
import {
  createSessionAttachmentAdapter,
  extractAppendPayload,
} from '@/features/agent-runtime/attachmentAdapter';
import { ChatActionsContext, type ChatActions } from '@/features/agent-runtime/chatContext';
import { ComposerStartControls } from '@/features/agent-runtime/Composer';
import { downloadFile } from '@/features/agent-runtime/download';
import {
  ComposerMentionInput,
  parseMentionReferences,
  type MentionFile,
  type MentionMember,
  type MentionSpaceAssistant,
} from '@/features/agent-runtime/MentionInput';
import { ModelPicker, type ModelOption } from '@/features/agent-runtime/ModelPicker';
import { useRunObservations } from '@/features/agent-runtime/runObserver';
import { ScrollToBottom } from '@/features/agent-runtime/ScrollToBottom';
import { subagentStateTone, type SubagentTone } from '@/features/agent-runtime/subagentStatus';
import { resolveInterrupt } from '@/features/agent-runtime/submit';
import { filterUploadFiles, useUploadLimits } from '@/features/agent-runtime/uploadLimits';
import { WorkspaceSplitLayout } from '@/features/agent-runtime/WorkspaceDrawerShell';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { useChatSkills, useSessionModels } from '@/hooks/useCatalogQueries';
import { useUiStore } from '@/layouts/uiStore';
import { randomUuid } from '@/utils/id';
import {
  modelThinkingCapabilities,
  normalizeThinkingMode,
  toRunThinkingMode,
  type ModelThinkingCapabilities,
} from '@/utils/thinkingMode';
import { CreateSpaceDialog } from './CreateSpaceDialog';
import {
  useSpace,
  useSpaceAgents,
  useSpaceAutomations,
  useSpaceBlackboard,
  useSpaceCache,
  useSpaceFiles,
  useSpaceMembers,
  useSpaceRuns,
  useSpaces,
  useSpaceSessions,
} from './queries';
import { SpaceAutomationDetailTab } from './SpaceAutomationDetailTab';
import { automationStatusView, SpaceAutomationsPanel } from './SpaceAutomationsPanel';
import { SpaceFilePicker, spaceFileSourceLabel } from './SpaceFilePicker';
import { SpaceFilesPanel } from './SpaceFilesPanel';
import { memberDisplayName, SpaceGroupInfoPanel } from './SpaceGroupInfoPanel';
import { SpaceHeader } from './SpaceHeader';
import {
  ensureSpaceRunObserved,
  stopSpaceLiveRuns,
  subscribeSpaceRunCallbacks,
} from './spaceLiveRuns';
import { SpaceLookupProvider } from './spaceLookupContext';
import {
  SpaceMessageActionsContext,
  SpaceTimelineItem,
  SpaceUserMessage,
  type SpaceMessageActions,
  type SpaceOptimisticMeta,
} from './SpaceMessages';
import { SpacePendingApprovalDock } from './SpacePendingApprovalDock';
import { aggregateSpaceAgentTasks, cleanTopicTitle, SpaceTasksPanel } from './SpaceTasksPanel';
import { SpaceTaskTab } from './SpaceTaskTab';
import { SpaceWorkspace, useSpaceWorkspaceTabs } from './SpaceWorkspace';
import { useSpaceEvents } from './useSpaceEvents';
import { useSpaceMessageWindow } from './useSpaceMessageWindow';

interface OptimisticSpaceEntry {
  localId: string;
  status: 'sending' | 'failed';
  errorMessage?: string;
  msg: SpaceMessage;
  requestBody: SpaceMessageCreateInput;
  hasAttachments: boolean;
}

export type SpaceTimelineEntry =
  | { kind: 'message'; msg: SpaceMessage }
  | { kind: 'optimistic'; entry: OptimisticSpaceEntry }
  | { kind: 'live_run'; run: SpaceRunSummary };

const MESSAGE_ENTRY_CACHE = new WeakMap<SpaceMessage, SpaceTimelineEntry>();

export interface ContinuedSpaceSession {
  sessionId: string;
  title: string;
  agentId: number | null;
  agentName: string;
  isSpaceAssistant: boolean;
}

interface SpaceComposerContextValue {
  annotationScope?: string;
  spaceAssistant: MentionSpaceAssistant | null;
  mentionSpaceAssistant: boolean;
  onMentionSpaceAssistantChange: (next: boolean) => void;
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
  thinkingCapabilities: ModelThinkingCapabilities;
  thinkingMode: ThinkingMode;
  onThinkingModeChange: (mode: ThinkingMode) => void;
  spaceFiles: SpaceFile[];
  referencedFiles: SpaceFile[];
  onToggleReferencedFile: (file: SpaceFile) => void;
  onRemoveReferencedFile: (fileId: string) => void;
  onClearReferencedFiles: () => void;
  continuedSession: ContinuedSpaceSession | null;
  onClearContinuedSession: () => void;
  replyTarget?: SpaceMessage;
  onClearReplyTarget: () => void;
  onRegisterInsertText: (fn: ((text: string) => void) | null) => void;
  hasNewerWindow: boolean;
  onJumpToLatest: () => void;
  disabled?: boolean;
  spaceId: string;
  spaceRuns: SpaceRunSummary[];
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  spaceTitle: string;
  humanCount: number;
  agentCount: number;
  avatarSeeds: GroupAvatarSeed[];
  onOpenMembers: () => void;
}

const SpaceComposerContext = createContext<SpaceComposerContextValue>({
  spaceAssistant: null,
  mentionSpaceAssistant: false,
  onMentionSpaceAssistantChange: () => undefined,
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
  thinkingCapabilities: { supportsReasoning: false, supportsReasoningEffort: false },
  thinkingMode: 'auto',
  onThinkingModeChange: () => undefined,
  spaceFiles: [],
  referencedFiles: [],
  onToggleReferencedFile: () => undefined,
  onRemoveReferencedFile: () => undefined,
  onClearReferencedFiles: () => undefined,
  continuedSession: null,
  onClearContinuedSession: () => undefined,
  onClearReplyTarget: () => undefined,
  onRegisterInsertText: () => undefined,
  hasNewerWindow: false,
  onJumpToLatest: () => undefined,
  disabled: false,
  spaceId: '',
  spaceRuns: [],
  onOpenTask: () => undefined,
  spaceTitle: '',
  humanCount: 0,
  agentCount: 0,
  avatarSeeds: [],
  onOpenMembers: () => undefined,
});

/** 新建协作群初始空态欢迎区（02.23）：四宫格群头像、成员就绪提示与快捷 @ 提及胶囊。 */
function SpaceWelcome() {
  const aui = useAui();
  const {
    spaceTitle,
    humanCount,
    agentCount,
    avatarSeeds,
    spaceAssistant,
    employees,
    onOpenMembers,
  } = useContext(SpaceComposerContext);

  const insertMention = (name: string) => {
    const token = `@${name} `;
    const cur = aui.composer().getState().text;
    if (!cur.includes(`@${name}`)) {
      aui.composer().setText(cur ? `${cur.trimEnd()} ${token}` : token);
    }
  };

  const quickAgents = employees.slice(0, 3);
  const totalCount = humanCount + agentCount;

  return (
    <div className="mb-6 flex flex-col items-center gap-3 px-2 text-center">
      <GroupAvatar
        title={spaceTitle || '协作群'}
        members={avatarSeeds}
        memberCount={humanCount}
        agentCount={agentCount}
        size="lg"
      />
      <h2 className="text-xl font-semibold tracking-tight text-foreground">
        {spaceTitle || '新建协作群'}
      </h2>
      <p className="max-w-2xl text-sm text-pretty text-muted-foreground">
        {totalCount} 位成员已就绪（{humanCount} 位同事 · {agentCount} 位 AI员工），@ 对应
        AI员工或直接发送消息开始协作
      </p>
      <div className="mt-1 flex flex-wrap items-center justify-center gap-2">
        {spaceAssistant && (
          <button
            type="button"
            onClick={() => insertMention(spaceAssistant.name)}
            className="inline-flex h-8 cursor-pointer items-center gap-1.5 rounded-full border border-border bg-[var(--nw-surface-muted)] px-3 text-xs font-medium text-foreground transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
          >
            <Sparkles className="size-3.5 text-primary" />
            <span>@{spaceAssistant.name}</span>
          </button>
        )}
        {quickAgents.map((emp) => (
          <button
            key={emp.id}
            type="button"
            onClick={() => insertMention(emp.name)}
            className="inline-flex h-8 cursor-pointer items-center gap-1.5 rounded-full border border-border bg-[var(--nw-surface-muted)] px-3 text-xs font-medium text-foreground transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
          >
            <Bot className="size-3.5 text-primary" />
            <span>@{emp.name}</span>
          </button>
        ))}
        <button
          type="button"
          onClick={onOpenMembers}
          className="inline-flex h-8 cursor-pointer items-center gap-1.5 rounded-full border border-border bg-[var(--nw-surface-muted)] px-3 text-xs font-medium text-muted-foreground transition-colors hover:border-[var(--nw-border-strong)] hover:text-foreground"
        >
          <UserPlus className="size-3.5" />
          <span>邀请同事</span>
        </button>
      </div>
    </div>
  );
}

function SpaceScrollToBottom() {
  const { hasNewerWindow, onJumpToLatest } = useContext(SpaceComposerContext);
  if (hasNewerWindow) {
    return (
      <div className="mb-2 flex justify-center">
        <Button
          type="button"
          variant="outline"
          size="xs"
          onClick={onJumpToLatest}
          className="h-7 gap-1 rounded-full border-[var(--nw-primary-border)] bg-card px-3 text-xs text-[var(--nw-type-accent)] shadow-sm hover:bg-[var(--nw-primary-subtle)]"
        >
          <ArrowDown className="size-3" />
          回到最新消息
        </Button>
      </div>
    );
  }
  return <ScrollToBottom hasNew={false} />;
}

function SpaceComposerTop() {
  const {
    annotationScope,
    spaceId,
    spaceRuns,
    onOpenTask,
    continuedSession,
    onClearContinuedSession,
    referencedFiles,
    onRemoveReferencedFile,
    replyTarget,
    onClearReplyTarget,
  } = useContext(SpaceComposerContext);

  const hasChips = Boolean(continuedSession || replyTarget || referencedFiles.length > 0);

  return (
    <>
      <AnnotationDraftChips scope={annotationScope} />
      {spaceId && (
        <SpacePendingApprovalDock spaceId={spaceId} runs={spaceRuns} onOpenTask={onOpenTask} />
      )}
      {hasChips && (
        <div className="mb-2 flex flex-wrap items-center gap-1.5">
          {continuedSession && (
            <Badge
              variant="outline"
              className="gap-1.5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              <MessageSquarePlus className="size-3 shrink-0" />
              <span className="max-w-64 truncate">
                续接话题 · {continuedSession.agentName}：{continuedSession.title}
              </span>
              <button
                type="button"
                aria-label="取消续接话题"
                onClick={onClearContinuedSession}
                className="cursor-pointer opacity-75 hover:opacity-100"
              >
                <X className="size-3" />
              </button>
            </Badge>
          )}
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
      )}
    </>
  );
}

function SpaceComposerInput({
  autoFocus,
  placeholder,
  compact,
}: {
  autoFocus: boolean;
  placeholder?: string | undefined;
  compact?: boolean | undefined;
}) {
  const aui = useAui();
  const {
    spaceAssistant,
    mentionSpaceAssistant,
    onMentionSpaceAssistantChange,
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
    onRegisterInsertText,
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
    onRegisterInsertText((text: string) => {
      const token = text.trim();
      const existing = aui.composer().getState().text;
      if (!existing.trim()) {
        aui.composer().setText(text);
      } else if (token && !existing.includes(token)) {
        aui.composer().setText(`${token} ${existing}`);
      }
    });
    return () => onRegisterInsertText(null);
  }, [aui, onRegisterInsertText]);

  return (
    <ComposerMentionInput
      spaceAssistant={spaceAssistant}
      mentionSpaceAssistant={mentionSpaceAssistant}
      onMentionSpaceAssistantChange={onMentionSpaceAssistantChange}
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
      compact={compact}
    />
  );
}

function SpaceComposerStart() {
  const {
    spaceAssistant,
    mentionSpaceAssistant,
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
        spaceAssistant={spaceAssistant}
        mentionSpaceAssistant={mentionSpaceAssistant}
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
  const {
    models,
    modelId,
    onModelChange,
    thinkingCapabilities,
    thinkingMode,
    onThinkingModeChange,
    disabled,
  } = useContext(SpaceComposerContext);
  if (models.length === 0) return null;
  return (
    <ModelPicker
      models={models}
      modelId={modelId}
      onModelChange={onModelChange}
      thinkingMode={thinkingMode}
      onThinkingModeChange={onThinkingModeChange}
      thinkingCapabilities={thinkingCapabilities}
      disabled={disabled}
    />
  );
}

const SPACE_THREAD_COMPONENTS: ThreadComponents = {
  Welcome: SpaceWelcome,
  UserMessage: SpaceUserMessage,
  AssistantMessage: SpaceTimelineItem,
  ScrollToBottom: SpaceScrollToBottom,
  ComposerTop: SpaceComposerTop,
  ComposerInput: SpaceComposerInput,
  ComposerActionStart: SpaceComposerStart,
  ComposerActionEnd: SpaceComposerEnd,
};

/** 协作群聊主容器：未指定群时默认进入列表中的第一个协作群，仅在暂无协作群时展示空态与快捷建群入口。 */
export function SpaceView() {
  const { spaceId } = useParams<{ spaceId?: string }>();

  if (!spaceId) {
    return <SpaceDefaultLanding />;
  }

  return <SpaceConversation key={spaceId} spaceId={spaceId} />;
}

function SpaceDefaultLanding() {
  const { data: spaces = [], isPending } = useSpaces(false);
  const [createOpen, setCreateOpen] = useState(false);
  const firstSpaceId = spaces[0]?.id;

  if (firstSpaceId) {
    return <Navigate to={`/chat/spaces/${firstSpaceId}`} replace />;
  }

  if (isPending) {
    return (
      <div className="flex h-full min-h-0 flex-1 flex-col gap-4 bg-background p-6">
        <Skeleton className="h-10 w-48 rounded-lg" />
        <Skeleton className="h-24 w-full max-w-2xl rounded-xl" />
        <Skeleton className="h-24 w-full max-w-xl rounded-xl" />
      </div>
    );
  }

  return (
    <div className="flex h-full min-h-0 flex-1 items-center justify-center bg-background p-8">
      <EmptyState
        title="暂无协作群"
        description="新建一个协作群，支持多位同事与多位 AI员工并发协作、共享群文件版本与全状态自动任务播报"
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

function SpaceConversation({ spaceId }: { spaceId: string }) {
  const navigate = useNavigate();
  const cache = useSpaceCache();
  const workspaceWidth = useUiStore((s) => s.chatPanels.workspace);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const viewportRef = useRef<HTMLDivElement>(null);
  const fileUploadInputRef = useRef<HTMLInputElement>(null);
  const [uploadingSpaceFiles, setUploadingSpaceFiles] = useState(false);
  const [spaceUploadProgress, setSpaceUploadProgress] = useState<number | null>(null);
  const lastMarkedSeqRef = useRef(0);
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
  const blackboardQuery = useSpaceBlackboard(spaceId, tabs.open && tabs.section === 'tasks');
  const runsQuery = useSpaceRuns(spaceId);
  const filesQuery = useSpaceFiles(spaceId);
  const automationsQuery = useSpaceAutomations(spaceId);
  const membersQuery = useSpaceMembers(spaceId);
  const agentsQuery = useSpaceAgents(spaceId);
  const sessionsQuery = useSpaceSessions(spaceId, true);

  const space = spaceQuery.data;
  const annotationScope = spaceAnnotationScope(spaceId);
  const draftAnnotations = useScopeDraftAnnotations(annotationScope);
  const messageWindow = useSpaceMessageWindow({
    spaceId,
    spaceLastSeq: space?.last_seq ?? 0,
    viewportRef,
  });

  const {
    locateMessage: locateWindowMessage,
    patchWithdrawn,
    patchRunAutoSensed,
    jumpToLatest,
    handleViewportScroll,
    loadOlder,
  } = messageWindow;

  const handleSpaceEvent = useCallback(
    (event: SpaceStreamEvent) => {
      if (event.type === 'message.withdrawn') {
        const messageId =
          typeof event.payload.message_id === 'string' ? event.payload.message_id : undefined;
        if (messageId) patchWithdrawn(messageId, event.seq);
        return;
      }
      if (event.type === 'run.state' || event.type === 'run.snapshot') {
        const seq =
          typeof event.payload.trigger_message_seq === 'number'
            ? event.payload.trigger_message_seq
            : undefined;
        const autoSensed = event.payload.auto_sensed === true ? true : undefined;
        const topicTitle =
          typeof event.payload.topic_title === 'string' ? event.payload.topic_title : undefined;
        const sessionId =
          typeof event.payload.session_id === 'string' ? event.payload.session_id : undefined;
        if (seq !== undefined && (autoSensed || topicTitle || sessionId)) {
          patchRunAutoSensed(seq, { autoSensed, topicTitle, sessionId });
        }
      }
    },
    [patchRunAutoSensed, patchWithdrawn],
  );

  const handleSpaceDeleted = useCallback(() => {
    toast.info('当前协作群已被解散');
    void navigate('/chat/spaces');
  }, [navigate]);

  useSpaceEvents(space?.id, space?.last_seq ?? 0, {
    onMessageEvent: handleSpaceEvent,
    onSpaceDeleted: handleSpaceDeleted,
  });

  const [mentionSpaceAssistant, setMentionSpaceAssistant] = useState(false);
  const [mentionedAgentIds, setMentionedAgentIds] = useState<number[]>([]);
  const [mentionedUserIds, setMentionedUserIds] = useState<number[]>([]);
  const [selectedSkillIds, setSelectedSkillIds] = useState<number[]>([]);
  const [referencedFiles, setReferencedFiles] = useState<SpaceFile[]>([]);
  const [continuedSession, setContinuedSession] = useState<ContinuedSpaceSession | null>(null);
  const [replyToSeq, setReplyToSeq] = useState<number | null>(null);
  const [insertComposerText, setInsertComposerText] = useState<((text: string) => void) | null>(
    null,
  );
  const registerInsertComposerText = useCallback((fn: ((text: string) => void) | null) => {
    setInsertComposerText(() => fn);
  }, []);
  const [optimisticMessages, setOptimisticMessages] = useState<OptimisticSpaceEntry[]>([]);
  const [uploadedFileRefs, setUploadedFileRefs] = useState<Record<string, FileRef>>({});
  const [thinkingMode, setThinkingMode] = useState<ThinkingMode>('auto');
  const [createOpen, setCreateOpen] = useState(false);
  const [expandedAgentKeys, setExpandedAgentKeys] = useState<Record<string, boolean>>({});
  const uploadLimits = useUploadLimits();
  const [attachmentAdapter] = useState(() => createSessionAttachmentAdapter());
  useEffect(() => {
    attachmentAdapter.setLimits(uploadLimits);
  }, [attachmentAdapter, uploadLimits]);

  const spaceAgents = useMemo(() => agentsQuery.data ?? [], [agentsQuery.data]);
  const spaceMembers = useMemo(() => membersQuery.data ?? [], [membersQuery.data]);
  const spaceRuns = useMemo(() => runsQuery.data ?? [], [runsQuery.data]);
  const spaceFiles = useMemo(() => filesQuery.data ?? [], [filesQuery.data]);
  const spaceAutomations = useMemo(() => automationsQuery.data ?? [], [automationsQuery.data]);
  const spaceSessions = useMemo(() => sessionsQuery.data ?? [], [sessionsQuery.data]);
  const spaceMessages = messageWindow.messages;
  const sessionsById = useMemo(() => new Map(spaceSessions.map((s) => [s.id, s])), [spaceSessions]);

  const filesByArtifactId = useMemo(
    () => new Map(spaceFiles.map((f) => [f.artifact_id, f])),
    [spaceFiles],
  );
  const fallbackFilesByArtifactId = useMemo(
    () => new Map(Object.entries(uploadedFileRefs)),
    [uploadedFileRefs],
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
  const runsById = useMemo(() => {
    const map = new Map<string, SpaceRunSummary>();
    for (const r of spaceRuns) {
      map.set(r.run_id, r);
      for (const child of r.children ?? []) {
        map.set(child.run_id, child);
      }
    }
    return map;
  }, [spaceRuns]);
  const automationsById = useMemo(
    () => new Map(spaceAutomations.map((a) => [a.id, a])),
    [spaceAutomations],
  );

  // 仅订阅正在落库交接中的 runId 列表，避免流式逐字增量触发整棵时间线重渲染
  const groupKey = `space:${spaceId}`;
  const settlingRunKey = useRunObservations((s) =>
    Object.values(s.entries)
      .filter((entry) => entry.group === groupKey && entry.phase === 'settling')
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
      let cached = MESSAGE_ENTRY_CACHE.get(msg);
      if (!cached) {
        cached = { kind: 'message', msg };
        MESSAGE_ENTRY_CACHE.set(msg, cached);
      }
      items.push(cached);
    }
    for (const entry of optimisticMessages) {
      items.push({ kind: 'optimistic', entry });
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
  }, [optimisticMessages, settlingRunIds, spaceMessages, spaceRuns]);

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
            cache.refreshBlackboard(spaceId),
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
        initialStartedAt: Date.parse(run.started_at ?? run.created_at) || undefined,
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

  // 自动上报当前用户已读游标（仅窗口可见、聚焦且处于最新消息流尾部时标已读；后台桌面通知由全局 useGlobalSpaceNotifications 统一负责）
  useEffect(() => {
    const maxSeq = spaceMessages.reduce((acc, m) => Math.max(acc, m.seq), 0);
    if (!space || !pageActive || messageWindow.hasNewer || maxSeq === 0) return;
    if (maxSeq <= lastMarkedSeqRef.current && (space.unread_count ?? 0) === 0) return;
    lastMarkedSeqRef.current = maxSeq;
    void spaceApi.markRead(space.id, maxSeq).then(() => {
      void cache.refreshList();
    });
  }, [cache, messageWindow.hasNewer, pageActive, space, spaceMessages]);

  const assistantAgent = useMemo(
    () => spaceAgents.find((a) => a.is_space_assistant),
    [spaceAgents],
  );

  const spaceAssistantMeta = useMemo<MentionSpaceAssistant | null>(
    () => ({
      name: assistantAgent?.name ?? '群助手',
      description: assistantAgent?.description ?? '协作空间内置群助手',
    }),
    [assistantAgent],
  );

  const mentionEmployees = useMemo<Agent[]>(
    () =>
      spaceAgents
        .filter(
          (a) =>
            !a.is_space_assistant && a.enabled && a.agent_id !== null && a.agent_id !== undefined,
        )
        .map(
          (a) =>
            ({
              id: a.agent_id as number,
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

  const memberTone = useMemo<SubagentTone | undefined>(
    () =>
      spaceAgents.some((a) => a.credential_healthy === false || !a.enabled) ? 'warning' : undefined,
    [spaceAgents],
  );

  const convertMessage = useCallback(
    (entry: SpaceTimelineEntry): ThreadMessageLike => {
      if (entry.kind === 'optimistic') {
        const { entry: opt } = entry;
        const createdAt = opt.msg.created_at ? new Date(opt.msg.created_at) : undefined;
        const optimisticMeta: SpaceOptimisticMeta = {
          localId: opt.localId,
          status: opt.status,
          errorMessage: opt.errorMessage,
        };
        return {
          id: `optimistic:${opt.localId}`,
          role: 'user',
          content: opt.msg.content ? [{ type: 'text', text: opt.msg.content }] : [],
          createdAt: createdAt && !Number.isNaN(createdAt.getTime()) ? createdAt : undefined,
          metadata: { custom: { spaceMsg: opt.msg, spaceOptimistic: optimisticMeta } },
        };
      }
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

  const spaceDefaultModelId = space?.default_model_id;
  const sessionModelList = useMemo(() => sessionModels.data ?? [], [sessionModels.data]);
  const defaultSpaceModel = useMemo(
    () =>
      sessionModelList.find((m) => m.default_slots.includes('chat_default')) ??
      sessionModelList.find((m) => m.selectable),
    [sessionModelList],
  );
  const activeSpaceModel = useMemo(
    () =>
      (spaceDefaultModelId != null
        ? sessionModelList.find((m) => m.id === spaceDefaultModelId)
        : undefined) ?? defaultSpaceModel,
    [defaultSpaceModel, sessionModelList, spaceDefaultModelId],
  );
  const thinkingCaps = useMemo(
    () => modelThinkingCapabilities(activeSpaceModel),
    [activeSpaceModel],
  );
  const effectiveThinkingMode = normalizeThinkingMode(thinkingMode, thinkingCaps);
  const submittedThinkingMode = toRunThinkingMode(thinkingMode, thinkingCaps);

  const sendStateRef = useRef({
    mentionSpaceAssistant,
    mentionedAgentIds,
    mentionedUserIds,
    selectedSkillIds,
    referencedFiles,
    continuedSession,
    replyToSeq,
    thinkingMode: submittedThinkingMode,
  });
  useEffect(() => {
    sendStateRef.current = {
      mentionSpaceAssistant,
      mentionedAgentIds,
      mentionedUserIds,
      selectedSkillIds,
      referencedFiles,
      continuedSession,
      replyToSeq,
      thinkingMode: submittedThinkingMode,
    };
  }, [
    continuedSession,
    mentionSpaceAssistant,
    mentionedAgentIds,
    mentionedUserIds,
    referencedFiles,
    replyToSeq,
    selectedSkillIds,
    submittedThinkingMode,
  ]);

  const dispatchOptimisticSend = useCallback(
    async (entry: OptimisticSpaceEntry) => {
      try {
        const created = await spaceApi.sendMessage(spaceId, entry.requestBody, entry.localId);
        const { hasGap } = cache.appendMessage(spaceId, created.message);
        if (created.runs && created.runs.length > 0) {
          cache.upsertRuns(spaceId, created.runs);
          for (const spawned of created.runs) {
            ensureSpaceRunObserved(spaceId, spawned.run_id, {
              initialStartedAt: Date.parse(spawned.started_at ?? spawned.created_at) || undefined,
            });
          }
        }
        setOptimisticMessages((prev) => prev.filter((item) => item.localId !== entry.localId));
        if (hasGap) void cache.refreshMessages(spaceId);
        if (created.runs && created.runs.length > 0) void cache.refreshSessions(spaceId);
        if (entry.hasAttachments) void cache.refreshFiles(spaceId);
        void cache.refreshList();
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : '发送消息失败';
        setOptimisticMessages((prev) =>
          prev.map((item) =>
            item.localId === entry.localId ? { ...item, status: 'failed', errorMessage } : item,
          ),
        );
        toast.error(errorMessage);
      }
    },
    [cache, spaceId],
  );

  const handleRetryOptimistic = useCallback(
    (localId: string) => {
      const target = optimisticMessages.find((item) => item.localId === localId);
      if (!target) return;
      const retrying: OptimisticSpaceEntry = {
        ...target,
        status: 'sending',
        errorMessage: undefined,
      };
      setOptimisticMessages((prev) =>
        prev.map((item) => (item.localId === localId ? retrying : item)),
      );
      void dispatchOptimisticSend(retrying);
    },
    [dispatchOptimisticSend, optimisticMessages],
  );

  const handleDiscardOptimistic = useCallback((localId: string) => {
    setOptimisticMessages((prev) => prev.filter((item) => item.localId !== localId));
  }, []);

  const runtime = useExternalStoreRuntime<SpaceTimelineEntry>({
    isLoading:
      messageWindow.isPending && spaceMessages.length === 0 && optimisticMessages.length === 0,
    isRunning: false,
    isSendDisabled: Boolean(space?.archived),
    messages: timelineEntries,
    convertMessage,
    adapters: { attachments: attachmentAdapter },
    onNew: async (msg) => {
      const snap = sendStateRef.current;
      const drafts = getScopeDraftAnnotations(annotationScope);
      const { input, attachments } = extractAppendPayload(
        msg,
        undefined,
        snap.mentionedAgentIds,
        snap.selectedSkillIds,
        undefined,
        { allowEmptyText: drafts.length > 0 },
      );
      const annotationOuts: ArtifactAnnotationOut[] = drafts.map((item) => ({
        artifact_id: item.artifact_id,
        filename: item.filename,
        media_type: item.media_type,
        kind: item.kind,
        locator: item.locator,
        quote: item.quote,
        prefix: item.prefix,
        suffix: item.suffix,
        comment: item.comment,
      }));
      // 提交时 Composer 文本可能先于附件异步上传被清空，因此同步直接从 input.text 二次解析 @/#// 引用，彻底杜绝附件与 @ 丢失
      const parsed = parseMentionReferences(input.text, {
        employees: mentionEmployees,
        skills,
        members: mentionMembers,
        spaceAssistantName: spaceAssistantMeta?.name,
      });
      const finalMentionAssistant = parsed.mentionSpaceAssistant || snap.mentionSpaceAssistant;
      const finalMentionAgentIds = Array.from(
        new Set([...parsed.mentionedIds, ...snap.mentionedAgentIds]),
      ).filter((id) => Number.isInteger(id) && id > 0);
      const finalMentionUserIds = Array.from(
        new Set([...parsed.mentionedUserIds, ...snap.mentionedUserIds]),
      );
      const finalSkillIds = Array.from(new Set([...parsed.skillIds, ...snap.selectedSkillIds]));

      let effectiveSessionId: string | undefined;
      if (snap.continuedSession) {
        const aiTargetCount = (finalMentionAssistant ? 1 : 0) + finalMentionAgentIds.length;
        const matchesAssistant =
          snap.continuedSession.isSpaceAssistant &&
          finalMentionAssistant &&
          finalMentionAgentIds.length === 0;
        const matchesSpecialist =
          !snap.continuedSession.isSpaceAssistant &&
          !finalMentionAssistant &&
          finalMentionAgentIds.length === 1 &&
          finalMentionAgentIds[0] === snap.continuedSession.agentId;
        if (aiTargetCount === 1 && (matchesAssistant || matchesSpecialist)) {
          effectiveSessionId = snap.continuedSession.sessionId;
        }
      }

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

      if (attachments.length > 0) {
        setUploadedFileRefs((prev) => {
          const next = { ...prev };
          for (const file of attachments) {
            next[file.artifact_id] = file;
          }
          return next;
        });
      }

      const optimisticMentions: SpaceMention[] = [];
      if (finalMentionAssistant) {
        optimisticMentions.push({
          type: 'space_assistant',
          id: null,
          name: spaceAssistantMeta?.name ?? '群助手',
        });
      }
      for (const agentId of finalMentionAgentIds) {
        const employee = mentionEmployees.find((e) => e.id === agentId);
        if (employee) {
          optimisticMentions.push({ type: 'agent', id: employee.id, name: employee.name });
        }
      }
      for (const userId of finalMentionUserIds) {
        const member = mentionMembers.find((m) => m.id === userId);
        if (member) {
          optimisticMentions.push({ type: 'user', id: member.id, name: member.name });
        }
      }

      const localId = randomUuid();
      const requestBody: SpaceMessageCreateInput = {
        content: input.text,
        mention_space_assistant: finalMentionAssistant,
        mention_agent_ids: finalMentionAgentIds,
        mention_user_ids: finalMentionUserIds,
        session_id: effectiveSessionId,
        reply_to_seq: snap.replyToSeq ?? undefined,
        artifact_ids: artifactIds,
        context_artifact_ids: contextArtifactIds,
        skill_ids: finalSkillIds,
        require_mcp_approval: false,
        thinking_mode: snap.thinkingMode ?? null,
        ...(annotationOuts.length > 0 ? { annotations: toAnnotationPayload(annotationOuts) } : {}),
      };
      const optimisticEntry: OptimisticSpaceEntry = {
        localId,
        status: 'sending',
        hasAttachments: artifactIds.length > 0,
        requestBody,
        msg: {
          id: `optimistic:${localId}`,
          space_id: spaceId,
          seq: 0,
          sender_type: 'user',
          sender_user_id: currentUser?.id ?? null,
          sender_agent_id: null,
          sender_name: currentUser ? displayName(currentUser) : '我',
          content: input.text,
          mentions: optimisticMentions,
          artifact_ids: artifactIds,
          annotations: annotationOuts,
          reply_to_seq: snap.replyToSeq ?? null,
          session_id: effectiveSessionId ?? null,
          thread_id: null,
          run_id: null,
          automation_id: null,
          automation_dispatch_id: null,
          payload:
            contextArtifactIds.length > 0 ? { context_artifact_ids: contextArtifactIds } : null,
          withdrawn: false,
          created_at: new Date().toISOString(),
        },
      };

      attachmentAdapter.reset();
      if (drafts.length > 0) useAnnotationDraftStore.getState().clearScope(annotationScope);
      setMentionSpaceAssistant(false);
      setMentionedAgentIds([]);
      setMentionedUserIds([]);
      setSelectedSkillIds([]);
      setReferencedFiles([]);
      setContinuedSession(null);
      setReplyToSeq(null);
      if (messageWindow.hasNewer) {
        messageWindow.jumpToLatest();
      }
      setOptimisticMessages((prev) => [...prev, optimisticEntry]);
      requestAnimationFrame(() => {
        const vp = viewportRef.current;
        if (vp) vp.scrollTop = vp.scrollHeight;
      });
      void dispatchOptimisticSend(optimisticEntry);
    },
  });

  const handleModelChange = useCallback(
    async (nextModelId: number) => {
      if (!space) return;
      try {
        await spaceApi.update(space, { default_model_id: nextModelId });
        const nextModel = sessionModelList.find((m) => m.id === nextModelId);
        setThinkingMode((prev) =>
          normalizeThinkingMode(prev, modelThinkingCapabilities(nextModel)),
        );
        await cache.refreshMembers(space.id);
        toast.success('已切换群默认模型');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '切换模型失败');
      }
    },
    [cache, sessionModelList, space],
  );

  const locateMessage = useCallback(
    (seq: number) => {
      void locateWindowMessage(seq);
    },
    [locateWindowMessage],
  );

  const handleWithdrawMessage = useCallback(
    async (messageId: string) => {
      try {
        const updated = await spaceApi.withdrawMessage(spaceId, messageId);
        patchWithdrawn(messageId, updated.seq);
        await Promise.all([cache.refreshMessages(spaceId), cache.refreshList()]);
        toast.success('已撤回消息');
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '撤回消息失败');
      }
    },
    [cache, patchWithdrawn, spaceId],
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

  const applyTopicTarget = useCallback(
    (
      sessionId: string | null | undefined,
      sourceMsg: SpaceMessage | undefined,
      options: { replaceAgents: boolean; notify: boolean },
    ) => {
      const session = sessionId ? sessionsById.get(sessionId) : undefined;
      if (sessionId && session?.archived) return;
      const isAssistant = session
        ? session.is_space_assistant
        : sourceMsg?.sender_type === 'agent' && sourceMsg.sender_agent_id == null;
      const agentId = session ? (session.agent_id ?? null) : (sourceMsg?.sender_agent_id ?? null);
      const agentName = session
        ? session.agent_name
        : isAssistant
          ? (assistantAgent?.name ?? sourceMsg?.sender_name ?? '群助手')
          : (sourceMsg?.sender_name ?? 'AI员工');

      if (sessionId) {
        const payloadTitle =
          sourceMsg?.payload && typeof sourceMsg.payload.topic_title === 'string'
            ? sourceMsg.payload.topic_title
            : undefined;
        const title = cleanTopicTitle(session?.title || payloadTitle, '当前话题');
        setContinuedSession({
          sessionId,
          title,
          agentId,
          agentName,
          isSpaceAssistant: isAssistant,
        });
        if (options.notify) {
          toast.success(`已选定话题「${title}」，发送消息将直接续接该话题`);
        }
      }

      if (isAssistant) {
        setMentionSpaceAssistant(true);
        setMentionedAgentIds([]);
        insertComposerText?.(`@${agentName} `);
      } else if (agentId !== null) {
        setMentionSpaceAssistant(false);
        setMentionedAgentIds((prev) =>
          options.replaceAgents || prev.includes(agentId)
            ? options.replaceAgents
              ? [agentId]
              : prev
            : [...prev, agentId],
        );
        insertComposerText?.(`@${agentName} `);
      }
    },
    [assistantAgent?.name, insertComposerText, sessionsById],
  );

  const handleContinueTopic = useCallback(
    (sessionId: string, sourceMsg?: SpaceMessage) => {
      applyTopicTarget(sessionId, sourceMsg, { replaceAgents: true, notify: true });
    },
    [applyTopicTarget],
  );

  const handleContinueSession = useCallback(
    (session: SpaceSession) => {
      if (session.archived) {
        toast.info('该话题已归档，请点击「开启新话题」或选其他活跃话题');
        return;
      }
      handleContinueTopic(session.id);
    },
    [handleContinueTopic],
  );

  const handleQuoteFollowUp = useCallback(
    (msg: SpaceMessage) => {
      setReplyToSeq(msg.seq);
      if (msg.sender_type === 'agent') {
        applyTopicTarget(msg.session_id, msg, { replaceAgents: false, notify: false });
      }
    },
    [applyTopicTarget],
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

  const handleUploadSpaceFiles = useCallback(
    async (event: ChangeEvent<HTMLInputElement>) => {
      const selected = Array.from(event.target.files ?? []);
      event.target.value = '';
      if (selected.length === 0) return;
      const batch = filterUploadFiles(selected, {
        maxBytes: uploadLimits.uploadMaxBytes,
        imageMaxBytes: uploadLimits.imageUploadMaxBytes,
        maxFiles: uploadLimits.maxFiles,
      });
      if (batch.length === 0) return;
      setUploadingSpaceFiles(true);
      setSpaceUploadProgress(0);
      try {
        await spaceApi.uploadFiles(spaceId, batch, {
          onProgress: ({ percent }) => setSpaceUploadProgress(percent),
        });
        await cache.refreshFiles(spaceId);
        toast.success(
          batch.length === 1 ? `已上传「${batch[0].name}」` : `已上传 ${batch.length} 个文件`,
        );
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '上传群文件失败');
      } finally {
        setUploadingSpaceFiles(false);
        setSpaceUploadProgress(null);
      }
    },
    [
      cache,
      spaceId,
      uploadLimits.imageUploadMaxBytes,
      uploadLimits.maxFiles,
      uploadLimits.uploadMaxBytes,
    ],
  );

  const handleToggleAgentExpand = useCallback((key: string, nextOpen: boolean) => {
    setExpandedAgentKeys((prev) => ({ ...prev, [key]: nextOpen }));
  }, []);

  const handleToggleReferencedFile = useCallback((file: SpaceFile) => {
    setReferencedFiles((prev) =>
      prev.some((f) => f.id === file.id) ? prev.filter((f) => f.id !== file.id) : [...prev, file],
    );
  }, []);

  const sendAnnotationsDirect = useCallback(
    async (items: ArtifactAnnotationOut[], { clearDrafts }: { clearDrafts: boolean }) => {
      if (space?.archived) {
        toast.info('当前协作群已归档，请取消归档后再发送批注');
        throw new Error('当前协作群已归档');
      }
      let finalMentionAssistant = mentionSpaceAssistant;
      const finalMentionAgentIds = [...mentionedAgentIds];
      // 仅 @ 触发模式下发起「一键发送修订」且未指定 AI员工时，自动 @ 群助手确保派发修订运行
      if (
        space?.auto_respond_mode === 'mention_only' &&
        !finalMentionAssistant &&
        finalMentionAgentIds.length === 0
      ) {
        finalMentionAssistant = true;
      }

      const optimisticMentions: SpaceMention[] = [];
      if (finalMentionAssistant) {
        optimisticMentions.push({
          type: 'space_assistant',
          id: null,
          name: spaceAssistantMeta?.name ?? '群助手',
        });
      }
      for (const agentId of finalMentionAgentIds) {
        const employee = mentionEmployees.find((e) => e.id === agentId);
        if (employee) {
          optimisticMentions.push({ type: 'agent', id: employee.id, name: employee.name });
        }
      }

      const localId = randomUuid();
      const requestBody: SpaceMessageCreateInput = {
        content: '',
        mention_space_assistant: finalMentionAssistant,
        mention_agent_ids: finalMentionAgentIds,
        mention_user_ids: mentionedUserIds,
        reply_to_seq: replyToSeq ?? undefined,
        artifact_ids: [],
        context_artifact_ids: [],
        skill_ids: selectedSkillIds,
        require_mcp_approval: false,
        thinking_mode: submittedThinkingMode ?? null,
        annotations: toAnnotationPayload(items),
      };
      const optimisticEntry: OptimisticSpaceEntry = {
        localId,
        status: 'sending',
        hasAttachments: false,
        requestBody,
        msg: {
          id: `optimistic:${localId}`,
          space_id: spaceId,
          seq: 0,
          sender_type: 'user',
          sender_user_id: currentUser?.id ?? null,
          sender_agent_id: null,
          sender_name: currentUser ? displayName(currentUser) : '我',
          content: '',
          mentions: optimisticMentions,
          artifact_ids: [],
          annotations: items,
          reply_to_seq: replyToSeq ?? null,
          session_id: null,
          thread_id: null,
          run_id: null,
          automation_id: null,
          automation_dispatch_id: null,
          payload: null,
          withdrawn: false,
          created_at: new Date().toISOString(),
        },
      };

      if (clearDrafts) useAnnotationDraftStore.getState().clearScope(annotationScope);
      if (messageWindow.hasNewer) messageWindow.jumpToLatest();
      setOptimisticMessages((prev) => [...prev, optimisticEntry]);
      requestAnimationFrame(() => {
        const vp = viewportRef.current;
        if (vp) vp.scrollTop = vp.scrollHeight;
      });
      await dispatchOptimisticSend(optimisticEntry);
    },
    [
      annotationScope,
      currentUser,
      dispatchOptimisticSend,
      mentionEmployees,
      mentionSpaceAssistant,
      mentionedAgentIds,
      mentionedUserIds,
      messageWindow,
      replyToSeq,
      selectedSkillIds,
      space?.archived,
      space?.auto_respond_mode,
      spaceAssistantMeta?.name,
      spaceId,
      submittedThinkingMode,
    ],
  );
  useRegisterAnnotationSender(annotationScope, sendAnnotationsDirect);

  const chatActions = useMemo<ChatActions>(
    () => ({
      sessionId: spaceId,
      annotationScope,
      agentName: space?.title ?? '协作群',
      decide: async () => undefined,
      previewFile: openFilePreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => toast.error(error.message)),
      openSubagent: (target) =>
        openTaskTab(target.runId ?? target.threadId, target.title, 'running'),
    }),
    [annotationScope, openFilePreview, openTaskTab, space?.title, spaceId],
  );

  const messageActions = useMemo<SpaceMessageActions>(
    () => ({
      currentUserId: currentUser?.id,
      onOpenTask: openTaskTab,
      onOpenAutomation: openAutomationTab,
      onLocateMessage: locateMessage,
      onQuoteFollowUp: handleQuoteFollowUp,
      onContinueTopic: handleContinueTopic,
      onWithdrawMessage: handleWithdrawMessage,
      onApproveAutomation: handleApproveAutomation,
      onRetryAutomation: handleRetryAutomation,
      onRetryOptimistic: handleRetryOptimistic,
      onDiscardOptimistic: handleDiscardOptimistic,
    }),
    [
      currentUser?.id,
      handleApproveAutomation,
      handleContinueTopic,
      handleDiscardOptimistic,
      handleQuoteFollowUp,
      handleRetryAutomation,
      handleRetryOptimistic,
      handleWithdrawMessage,
      locateMessage,
      openAutomationTab,
      openTaskTab,
    ],
  );

  const avatarSeeds = useMemo<GroupAvatarSeed[]>(() => {
    const seeds: GroupAvatarSeed[] = [];
    for (const m of spaceMembers.slice(0, 2)) {
      seeds.push({ name: memberDisplayName(m), kind: 'human' });
    }
    for (const a of spaceAgents) {
      if (seeds.length >= 4) break;
      seeds.push({
        name: a.name,
        kind: a.is_space_assistant ? 'assistant' : 'agent',
      });
    }
    return seeds;
  }, [spaceAgents, spaceMembers]);

  const replyTarget = replyToSeq !== null ? messagesBySeq.get(replyToSeq) : undefined;

  const composerCtx = useMemo<SpaceComposerContextValue>(
    () => ({
      annotationScope,
      spaceAssistant: spaceAssistantMeta,
      mentionSpaceAssistant,
      onMentionSpaceAssistantChange: setMentionSpaceAssistant,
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
      thinkingCapabilities: thinkingCaps,
      thinkingMode: effectiveThinkingMode,
      onThinkingModeChange: setThinkingMode,
      spaceFiles,
      referencedFiles,
      onToggleReferencedFile: handleToggleReferencedFile,
      onRemoveReferencedFile: (fileId) =>
        setReferencedFiles((prev) => prev.filter((f) => f.id !== fileId)),
      onClearReferencedFiles: () => setReferencedFiles([]),
      continuedSession,
      onClearContinuedSession: () => setContinuedSession(null),
      replyTarget,
      onClearReplyTarget: () => setReplyToSeq(null),
      onRegisterInsertText: registerInsertComposerText,
      hasNewerWindow: messageWindow.hasNewer,
      onJumpToLatest: jumpToLatest,
      disabled: Boolean(space?.archived),
      spaceId,
      spaceRuns,
      onOpenTask: tabs.openTaskTab,
      spaceTitle: space?.title ?? '',
      humanCount: spaceMembers.length,
      agentCount: spaceAgents.length,
      avatarSeeds,
      onOpenMembers: () => tabs.openRoot('members'),
    }),
    [
      annotationScope,
      avatarSeeds,
      continuedSession,
      effectiveThinkingMode,
      handleModelChange,
      handleToggleReferencedFile,
      mentionEmployees,
      mentionMembers,
      mentionSpaceAssistant,
      mentionedAgentIds,
      mentionedUserIds,
      messageWindow.hasNewer,
      jumpToLatest,
      modelOptions,
      referencedFiles,
      registerInsertComposerText,
      replyTarget,
      selectedSkillIds,
      skills,
      space?.archived,
      space?.default_model_id,
      space?.title,
      spaceAgents.length,
      spaceAssistantMeta,
      spaceFiles,
      spaceId,
      spaceMembers.length,
      spaceRuns,
      tabs,
      thinkingCaps,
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
        activeSection={tabs.section}
        workspaceOpen={tabs.open}
        taskCount={spaceRuns.length}
        taskTone={taskTone}
        automationCount={spaceAutomations.length}
        automationTone={automationTone}
        fileCount={spaceFiles.length}
        memberCount={spaceMembers.length + spaceAgents.length}
        memberTone={memberTone}
        avatarSeeds={avatarSeeds}
        onToggleSection={tabs.toggleSection}
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <Thread
          turnAnchor="bottom"
          autoFocus={false}
          allowEmptySend={draftAnnotations.length > 0}
          onEmptySend={
            draftAnnotations.length > 0 && !space.archived
              ? () =>
                  dispatchAnnotationsForScope(annotationScope, draftAnnotations, {
                    clearDrafts: true,
                  }).then(() => undefined)
              : undefined
          }
          placeholder={
            space.archived
              ? '当前协作群已归档，请取消归档后再发送消息'
              : draftAnnotations.length > 0
                ? `已暂存 ${draftAnnotations.length} 处批注，按 Enter 可直接发送（可 @AI员工 或补充修订说明）…`
                : '发送消息，@群助手 或同事/AI员工，# 引用群文件，/ 使用技能'
          }
          components={SPACE_THREAD_COMPONENTS}
          viewportRef={viewportRef}
          onViewportScroll={(e) => handleViewportScroll(e.currentTarget)}
          beforeMessages={
            messageWindow.hasOlder && (
              <div className="mb-4 flex justify-center">
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  loading={messageWindow.loadingOlder}
                  onClick={() => void loadOlder()}
                  className="h-7 rounded-full border-border bg-card px-3 text-xs shadow-xs hover:bg-muted"
                >
                  <ArrowUp className="size-3" />
                  加载更早消息
                </Button>
              </div>
            )
          }
          overlay={
            messageWindow.locating && (
              <div className="pointer-events-none absolute inset-x-0 top-2 z-10 flex justify-center">
                <div className="pointer-events-auto rounded-full border border-border bg-card/95 px-3 py-1 text-xs text-muted-foreground shadow-xs">
                  正在定位历史消息…
                </div>
              </div>
            )
          }
        />
      </div>
    </section>
  );

  const renderWorkspace = () => (
    <SpaceWorkspace
      tabs={tabs}
      annotationScope={annotationScope}
      taskCount={spaceRuns.length}
      taskTone={taskTone}
      fileCount={spaceFiles.length}
      automationCount={spaceAutomations.length}
      automationTone={automationTone}
      humanCount={spaceMembers.length}
      agentCount={spaceAgents.length}
      tasksRefreshing={
        runsQuery.isFetching || sessionsQuery.isFetching || blackboardQuery.isFetching
      }
      onRefreshTasks={() => {
        void cache.refreshRuns(spaceId);
        void cache.refreshSessions(spaceId);
        void cache.refreshBlackboard(spaceId);
      }}
      filesUploading={uploadingSpaceFiles}
      filesUploadProgress={spaceUploadProgress}
      onUploadFiles={() => fileUploadInputRef.current?.click()}
      resolveTaskTone={(runId, fallback) => {
        const summary = runsById.get(runId);
        return summary ? subagentStateTone(summary.state, summary.interrupt_kind) : fallback;
      }}
      tasksPanel={
        <SpaceTasksPanel
          spaceId={spaceId}
          spaceArchived={Boolean(space.archived)}
          currentUserId={currentUser?.id}
          isAdmin={isAdmin}
          agents={spaceAgents}
          sessions={spaceSessions}
          runs={spaceRuns}
          blackboard={blackboardQuery.data ?? null}
          messagesBySeq={messagesBySeq}
          expandedKeys={expandedAgentKeys}
          onToggleExpand={handleToggleAgentExpand}
          onOpenTask={tabs.openTaskTab}
          onOpenFile={tabs.openFilePreview}
          onContinueSession={handleContinueSession}
          onLocateMessage={locateMessage}
        />
      }
      filesPanel={
        <SpaceFilesPanel
          spaceId={spaceId}
          currentUserId={currentUser?.id}
          canManage={isAdmin}
          prefetchedFiles={spaceFiles}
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
          space={space}
          automations={spaceAutomations}
          agents={spaceAgents}
          canManage={canManageAutomations}
          onOpenDetail={tabs.openAutomationTab}
        />
      }
      membersPanel={
        <SpaceGroupInfoPanel
          space={space}
          agents={spaceAgents}
          members={spaceMembers}
          currentUserId={currentUser?.id}
          onDeleted={() => void navigate('/chat/spaces')}
        />
      }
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
            currentUserId={currentUser?.id}
            isAdmin={isAdmin}
            runSummary={summary}
            triggerMessage={triggerMsg}
            replyMessage={agentMessagesByRunId.get(runId)}
            onBack={() => tabs.openRoot('tasks')}
            onOpenFiles={() => tabs.openRoot('files')}
            onLocateMessage={locateMessage}
          />
        );
      }}
      renderAutomationTab={(automationId, title) => (
        <SpaceAutomationDetailTab
          key={automationId}
          spaceId={spaceId}
          space={space}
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
      <input
        ref={fileUploadInputRef}
        type="file"
        multiple
        hidden
        onChange={(e) => void handleUploadSpaceFiles(e)}
      />
      <ChatActionsContext.Provider value={chatActions}>
        <SpaceLookupProvider
          highlightedSeq={messageWindow.highlightedSeq}
          filesByArtifactId={filesByArtifactId}
          fallbackFilesByArtifactId={fallbackFilesByArtifactId}
          membersByUserId={membersByUserId}
          messagesBySeq={messagesBySeq}
          sessionsById={sessionsById}
          runsById={runsById}
          automationsById={automationsById}
        >
          <SpaceMessageActionsContext.Provider value={messageActions}>
            <SpaceComposerContext.Provider value={composerCtx}>
              <WorkspaceSplitLayout
                panelId="space-workspace"
                open={tabs.open}
                onCollapse={tabs.collapse}
                onExpand={tabs.expand}
                width={workspaceWidth}
                onWidthCommit={(w) => resizeChatPanel('workspace', w)}
                sheetTitle="协作工作区"
                sheetDescription="查看协作群任务、群文件、自动任务与成员治理"
                main={mainPane}
                renderDrawer={renderWorkspace}
              />
            </SpaceComposerContext.Provider>
          </SpaceMessageActionsContext.Provider>
        </SpaceLookupProvider>
      </ChatActionsContext.Provider>
    </AssistantRuntimeProvider>
  );
}
