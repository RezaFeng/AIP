import { Sparkles } from 'lucide-react';
import { createContext, lazy, Suspense, useContext } from 'react';
import type { Agent, DefaultAgentSummary, ThinkingMode } from '@/api/agents';
import type { TaskListSnapshot } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import type { Project } from '@/api/projects';
import type { ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { ApprovalDock } from '@/features/agent-runtime/ApprovalDock';
import { AnnotationDraftChips } from '@/features/agent-runtime/ArtifactAnnotationsCard';
import { ComposerStartControls } from '@/features/agent-runtime/Composer';
import { ComposerMentionInput } from '@/features/agent-runtime/MentionInput';
import { ModelPicker, type ModelOption } from '@/features/agent-runtime/ModelPicker';
import { PinnedTaskList } from '@/features/agent-runtime/PinnedTaskList';
import {
  QueuedMessagesDock,
  type QueuedDockItem,
} from '@/features/agent-runtime/QueuedMessagesDock';
import type { Approval } from '@/features/agent-runtime/reply';
import { ScrollToBottom } from '@/features/agent-runtime/ScrollToBottom';
import type { SubagentThreadView } from '@/features/agent-runtime/subagentStatus';
import type { ModelThinkingCapabilities } from '@/utils/thinkingMode';
import { AssistantTurnMessage, UserTurnMessage } from './MessageList';
import type { SubagentTabTarget } from './Workspace';

const ApprovalCard = lazy(() =>
  import('@/features/agent-runtime/ApprovalCard').then((m) => ({ default: m.ApprovalCard })),
);

export interface ChatComposerTopState {
  annotationScope?: string;
  pendingApproval?: Approval;
  activeTaskList?: TaskListSnapshot;
  subagents?: SubagentThreadView[];
  activeSubagentThreadId?: string;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSubagentList?: () => void;
  queuedItems?: QueuedDockItem[];
  onSendQueuedNow?: (item: QueuedDockItem) => Promise<void> | void;
  onCancelQueued?: (item: QueuedDockItem) => Promise<void> | void;
  onQueuedUpdated?: () => Promise<unknown> | void;
}

export interface ChatComposerState {
  defaultAgent?: DefaultAgentSummary;
  employees: Agent[];
  mentionedAgentIds: number[];
  onMentionIdsChange: (ids: number[]) => void;
  initialMentionId?: number;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onSkillIdsChange: (ids: number[]) => void;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  thinkingCapabilities: ModelThinkingCapabilities;
  thinkingMode: ThinkingMode;
  onThinkingModeChange: (mode: ThinkingMode) => void;
  thinkingDisabled?: boolean;
  running: boolean;
  isNewChat: boolean;
  projects?: Project[];
  projectId?: string | null;
  onProjectChange?: (projectId: string | null) => void;
  onCreateProject?: () => void;
}

export const ChatComposerTopContext = createContext<ChatComposerTopState>({});

export const ChatComposerContext = createContext<ChatComposerState>({
  employees: [],
  mentionedAgentIds: [],
  onMentionIdsChange: () => undefined,
  skills: [],
  selectedSkillIds: [],
  onSkillIdsChange: () => undefined,
  models: [],
  onModelChange: () => undefined,
  thinkingCapabilities: { supportsReasoning: false, supportsReasoningEffort: false },
  thinkingMode: 'auto',
  onThinkingModeChange: () => undefined,
  running: false,
  isNewChat: false,
});

function ChatWelcome() {
  const { defaultAgent, isNewChat } = useContext(ChatComposerContext);
  if (!isNewChat) return null;

  return (
    <div className="mb-6 flex flex-col items-center gap-3 px-2 text-center">
      <h2 className="flex max-w-full items-center justify-center gap-2 text-xl font-semibold text-foreground sm:gap-3 sm:text-2xl">
        <Sparkles className="size-6 shrink-0 text-primary sm:size-7" />
        <span>嗨，我是你的专属AI</span>
      </h2>
      {defaultAgent?.welcome_message && (
        <p className="max-w-2xl text-sm text-pretty text-muted-foreground">
          {defaultAgent.welcome_message}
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
  const {
    annotationScope,
    pendingApproval,
    activeTaskList,
    subagents,
    activeSubagentThreadId,
    onOpenSubagent,
    onOpenSubagentList,
    queuedItems,
    onSendQueuedNow,
    onCancelQueued,
    onQueuedUpdated,
  } = useContext(ChatComposerTopContext);

  return (
    <>
      <AnnotationDraftChips scope={annotationScope} />

      <ApprovalDock dockKey={pendingApproval?.id}>
        {pendingApproval && (
          <Suspense fallback={null}>
            <ApprovalCard approval={pendingApproval} />
          </Suspense>
        )}
      </ApprovalDock>

      {activeTaskList && (
        <PinnedTaskList
          taskList={activeTaskList}
          subagents={subagents}
          activeSubagentThreadId={activeSubagentThreadId}
          onOpenSubagent={onOpenSubagent}
          onOpenSubagentList={onOpenSubagentList}
        />
      )}

      {queuedItems && queuedItems.length > 0 && (
        <QueuedMessagesDock
          items={queuedItems}
          onSendNow={onSendQueuedNow}
          onCancel={onCancelQueued}
          onEditSaved={onQueuedUpdated}
          onEditErrorRefresh={onQueuedUpdated}
        />
      )}
    </>
  );
}

function SessionComposerInput({
  autoFocus,
  placeholder,
  compact,
}: {
  autoFocus: boolean;
  placeholder?: string | undefined;
  compact?: boolean | undefined;
}) {
  const {
    employees,
    mentionedAgentIds,
    onMentionIdsChange,
    initialMentionId,
    skills,
    selectedSkillIds,
    onSkillIdsChange,
  } = useContext(ChatComposerContext);
  return (
    <ComposerMentionInput
      autoFocus={autoFocus}
      placeholder={placeholder}
      compact={compact}
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      onMentionIdsChange={onMentionIdsChange}
      initialMentionId={initialMentionId}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
      onSkillIdsChange={onSkillIdsChange}
    />
  );
}

function SessionComposerStart() {
  const {
    employees,
    mentionedAgentIds,
    skills,
    selectedSkillIds,
    isNewChat,
    projects,
    projectId,
    onProjectChange,
    onCreateProject,
  } = useContext(ChatComposerContext);
  return (
    <ComposerStartControls
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
      showWorkspace={isNewChat}
      projects={projects}
      projectId={projectId}
      onProjectChange={onProjectChange}
      onCreateProject={onCreateProject}
    />
  );
}

function SessionComposerEnd() {
  const {
    models,
    modelId,
    onModelChange,
    thinkingCapabilities,
    thinkingMode,
    onThinkingModeChange,
    thinkingDisabled,
    running,
  } = useContext(ChatComposerContext);
  return (
    <ModelPicker
      models={models}
      modelId={modelId}
      onModelChange={onModelChange}
      thinkingMode={thinkingMode}
      onThinkingModeChange={onThinkingModeChange}
      thinkingCapabilities={thinkingCapabilities}
      modelDisabled={running}
      thinkingDisabled={thinkingDisabled}
      disabled={thinkingDisabled ?? running}
    />
  );
}

/** 保持引用稳定，避免父组件重渲染导致 Thread 消息子树重挂载。 */
export const THREAD_COMPONENTS: ThreadComponents = {
  Welcome: ChatWelcome,
  UserMessage: UserTurnMessage,
  AssistantMessage: AssistantTurnMessage,
  ScrollToBottom: SessionScrollToBottom,
  ComposerTop: SessionComposerTop,
  ComposerInput: SessionComposerInput,
  ComposerActionStart: SessionComposerStart,
  ComposerActionEnd: SessionComposerEnd,
};
