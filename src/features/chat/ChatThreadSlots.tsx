import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { Sparkles } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { createContext, useContext } from 'react';
import type { Agent, DefaultAgentSummary, ThinkingMode } from '@/api/agents';
import type { BlackboardSnapshot, FileRef, TaskListSnapshot } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import type { Project } from '@/api/projects';
import type { ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { ApprovalCard } from './ApprovalCard';
import { ComposerStartControls } from './Composer';
import { ComposerMentionInput } from './MentionInput';
import { YPointAssistantMessage, YPointUserMessage } from './MessageList';
import { ModelPicker, type ModelOption } from './ModelPicker';
import { PinnedBlackboard } from './PinnedBlackboard';
import { PinnedTaskList } from './PinnedTaskList';
import type { ModelThinkingCapabilities } from './reasoning';
import type { Approval } from './reply';
import { ScrollToBottom } from './ScrollToBottom';
import type { SubagentThreadView } from './subagentStatus';
import type { SubagentTabTarget } from './Workspace';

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
  pendingApproval?: Approval;
  blackboard?: BlackboardSnapshot | null;
  activeTaskList?: TaskListSnapshot;
  subagents?: SubagentThreadView[];
  activeSubagentThreadId?: string;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
  onOpenSubagentList?: () => void;
  onOpenSession?: (sessionId: string) => void;
  onOpenFile?: (file: FileRef) => void;
}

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
    pendingApproval,
    blackboard,
    activeTaskList,
    subagents,
    activeSubagentThreadId,
    onOpenSubagent,
    onOpenSubagentList,
    onOpenSession,
    onOpenFile,
  } = useContext(ChatComposerContext);
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);

  return (
    <>
      <AnimatePresence initial={false}>
        {pendingApproval && (
          <motion.div
            key={pendingApproval.id}
            initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
            animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
            exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
            transition={popTransition}
            className="relative z-10 mb-2 origin-bottom"
          >
            <ApprovalCard approval={pendingApproval} />
          </motion.div>
        )}
      </AnimatePresence>

      {blackboard && (
        <PinnedBlackboard
          blackboard={blackboard}
          onOpenSubagent={onOpenSubagent}
          onOpenSession={onOpenSession}
          onOpenFile={onOpenFile}
        />
      )}

      {activeTaskList && (
        <PinnedTaskList
          taskList={activeTaskList}
          subagents={subagents}
          activeSubagentThreadId={activeSubagentThreadId}
          onOpenSubagent={onOpenSubagent}
          onOpenSubagentList={onOpenSubagentList}
        />
      )}
    </>
  );
}

function SessionComposerInput({
  autoFocus,
  placeholder,
}: {
  autoFocus: boolean;
  placeholder?: string | undefined;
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
  UserMessage: YPointUserMessage,
  AssistantMessage: YPointAssistantMessage,
  ScrollToBottom: SessionScrollToBottom,
  ComposerTop: SessionComposerTop,
  ComposerInput: SessionComposerInput,
  ComposerActionStart: SessionComposerStart,
  ComposerActionEnd: SessionComposerEnd,
};
