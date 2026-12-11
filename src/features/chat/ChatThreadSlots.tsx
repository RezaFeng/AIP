import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { BookOpen, Sparkles, X } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { createContext, useContext } from 'react';
import type { Agent, DefaultAgentSummary } from '@/api/agents';
import type { McpConnection, SkillSummary } from '@/api/extensions';
import type { ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { Badge } from '@/components/ui/badge';
import { ApprovalCard } from './ApprovalCard';
import { ComposerStartControls } from './Composer';
import { ComposerMentionInput } from './MentionInput';
import { YPointAssistantMessage, YPointUserMessage } from './MessageList';
import { ModelPicker, type ModelOption } from './ModelPicker';
import type { Approval } from './reply';
import { ScrollToBottom } from './ScrollToBottom';

export interface ChatComposerState {
  defaultAgent?: DefaultAgentSummary;
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleMention: (agentId: number) => void;
  onAddMention: (agentId: number) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onToggleSkill: (skillId: number) => void;
  connectors: McpConnection[];
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  running: boolean;
  isNewChat: boolean;
  pendingApproval?: Approval;
}

export const ChatComposerContext = createContext<ChatComposerState>({
  employees: [],
  mentionedAgentIds: [],
  onToggleMention: () => undefined,
  onAddMention: () => undefined,
  skills: [],
  selectedSkillIds: [],
  onToggleSkill: () => undefined,
  connectors: [],
  models: [],
  onModelChange: () => undefined,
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
        <p className="max-w-lg text-sm text-muted-foreground">{defaultAgent.welcome_message}</p>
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
    employees,
    mentionedAgentIds,
    onToggleMention,
    skills,
    selectedSkillIds,
    onToggleSkill,
  } = useContext(ChatComposerContext);
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);
  const selectedAgents = employees.filter((e) => mentionedAgentIds.includes(e.id));
  const selectedSkills = skills.filter((s) => selectedSkillIds.includes(s.id));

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

      {(selectedAgents.length > 0 || selectedSkills.length > 0) && (
        <div className="mb-2 flex flex-wrap items-center gap-1.5 px-1">
          {selectedAgents.map((agent) => (
            <Badge
              key={`agent-${agent.id}`}
              variant="outline"
              className="gap-1 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] pr-1.5 font-normal text-primary"
            >
              <span>@{agent.name}</span>
              <button
                type="button"
                aria-label={`移除 ${agent.name}`}
                onClick={() => onToggleMention(agent.id)}
                className="cursor-pointer rounded-full p-0.5 hover:bg-primary/15"
              >
                <X className="size-3" />
              </button>
            </Badge>
          ))}
          {selectedSkills.map((skill) => (
            <Badge
              key={`skill-${skill.id}`}
              variant="outline"
              className="gap-1 border-border bg-[var(--nw-surface-muted)] pr-1.5 font-normal text-foreground"
            >
              <BookOpen className="size-3 text-muted-foreground" />
              <span>{skill.name}</span>
              <button
                type="button"
                aria-label={`移除技能 ${skill.name}`}
                onClick={() => onToggleSkill(skill.id)}
                className="cursor-pointer rounded-full p-0.5 hover:bg-accent"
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

function SessionComposerInput({
  autoFocus,
  placeholder,
}: {
  autoFocus: boolean;
  placeholder?: string | undefined;
}) {
  const { employees, mentionedAgentIds, onAddMention } = useContext(ChatComposerContext);
  return (
    <ComposerMentionInput
      autoFocus={autoFocus}
      placeholder={placeholder}
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      onAddMention={onAddMention}
    />
  );
}

function SessionComposerStart() {
  const {
    employees,
    mentionedAgentIds,
    onToggleMention,
    skills,
    selectedSkillIds,
    onToggleSkill,
    connectors,
    isNewChat,
  } = useContext(ChatComposerContext);
  return (
    <ComposerStartControls
      employees={employees}
      mentionedAgentIds={mentionedAgentIds}
      onToggleMention={onToggleMention}
      skills={skills}
      selectedSkillIds={selectedSkillIds}
      onToggleSkill={onToggleSkill}
      connectors={connectors}
      showWorkspace={isNewChat}
    />
  );
}

function SessionComposerEnd() {
  const { models, modelId, onModelChange, running } = useContext(ChatComposerContext);
  return (
    <ModelPicker
      models={models}
      modelId={modelId}
      onModelChange={onModelChange}
      disabled={running}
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
