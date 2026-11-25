import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { Sparkles } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { createContext, useContext } from 'react';
import type { ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { ApprovalCard } from './ApprovalCard';
import { isAssistant } from './assistant';
import { ComposerStartControls } from './Composer';
import { YPointAssistantMessage, YPointUserMessage } from './MessageList';
import { ModelPicker, type ModelOption } from './ModelPicker';
import type { AgentSummary } from './queries';
import type { Approval } from './reply';
import { ScrollToBottom } from './ScrollToBottom';

export interface ChatComposerState {
  agent?: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  running: boolean;
  isNewChat: boolean;
  pendingApproval?: Approval;
}

export const ChatComposerContext = createContext<ChatComposerState>({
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
      <h2 className="flex max-w-full items-center justify-center gap-2 text-xl font-semibold text-foreground sm:gap-3 sm:text-2xl">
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
          className="relative z-10 mb-2 origin-bottom"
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
export const THREAD_COMPONENTS: ThreadComponents = {
  Welcome: ChatWelcome,
  UserMessage: YPointUserMessage,
  AssistantMessage: YPointAssistantMessage,
  ScrollToBottom: SessionScrollToBottom,
  ComposerTop: SessionComposerTop,
  ComposerActionStart: SessionComposerStart,
  ComposerActionEnd: SessionComposerEnd,
};
