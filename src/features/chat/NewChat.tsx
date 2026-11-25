import {
  AssistantRuntimeProvider,
  useExternalStoreRuntime,
  type ThreadMessage,
} from '@assistant-ui/react';
import { AlertTriangle, Sparkles } from 'lucide-react';
import { createContext, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { sessionApi } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { isAssistant } from './assistant';
import { ChatHeader } from './ChatHeader';
import { ComposerStartControls } from './Composer';
import { ModelPicker, type ModelOption } from './ModelPicker';
import { useAvailableModels, useChatAgents, useChatCache, type AgentSummary } from './queries';
import { submitMessage } from './submit';
import { createYPointAttachmentAdapter, extractAppendInput } from './yPointRuntime';

const TITLE_LENGTH = 30;
const EMPTY_MESSAGES: readonly ThreadMessage[] = [];

interface NewChatComposerState {
  agent?: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  submitting: boolean;
}

const NewChatComposerContext = createContext<NewChatComposerState>({
  models: [],
  onModelChange: () => undefined,
  submitting: false,
});

function NewChatWelcome() {
  const { agent } = useContext(NewChatComposerContext);
  if (!agent) return null;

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

function NewChatComposerStart() {
  const { agent } = useContext(NewChatComposerContext);
  if (!agent) return null;
  return <ComposerStartControls agent={agent} showWorkspace />;
}

function NewChatComposerEnd() {
  const { agent, models, modelId, onModelChange, submitting } = useContext(NewChatComposerContext);
  if (!agent) return null;
  return (
    <ModelPicker
      agent={agent}
      models={models}
      modelId={modelId}
      onModelChange={onModelChange}
      disabled={submitting}
    />
  );
}

const NEW_CHAT_THREAD_COMPONENTS: ThreadComponents = {
  Welcome: NewChatWelcome,
  ComposerActionStart: NewChatComposerStart,
  ComposerActionEnd: NewChatComposerEnd,
};

/** 新建对话：基于官方 Thread，首条消息创建会话并跳转会话页。 */
export function NewChat() {
  const agents = useChatAgents();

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
  // 数据通常很快就绪，此处不放加载圈，避免与其他区域的加载状态叠加闪烁
  if (!agents.data) return null;

  return <NewChatReady agents={agents.data} />;
}

function NewChatReady({
  agents,
}: {
  agents: NonNullable<ReturnType<typeof useChatAgents>['data']>;
}) {
  const navigate = useNavigate();
  const cache = useChatCache();
  const [params] = useSearchParams();
  const models = useAvailableModels();
  const [modelId, setModelId] = useState<number>();
  const [submitting, setSubmitting] = useState(false);
  const [attachments] = useState(() => createYPointAttachmentAdapter());

  const requested = Number(params.get('agent'));
  const agent = agents.all.find((a) => a.id === requested) ?? agents.assistant;
  // 默认模型已不可用时，改用第一个可用模型
  const usable = models.data?.filter((m) => m.selectable);
  const selectedModel =
    modelId ??
    (usable?.some((m) => m.id === agent.default_model_id)
      ? agent.default_model_id
      : usable?.[0]?.id);

  const selectedModelRef = useRef(selectedModel);
  const agentRef = useRef(agent);
  useEffect(() => {
    selectedModelRef.current = selectedModel;
    agentRef.current = agent;
  }, [selectedModel, agent]);

  const runtime = useExternalStoreRuntime({
    isRunning: submitting,
    isSendDisabled: submitting,
    messages: EMPTY_MESSAGES,
    adapters: { attachments },
    onNew: async (msg) => {
      const currentAgent = agentRef.current;
      const input = extractAppendInput(msg, selectedModelRef.current);

      setSubmitting(true);
      try {
        let session = await sessionApi.create(currentAgent.id, input.text.slice(0, TITLE_LENGTH));
        if (input.modelId && input.modelId !== session.model_id) {
          session = await sessionApi.update(session, { model_id: input.modelId });
        }
        // 运行已在后台开始，关闭这条连接后由会话页回放并跟随
        const abort = new AbortController();
        // 新会话还没有历史，不必再读取
        await submitMessage(session, input, {
          known: { messages: [], version: session.version },
          signal: abort.signal,
        });
        abort.abort();
        await cache.refreshConversations();
        navigate(`/chat/${currentAgent.id}/${session.id}`);
      } catch (error) {
        toast.error((error as Error).message);
        throw error;
      } finally {
        setSubmitting(false);
      }
    },
  });

  const modelOptions = useMemo<ModelOption[]>(
    () =>
      (models.data ?? []).map((m) => ({
        id: m.id,
        label: m.display_name,
        disabled: !m.selectable,
      })),
    [models.data],
  );

  const composerState = useMemo<NewChatComposerState>(
    () => ({
      agent,
      models: modelOptions,
      modelId: selectedModel,
      onModelChange: setModelId,
      submitting,
    }),
    [agent, modelOptions, selectedModel, submitting],
  );

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <NewChatComposerContext.Provider value={composerState}>
        <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
          <ChatHeader bordered={false} />
          <div className="relative min-h-0 flex-1 overflow-hidden">
            <Thread
              autoFocus
              placeholder="描述你想完成的任务，可通过 + 添加附件或切换 AI员工"
              components={NEW_CHAT_THREAD_COMPONENTS}
            />
          </div>
        </section>
      </NewChatComposerContext.Provider>
    </AssistantRuntimeProvider>
  );
}
