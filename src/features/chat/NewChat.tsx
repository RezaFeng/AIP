import { AlertTriangle, Sparkles } from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { sessionApi } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { isAssistant } from './assistant';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useAvailableModels, useChatAgents, useChatCache } from './queries';
import { submitMessage, type ChatInput } from './submit';

const TITLE_LENGTH = 30;

/** 新建对话：选择 AI员工（默认南枢助手）后，首条消息创建会话并开始运行。 */
export function NewChat() {
  const navigate = useNavigate();
  const cache = useChatCache();
  const [params] = useSearchParams();
  const agents = useChatAgents();
  const models = useAvailableModels();
  const [modelId, setModelId] = useState<number>();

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

  const requested = Number(params.get('agent'));
  const agent = agents.data.all.find((a) => a.id === requested) ?? agents.data.assistant;
  // 默认模型已不可用时，改用第一个可用模型
  const usable = models.data?.filter((m) => m.selectable);
  const selectedModel =
    modelId ??
    (usable?.some((m) => m.id === agent.default_model_id)
      ? agent.default_model_id
      : usable?.[0]?.id);

  const send = async (input: ChatInput) => {
    let session = await sessionApi.create(agent.id, input.text.slice(0, TITLE_LENGTH));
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
    navigate(`/chat/${agent.id}/${session.id}`);
  };

  return (
    <section className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <ChatHeader bordered={false} />
      <div className="mx-auto flex w-full max-w-[calc(var(--nw-content-width)+48px)] flex-1 flex-col items-center justify-center gap-4 px-3 pt-4 pb-[12dvh] md:px-6 md:pb-[15dvh]">
        <h2 className="flex max-w-full items-center justify-center gap-2 text-center text-xl font-semibold text-foreground sm:gap-2.5 sm:text-2xl">
          <Sparkles className="size-6 shrink-0 text-primary sm:size-7" />
          <span>{isAssistant(agent) ? '嗨，我是你的专属AI' : agent.name}</span>
        </h2>
        {!isAssistant(agent) && (agent.welcome_message || agent.description) && (
          <p className="max-w-lg text-center text-sm text-muted-foreground">
            {agent.welcome_message || agent.description}
          </p>
        )}
        <div className="mt-2 w-full">
          <Composer
            agent={agent}
            models={(models.data ?? []).map((m) => ({
              id: m.id,
              label: m.display_name,
              disabled: !m.selectable,
            }))}
            modelId={selectedModel}
            onModelChange={setModelId}
            onSend={send}
            placeholder="描述你想完成的任务，可通过 + 添加附件或切换 AI员工"
            showWorkspace
          />
        </div>
      </div>
    </section>
  );
}
