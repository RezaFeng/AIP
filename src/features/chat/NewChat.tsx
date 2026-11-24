import { Result } from 'antd';
import { Sparkles } from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { sessionApi } from '@/api/chat';
import { isAssistant } from './assistant';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useAvailableModels, useChatAgents, useChatCache } from './queries';
import { submitMessage, type ChatInput } from './submit';
import styles from './NewChat.module.css';

const TITLE_LENGTH = 30;

/** 新建对话：选择 AI员工（默认南枢助手）后，首条消息创建会话并开始运行。 */
export function NewChat() {
  const navigate = useNavigate();
  const cache = useChatCache();
  const [params] = useSearchParams();
  const agents = useChatAgents();
  const models = useAvailableModels();
  const [modelId, setModelId] = useState<number>();

  if (agents.error) return <Result status="warning" title={agents.error.message} />;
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
    <section className={styles.page}>
      <ChatHeader bordered={false} />
      <div className={styles.center}>
        <h2 className={styles.greeting}>
          <Sparkles size={28} />
          {isAssistant(agent) ? '嗨，我是你的专属AI' : agent.name}
        </h2>
        {!isAssistant(agent) && (agent.welcome_message || agent.description) && (
          <p className={styles.intro}>{agent.welcome_message || agent.description}</p>
        )}
        <div className={styles.composer}>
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
