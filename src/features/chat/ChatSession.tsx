import { App, Button, Drawer, Result, Skeleton, Splitter } from 'antd';
import { useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { sessionApi, type FileRef, type RunInput, type Session } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ChatActionsContext, type ChatActions } from './chatContext';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useConversationMenu } from './conversationActions';
import { downloadFile } from './download';
import { MessageList } from './MessageList';
import { useChatAgents, useChatCache, useMessages, useSession, useSessionModels } from './queries';
import { buildTurns, type Turn } from './reply';
import { SessionFiles } from './SessionFiles';
import { useLiveRun } from './useLiveRun';
import styles from './ChatSession.module.css';

export function ChatSession() {
  const navigate = useNavigate();
  const { agentId, sessionId } = useParams() as { agentId: string; sessionId: string };
  const session = useSession(Number(agentId), sessionId);

  if (session.error) {
    return (
      <Result
        status="404"
        title="对话不存在或已被删除"
        extra={<Button onClick={() => navigate('/chat')}>新建对话</Button>}
      />
    );
  }
  if (!session.data) return <MessagesSkeleton />;
  return <SessionView session={session.data} />;
}

function SessionView({ session }: { session: Session }) {
  const { message } = App.useApp();
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const { chatPanels, resizeChatPanel } = useUiStore();
  // 文件栏默认收起，由用户主动打开（或点击文件预览时打开）
  const [filesOpen, setFilesOpen] = useState(false);
  const [previewing, setPreviewing] = useState<FileRef>();
  const messages = useMessages(session);
  const models = useSessionModels(session);
  const agents = useChatAgents();
  const menuFor = useConversationMenu();
  const { live, start, decide, cancel } = useLiveRun(session);

  const turns = buildTurns(messages.data ?? []).map((turn) =>
    live?.runId === turn.runId ? { ...turn, reply: live } : turn,
  );
  const uploads = uniqueFiles(turns.flatMap((t) => t.question.attachments));
  const generated = uniqueFiles(turns.flatMap((t) => t.reply.artifacts));
  const agent = agents.data?.all.find((a) => a.id === session.agent_id);

  const changeModel = async (modelId: number) => {
    try {
      cache.putSession(await sessionApi.update(session, { model_id: modelId }));
    } catch (error) {
      message.error((error as Error).message);
    }
  };

  const actions: ChatActions = {
    agentName: agent?.name ?? 'AI员工',
    running: Boolean(live),
    decide,
    regenerate: (turn: Turn) =>
      start(resendInput(turn, session.model_id)).catch((error: Error) =>
        message.error(error.message),
      ),
    // 预览器在下一步接入，当前先在文件栏中定位该文件
    previewFile: (file: FileRef) => {
      setPreviewing(file);
      setFilesOpen(true);
    },
    downloadFile: (file: FileRef) =>
      downloadFile(file).catch((error: Error) => message.error(error.message)),
  };

  const main = (
    <section className={styles.main}>
      <ChatHeader
        title={session.title}
        menu={menuFor(session)}
        onOpenFiles={filesOpen ? undefined : () => setFilesOpen(true)}
        fileCount={uploads.length + generated.length}
      />
      <div className={styles.messages}>
        {messages.isPending ? <MessagesSkeleton /> : <MessageList turns={turns} />}
      </div>
      <div className={styles.composer}>
        {agent && (
          <Composer
            agent={agent}
            models={(models.data ?? []).map((m) => ({
              id: m.id,
              label: m.display_name,
              provider: m.provider_name,
              disabled: !m.selectable,
            }))}
            modelId={session.model_id ?? undefined}
            onModelChange={changeModel}
            onSend={start}
            running={Boolean(live)}
            onCancel={cancel}
            placeholder="继续提问，可通过 + 添加附件"
          />
        )}
      </div>
    </section>
  );

  const files = (
    <SessionFiles
      title={session.title}
      uploads={uploads}
      generated={generated}
      selectedId={previewing?.artifact_id}
      refreshing={messages.isFetching}
      onRefresh={() => cache.refreshSession(session.id)}
      onPreview={actions.previewFile}
      onDownload={actions.downloadFile}
      onClose={() => setFilesOpen(false)}
    />
  );

  return (
    <ChatActionsContext.Provider value={actions}>
      {isDesktop ? (
        <Splitter onResizeEnd={(sizes) => sizes[1] && resizeChatPanel('files', sizes[1])}>
          <Splitter.Panel min={480}>{main}</Splitter.Panel>
          {filesOpen && (
            <Splitter.Panel defaultSize={chatPanels.files} min={300} max={640}>
              {files}
            </Splitter.Panel>
          )}
        </Splitter>
      ) : (
        <>
          {main}
          <Drawer
            open={filesOpen}
            onClose={() => setFilesOpen(false)}
            size="min(360px, 100vw)"
            closable={false}
            styles={{ body: { padding: 0 } }}
          >
            {files}
          </Drawer>
        </>
      )}
    </ChatActionsContext.Provider>
  );
}

function MessagesSkeleton() {
  return (
    <div className={styles.skeleton}>
      <Skeleton.Node active style={{ width: 340, height: 44, marginInlineStart: 'auto' }} />
      <Skeleton active avatar={{ shape: 'square', size: 28 }} paragraph={{ rows: 4 }} />
    </div>
  );
}

const uniqueFiles = (files: FileRef[]) => [
  ...new Map(files.map((f) => [f.artifact_id, f])).values(),
];

/** 重新生成：以原提问与原附件发起新一轮运行。 */
function resendInput({ question }: Turn, modelId: number | null): RunInput {
  const files = question.attachments.filter((f) => f.available);
  return {
    input_text: question.content,
    model_id: modelId ?? undefined,
    artifact_ids: files.map((f) => f.artifact_id),
    context_artifact_ids: files.filter((f) => f.included_in_context).map((f) => f.artifact_id),
  };
}
