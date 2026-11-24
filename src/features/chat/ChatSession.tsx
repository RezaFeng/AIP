import { App, Button, Drawer, Result, Skeleton, Splitter } from 'antd';
import { useMemo, useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { sessionApi, terminalStates, type FileRef, type Session } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ChatActionsContext, type ChatActions } from './chatContext';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useConversationMenu } from './conversationActions';
import { isBusy, useRunning } from './liveRuns';
import { downloadFile } from './download';
import { MessageList } from './MessageList';
import { useChatAgents, useChatCache, useSession, useSessionModels, useTurns } from './queries';
import { type Turn } from './reply';
import type { ChatInput } from './submit';
import { SessionFiles } from './SessionFiles';
import { useLiveRun } from './useLiveRun';
import { useWorkspaceTabs, Workspace } from './Workspace';
import styles from './ChatSession.module.css';

/** 历史尚未加载时的空轮次，保持引用不变。 */
const NO_TURNS: Turn[] = [];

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
  // 按会话重新挂载：文件栏、预览标签等界面状态只属于当前对话，切换对话时复位
  return <SessionView key={session.data.id} session={session.data} />;
}

function SessionView({ session }: { session: Session }) {
  const { message } = App.useApp();
  const cache = useChatCache();
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const { chatPanels, resizeChatPanel } = useUiStore();
  // 文件栏默认收起，由用户主动打开（或点击文件预览时打开）
  const tabs = useWorkspaceTabs();
  const turns = useTurns(session);
  const models = useSessionModels(session);
  const agents = useChatAgents();
  const menuFor = useConversationMenu();
  const [editingId, setEditingId] = useState<string>();
  // 历史轮次引用稳定（见 useTurns）：流式输出与刷新历史时，已完成的回答跳过重渲染
  const history = turns.data ?? NO_TURNS;
  const last = history.at(-1)?.reply;
  const { send, decide, cancel } = useLiveRun(
    session,
    last && !terminalStates.has(last.state) ? last.runId : undefined,
  );
  // 只订阅“是否在运行”：实时回复由正在输出的那条气泡自行订阅，本组件不随每个字重渲染
  const running = useRunning(session.id);

  const uploads = uniqueFiles(history.flatMap((t) => t.question.attachments));
  const generated = uniqueFiles(history.flatMap((t) => t.reply.artifacts));
  const agent = agents.data?.all.find((a) => a.id === session.agent_id);

  const changeModel = async (modelId: number) => {
    try {
      cache.putSession(await sessionApi.update(session, { model_id: modelId }));
    } catch (error) {
      message.error((error as Error).message);
    }
  };

  // 气泡内的操作经 context 下发，保持引用稳定（不随运行开始、结束而变化）
  const actions = useMemo<ChatActions>(() => {
    const busy = () => {
      const now = isBusy(session.id);
      if (now) message.info('请等待当前回答完成');
      return now;
    };
    return {
      sessionId: session.id,
      agentName: agent?.name ?? 'AI员工',
      decide,
      resend: (turn: Turn, text?: string) => {
        if (busy()) return;
        setEditingId(undefined);
        send(resendInput(turn, session.model_id, text)).catch((error: Error) =>
          message.error(error.message),
        );
      },
      editingId,
      editQuestion: (id) => {
        if (id === undefined || !busy()) setEditingId(id);
      },
      previewFile: tabs.openPreview,
      downloadFile: (file: FileRef) =>
        downloadFile(file).catch((error: Error) => message.error(error.message)),
    };
  }, [
    session.id,
    agent?.name,
    decide,
    send,
    session.model_id,
    message,
    editingId,
    tabs.openPreview,
  ]);

  const main = (
    <section className={styles.main}>
      <ChatHeader
        title={session.title}
        menu={menuFor(session)}
        onOpenFiles={tabs.open ? undefined : tabs.openFiles}
        fileCount={uploads.length + generated.length}
      />
      <div className={styles.messages}>
        {turns.isPending ? (
          <MessagesSkeleton />
        ) : (
          <MessageList turns={history} showNav={isDesktop && !tabs.open} />
        )}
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
            onSend={send}
            running={running}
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
      selectedId={tabs.activeFileId}
      refreshing={turns.isFetching}
      onRefresh={() => cache.refreshSession(session.id)}
      onPreview={actions.previewFile}
      onDownload={actions.downloadFile}
    />
  );

  const workspace = <Workspace tabs={tabs} files={files} onDownload={actions.downloadFile} />;

  return (
    <ChatActionsContext.Provider value={actions}>
      {isDesktop ? (
        <Splitter onResizeEnd={(sizes) => sizes[1] && resizeChatPanel('workspace', sizes[1])}>
          <Splitter.Panel min={480}>{main}</Splitter.Panel>
          {tabs.open && (
            <Splitter.Panel defaultSize={chatPanels.workspace} min={360}>
              {workspace}
            </Splitter.Panel>
          )}
        </Splitter>
      ) : (
        <>
          {main}
          {/* 平板上占右侧大半屏，手机上全屏 */}
          <Drawer
            open={tabs.open}
            onClose={tabs.collapse}
            size={isTablet ? 'min(720px, 92vw)' : '100vw'}
            closable={false}
            styles={{ body: { padding: 0 } }}
          >
            {workspace}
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

/** 重新生成或编辑后重发：以原提问（或编辑后的文字）与原附件发起新一轮运行。 */
function resendInput(
  { question }: Turn,
  modelId: number | null,
  text = question.content,
): ChatInput {
  return {
    text,
    modelId: modelId ?? undefined,
    files: question.attachments
      .filter((f) => f.available)
      .map((f) => ({ id: f.artifact_id, inContext: Boolean(f.included_in_context) })),
    confirmTools: useUiStore.getState().confirmTools,
  };
}
