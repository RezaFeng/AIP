import { useCallback } from 'react';
import { useNavigate, useParams } from 'react-router';
import { sessionApi, type Session } from '@/api/chat';
import { confirmDialog, promptDialog } from '@/components/ConfirmDialog';
import { useAction } from '@/hooks/useAction';
import { useChatCache } from './queries';

type SessionPatch = Partial<Pick<Session, 'title' | 'archived'>>;

export interface ConversationMenuItem {
  key: string;
  label: string;
  destructive?: boolean;
  onSelect: () => void;
}

/** 会话的重命名 / 归档 / 删除，供会话列表与对话头部共用。 */
export function useConversationMenu() {
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const cache = useChatCache();
  const { run } = useAction(cache.refreshConversations);

  /** 更新成功后写回会话；失败（如版本冲突）时重新读取该会话，下次操作用最新版本。 */
  const update = useCallback(
    (session: Session, patch: SessionPatch, success: string) =>
      run(
        () =>
          sessionApi.update(session, patch).then(cache.putSession, (error: Error) => {
            void cache.refreshSession(session.id);
            throw error;
          }),
        success,
      ),
    [run, cache],
  );

  const rename = useCallback(
    (session: Session) =>
      promptDialog({
        title: '重命名对话',
        defaultValue: session.title,
        maxLength: 128,
        onConfirm: (title) => update(session, { title }, '已重命名'),
      }),
    [update],
  );

  const remove = useCallback(
    (session: Session) =>
      confirmDialog({
        title: `删除“${session.title}”？`,
        description: '删除后对话记录将无法恢复。',
        confirmText: '删除',
        destructive: true,
        onConfirm: async () => {
          const removed = await run(() => sessionApi.remove(session), '对话已删除');
          if (removed && session.id === sessionId) navigate('/chat');
        },
      }),
    [run, sessionId, navigate],
  );

  return useCallback(
    (session: Session): ConversationMenuItem[] => [
      { key: 'rename', label: '重命名', onSelect: () => void rename(session) },
      {
        key: 'archive',
        label: session.archived ? '取消归档' : '归档',
        onSelect: () =>
          void update(
            session,
            { archived: !session.archived },
            session.archived ? '已取消归档' : '已归档',
          ),
      },
      { key: 'delete', label: '删除', destructive: true, onSelect: () => void remove(session) },
    ],
    [rename, update, remove],
  );
}
