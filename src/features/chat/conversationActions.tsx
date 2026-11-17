import { App, Input, type MenuProps } from 'antd';
import { useNavigate, useParams } from 'react-router';
import { sessionApi, type Session } from '@/api/chat';
import { useAction } from '@/hooks/useAction';
import { useChatCache } from './queries';

type SessionPatch = Partial<Pick<Session, 'title' | 'archived'>>;

/** 会话的重命名 / 归档 / 删除，供会话列表与对话头部共用。 */
export function useConversationMenu() {
  const { modal } = App.useApp();
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const cache = useChatCache();
  const { run } = useAction(cache.refreshConversations);

  /** 更新成功后写回会话；失败（如版本冲突）时重新读取该会话，下次操作用最新版本。 */
  const update = (session: Session, patch: SessionPatch, success: string) =>
    run(
      () =>
        sessionApi.update(session, patch).then(cache.putSession, (error: Error) => {
          void cache.refreshSession(session.id);
          throw error;
        }),
      success,
    );

  const rename = (session: Session) => {
    let title = session.title;
    modal.confirm({
      title: '重命名对话',
      icon: null,
      content: (
        <Input
          defaultValue={session.title}
          maxLength={128}
          autoFocus
          onChange={(e) => (title = e.target.value)}
        />
      ),
      onOk: () => title.trim() && update(session, { title: title.trim() }, '已重命名'),
    });
  };

  const remove = (session: Session) =>
    modal.confirm({
      title: `删除“${session.title}”？`,
      content: '删除后对话记录将无法恢复。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: async () => {
        const removed = await run(() => sessionApi.remove(session), '对话已删除');
        if (removed && session.id === sessionId) navigate('/chat');
      },
    });

  return (session: Session): MenuProps['items'] => [
    { key: 'rename', label: '重命名', onClick: () => rename(session) },
    {
      key: 'archive',
      label: session.archived ? '取消归档' : '归档',
      onClick: () =>
        update(
          session,
          { archived: !session.archived },
          session.archived ? '已取消归档' : '已归档',
        ),
    },
    { type: 'divider' },
    { key: 'delete', label: '删除', danger: true, onClick: () => remove(session) },
  ];
}
