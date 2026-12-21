import { Fragment, useCallback } from 'react';
import { useNavigate, useParams } from 'react-router';
import { sessionApi, type Session } from '@/api/chat';
import { confirmDialog, promptDialog } from '@/components/ConfirmDialog';
import {
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuSub,
  ContextMenuSubContent,
  ContextMenuSubTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
} from '@/components/ui/dropdown-menu';
import { useAction } from '@/hooks/useAction';
import { useProjectCache, useProjects } from '@/features/projects/queries';
import { useChatCache } from './queries';

type SessionPatch = Partial<Pick<Session, 'title' | 'archived' | 'project_id'>>;

export interface ConversationMenuItem {
  key: string;
  label: string;
  destructive?: boolean;
  disabled?: boolean;
  onSelect?: () => void;
  children?: ConversationMenuItem[];
}

/** 会话的重命名 / 移动工作区 / 归档 / 删除，供会话列表与对话头部共用。 */
export function useConversationMenu() {
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const cache = useChatCache();
  const projectCache = useProjectCache();
  const { data: projects = [] } = useProjects(false);
  const { run } = useAction(() =>
    Promise.all([cache.refreshConversations(), projectCache.refreshAll()]),
  );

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
    (session: Session): ConversationMenuItem[] => {
      const moveItems: ConversationMenuItem[] = [
        {
          key: 'move-default',
          label: session.project_id == null ? '默认工作区（当前）' : '默认工作区',
          disabled: session.project_id == null,
          onSelect: () => void update(session, { project_id: null }, '已移回默认工作区'),
        },
        ...projects.map((project) => {
          const isCurrent = session.project_id === project.id;
          return {
            key: `move-${project.id}`,
            label: isCurrent ? `${project.name}（当前）` : project.name,
            disabled: isCurrent,
            onSelect: () =>
              void update(session, { project_id: project.id }, `已移入「${project.name}」`),
          };
        }),
      ];

      return [
        { key: 'rename', label: '重命名', onSelect: () => void rename(session) },
        { key: 'move', label: '移动到工作区', children: moveItems },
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
      ];
    },
    [projects, rename, update, remove],
  );
}

export function ConversationDropdownItems({ items }: { items: ConversationMenuItem[] }) {
  return (
    <>
      {items.map((m, idx) => (
        <Fragment key={m.key}>
          {m.destructive && idx > 0 && <DropdownMenuSeparator />}
          {m.children ? (
            <DropdownMenuSub>
              <DropdownMenuSubTrigger>{m.label}</DropdownMenuSubTrigger>
              <DropdownMenuSubContent className="max-h-64 w-52">
                {m.children.map((child) => (
                  <DropdownMenuItem
                    key={child.key}
                    disabled={child.disabled}
                    variant={child.destructive ? 'destructive' : 'default'}
                    onClick={child.onSelect}
                  >
                    <span className="truncate">{child.label}</span>
                  </DropdownMenuItem>
                ))}
              </DropdownMenuSubContent>
            </DropdownMenuSub>
          ) : (
            <DropdownMenuItem
              disabled={m.disabled}
              variant={m.destructive ? 'destructive' : 'default'}
              onClick={m.onSelect}
            >
              {m.label}
            </DropdownMenuItem>
          )}
        </Fragment>
      ))}
    </>
  );
}

export function ConversationContextItems({ items }: { items: ConversationMenuItem[] }) {
  return (
    <>
      {items.map((m, idx) => (
        <Fragment key={m.key}>
          {m.destructive && idx > 0 && <ContextMenuSeparator />}
          {m.children ? (
            <ContextMenuSub>
              <ContextMenuSubTrigger>{m.label}</ContextMenuSubTrigger>
              <ContextMenuSubContent className="max-h-64 w-52">
                {m.children.map((child) => (
                  <ContextMenuItem
                    key={child.key}
                    disabled={child.disabled}
                    variant={child.destructive ? 'destructive' : 'default'}
                    onClick={child.onSelect}
                  >
                    <span className="truncate">{child.label}</span>
                  </ContextMenuItem>
                ))}
              </ContextMenuSubContent>
            </ContextMenuSub>
          ) : (
            <ContextMenuItem
              disabled={m.disabled}
              variant={m.destructive ? 'destructive' : 'default'}
              onClick={m.onSelect}
            >
              {m.label}
            </ContextMenuItem>
          )}
        </Fragment>
      ))}
    </>
  );
}
