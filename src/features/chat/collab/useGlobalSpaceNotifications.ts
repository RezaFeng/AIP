import { useQuery } from '@tanstack/react-query';
import { useEffect, useRef } from 'react';
import { matchPath, useLocation, useNavigate } from 'react-router';
import { spaceApi } from '@/api/spaces';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { notifyGlobalMessage } from '@/utils/desktopNotify';
import { spaceKeys } from './queries';

interface SpaceSnapshot {
  unreadCount: number;
  lastSeq: number;
  pendingApprovalCount: number;
  hasMentionMe: boolean;
}

const POLL_INTERVAL_MS = 8_000;
const BASE_TITLE = '南枢';

/**
 * 全局协作群消息监听（挂在 AppLayout，覆盖全站任意页面与后台标签页）：
 * - 复用 spaceKeys.list(false) 低频后台轮询，发现任意群新增未读消息或待审批时触发全局提醒与系统桌面弹窗；
 * - 同步更新浏览器标签页标题未读计数 `(N) 南枢`。
 */
export function useGlobalSpaceNotifications() {
  const { data: currentUser } = useCurrentUser();
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const baselineRef = useRef<Map<string, SpaceSnapshot> | null>(null);

  const match = matchPath('/chat/spaces/:spaceId', pathname);
  const activeSpaceId = match?.params.spaceId;

  const { data: spaces } = useQuery({
    queryKey: spaceKeys.list(false),
    enabled: Boolean(currentUser),
    queryFn: ({ signal }) => spaceApi.list(false, signal),
    refetchInterval: POLL_INTERVAL_MS,
    refetchIntervalInBackground: true,
    refetchOnWindowFocus: true,
  });

  useEffect(() => {
    if (!currentUser) {
      baselineRef.current = null;
      document.title = BASE_TITLE;
      return;
    }
    if (!spaces) return;

    const pageVisibleAndFocused = document.visibilityState === 'visible' && document.hasFocus();

    let totalUnread = 0;
    for (const space of spaces) {
      if (space.id === activeSpaceId && pageVisibleAndFocused) continue;
      totalUnread += space.unread_count ?? 0;
    }
    document.title =
      totalUnread > 0 ? `(${totalUnread > 99 ? '99+' : totalUnread}) ${BASE_TITLE}` : BASE_TITLE;

    const prevMap = baselineRef.current;
    const nextMap = new Map<string, SpaceSnapshot>();
    for (const space of spaces) {
      nextMap.set(space.id, {
        unreadCount: space.unread_count ?? 0,
        lastSeq: space.last_seq ?? 0,
        pendingApprovalCount: space.pending_approval_count ?? 0,
        hasMentionMe: Boolean(space.has_mention_me),
      });
    }

    // 首次拉取仅建立基线，不对历史未读弹窗轰炸
    if (!prevMap) {
      baselineRef.current = nextMap;
      return;
    }

    for (const space of spaces) {
      const prev = prevMap.get(space.id);
      const isActivelyViewing = space.id === activeSpaceId && pageVisibleAndFocused;
      if (isActivelyViewing) continue;

      const prevApproval = prev?.pendingApprovalCount ?? 0;
      const currApproval = space.pending_approval_count ?? 0;
      const prevUnread = prev?.unreadCount ?? 0;
      const currUnread = space.unread_count ?? 0;

      if (currApproval > prevApproval) {
        notifyGlobalMessage({
          title: `${space.title} · 待审批`,
          body: '有 AI员工任务等待确认后继续执行',
          tag: `space-approval:${space.id}:${currApproval}`,
          onClick: () => void navigate(`/chat/spaces/${space.id}`),
        });
        continue;
      }

      if (currUnread > prevUnread) {
        const delta = currUnread - prevUnread;
        const mentionedMe = Boolean(space.has_mention_me);
        notifyGlobalMessage({
          title: mentionedMe ? `${space.title}（有人 @ 了你）` : space.title,
          body: space.last_message_preview || `收到 ${delta} 条新消息`,
          tag: `space-msg:${space.id}:${space.last_seq}`,
          onClick: () => void navigate(`/chat/spaces/${space.id}`),
        });
      }
    }

    baselineRef.current = nextMap;
  }, [activeSpaceId, currentUser, navigate, spaces]);

  useEffect(() => {
    return () => {
      document.title = BASE_TITLE;
    };
  }, []);
}
