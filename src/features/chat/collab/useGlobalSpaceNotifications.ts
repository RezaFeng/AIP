import { useQuery } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';
import { matchPath, useLocation, useNavigate } from 'react-router';
import { toast } from 'sonner';
import { spaceApi } from '@/api/spaces';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useUiStore } from '@/layouts/uiStore';
import {
  getDesktopNotificationStatus,
  notifyGlobalMessage,
  requestDesktopNotificationPermission,
  showDesktopNotification,
} from '@/utils/desktopNotify';
import { spaceKeys } from './queries';

interface SpaceSnapshot {
  unreadCount: number;
  lastSeq: number;
  pendingApprovalCount: number;
  hasMentionMe: boolean;
}

const POLL_INTERVAL_MS = 8_000;
const BASE_TITLE = '南枢';
const PROMPTED_SESSION_KEY = 'nashu.desktopNotifyPrompted';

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
  const [pageActive, setPageActive] = useState(
    () =>
      typeof document === 'undefined' ||
      (document.visibilityState === 'visible' && document.hasFocus()),
  );

  useEffect(() => {
    const syncActive = () =>
      setPageActive(document.visibilityState === 'visible' && document.hasFocus());
    document.addEventListener('visibilitychange', syncActive);
    window.addEventListener('focus', syncActive);
    window.addEventListener('blur', syncActive);
    return () => {
      document.removeEventListener('visibilitychange', syncActive);
      window.removeEventListener('focus', syncActive);
      window.removeEventListener('blur', syncActive);
    };
  }, []);

  // 登录后若当前处于安全上下文且尚未向浏览器申请通知权限，每会话提醒一次引导用户一键开启系统桌面弹窗
  useEffect(() => {
    if (!currentUser) return;
    if (!useUiStore.getState().desktopNotificationsEnabled) return;
    if (getDesktopNotificationStatus() !== 'default') return;
    try {
      if (sessionStorage.getItem(PROMPTED_SESSION_KEY) === '1') return;
      sessionStorage.setItem(PROMPTED_SESSION_KEY, '1');
    } catch {
      // 隐私模式禁用 sessionStorage 时忽略持久化
    }
    toast('开启系统桌面消息提醒', {
      description: '授权后离开页面或切换其他软件也能收到系统弹窗提醒',
      duration: 12_000,
      action: {
        label: '立即开启',
        onClick: () => {
          void requestDesktopNotificationPermission().then((nextStatus) => {
            if (nextStatus === 'granted') {
              useUiStore.getState().setDesktopNotificationsEnabled(true);
              showDesktopNotification({
                title: '南枢桌面消息提醒已开启',
                body: '离开页面或切换其他软件时也会收到系统弹窗提醒',
                tag: 'desktop-notify-welcome',
              });
              toast.success('已开启系统桌面消息提醒');
            } else if (nextStatus === 'denied') {
              toast.error('你已拒绝桌面通知权限，可随时在浏览器地址栏站点权限中重新开启');
            }
          });
        },
      },
    });
  }, [currentUser]);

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

    const pageVisibleAndFocused =
      pageActive && document.visibilityState === 'visible' && document.hasFocus();

    let totalUnread = 0;
    for (const space of spaces) {
      if (space.id === activeSpaceId && pageVisibleAndFocused) continue;
      totalUnread += space.unread_count ?? 0;
    }
    document.title =
      totalUnread > 0 ? `(${totalUnread >= 100 ? '99+' : totalUnread}) ${BASE_TITLE}` : BASE_TITLE;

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
      const prevLastSeq = prev?.lastSeq ?? 0;
      const currLastSeq = space.last_seq ?? 0;

      if (currApproval > prevApproval) {
        notifyGlobalMessage({
          title: `${space.title} · 待审批`,
          body: '有 AI员工任务等待确认后继续执行',
          tag: `space-approval:${space.id}:${currApproval}`,
          onClick: () => void navigate(`/chat/spaces/${space.id}`),
        });
        continue;
      }

      if (currUnread > prevUnread || (currLastSeq > prevLastSeq && currUnread > 0)) {
        const delta = Math.max(1, currUnread - prevUnread);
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
  }, [activeSpaceId, currentUser, navigate, pageActive, spaces]);

  useEffect(() => {
    return () => {
      document.title = BASE_TITLE;
    };
  }, []);
}
