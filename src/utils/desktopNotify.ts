import { toast } from 'sonner';
import { useUiStore } from '@/layouts/uiStore';

export type DesktopNotificationStatus =
  'granted' | 'default' | 'denied' | 'unsupported' | 'insecure';

const DEDUP_TTL_MS = 10_000;
const recentTags = new Map<string, number>();

function isDuplicateTag(tag?: string): boolean {
  if (!tag) return false;
  const now = Date.now();
  for (const [key, expiresAt] of recentTags) {
    if (expiresAt <= now) recentTags.delete(key);
  }
  const existing = recentTags.get(tag);
  if (existing && existing > now) return true;
  recentTags.set(tag, now + DEDUP_TTL_MS);
  return false;
}

/** 检测当前浏览器与上下文（HTTPS / localhost）的系统桌面通知支持与授权状态。 */
export function getDesktopNotificationStatus(): DesktopNotificationStatus {
  if (typeof window === 'undefined' || typeof window.Notification === 'undefined') {
    return 'unsupported';
  }
  if (!window.isSecureContext) {
    return 'insecure';
  }
  return window.Notification.permission;
}

/** 必须在用户点击手势内调用：向浏览器申请系统桌面通知权限（支持 Windows / macOS / Linux）。 */
export async function requestDesktopNotificationPermission(): Promise<DesktopNotificationStatus> {
  const current = getDesktopNotificationStatus();
  if (current === 'unsupported' || current === 'insecure' || current === 'granted') {
    return current;
  }
  try {
    const result = await new Promise<NotificationPermission>((resolve) => {
      const maybePromise = window.Notification.requestPermission((perm) => resolve(perm));
      if (maybePromise && typeof maybePromise.then === 'function') {
        void maybePromise.then(resolve).catch(() => resolve(window.Notification.permission));
      }
    });
    return result;
  } catch {
    return getDesktopNotificationStatus();
  }
}

export interface DesktopNotifyPayload {
  title: string;
  body: string;
  tag?: string;
  onClick?: () => void;
}

/** 发送一条浏览器原生系统桌面弹窗通知（Windows / macOS / Linux 原生通知中心）。 */
export function showDesktopNotification({
  title,
  body,
  tag,
  onClick,
}: DesktopNotifyPayload): boolean {
  if (getDesktopNotificationStatus() !== 'granted') return false;
  try {
    const notification = new window.Notification(title, {
      body,
      tag,
      icon: '/favicon.svg',
    });
    notification.onclick = () => {
      window.focus();
      onClick?.();
      notification.close();
    };
    return true;
  } catch {
    return false;
  }
}

/**
 * 全局消息提醒统一入口：
 * - 页面后台/失焦（或 forceDesktop）且已授权开启桌面提醒时，优先调用浏览器原生 OS 系统弹窗；
 * - 页面前台可见时，通过 Sonner 展示带一键跳转的全局站内提醒。
 * 同一 tag 在 10 秒内自动去重（避免 SSE 与后台列表轮询重复提示）。
 */
export function notifyGlobalMessage(
  payload: DesktopNotifyPayload & { forceDesktop?: boolean },
): void {
  if (isDuplicateTag(payload.tag)) return;

  const isBackgroundOrUnfocused =
    typeof document !== 'undefined' &&
    (document.visibilityState !== 'visible' || !document.hasFocus());
  const desktopEnabled = useUiStore.getState().desktopNotificationsEnabled;

  if (
    (payload.forceDesktop || isBackgroundOrUnfocused) &&
    desktopEnabled &&
    getDesktopNotificationStatus() === 'granted'
  ) {
    const shown = showDesktopNotification(payload);
    if (shown && isBackgroundOrUnfocused) return;
  }

  if (typeof document === 'undefined' || document.visibilityState === 'visible') {
    toast(payload.title, {
      description: payload.body,
      action: payload.onClick
        ? {
            label: '查看',
            onClick: payload.onClick,
          }
        : undefined,
    });
  }
}
