import { toast } from 'sonner';
import { useUiStore } from '@/layouts/uiStore';

export type DesktopNotificationStatus =
  'granted' | 'default' | 'denied' | 'unsupported' | 'insecure';

const DEDUP_TTL_MS = 10_000;
const recentTags = new Map<string, number>();
const statusListeners = new Set<() => void>();

function notifyStatusChanged() {
  for (const listener of statusListeners) listener();
}

/** 订阅系统桌面通知授权状态变化，供侧栏铃铛与账号菜单实时同步。 */
export function subscribeDesktopNotificationStatus(listener: () => void): () => void {
  statusListeners.add(listener);
  return () => statusListeners.delete(listener);
}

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
    notifyStatusChanged();
    return result;
  } catch {
    notifyStatusChanged();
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
      icon: '/notification-icon.png',
      silent: false,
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
 * - 已授权且开启系统桌面提醒时，无论用户切到站内其他页面、其他标签页还是离开浏览器切到其他软件，
 *   均直接弹出操作系统原生桌面通知（Windows / macOS / Linux）；
 * - 仅在未授权、已关闭或非安全 HTTP 环境下，降级为站内 Sonner 全局 Toast。
 * 同一 tag 在 10 秒内自动去重（避免 SSE 与后台列表轮询重复提示）。
 */
export function notifyGlobalMessage(
  payload: DesktopNotifyPayload & { forceDesktop?: boolean },
): void {
  if (isDuplicateTag(payload.tag)) return;

  const desktopEnabled = useUiStore.getState().desktopNotificationsEnabled;
  const status = getDesktopNotificationStatus();

  if (desktopEnabled && status === 'granted') {
    const shown = showDesktopNotification(payload);
    if (shown) return;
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
