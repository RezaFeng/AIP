import { useCallback, useEffect, useState } from 'react';
import { toast } from 'sonner';
import {
  getDesktopNotificationStatus,
  requestDesktopNotificationPermission,
  showDesktopNotification,
  subscribeDesktopNotificationStatus,
  type DesktopNotificationStatus,
} from '@/utils/desktopNotify';
import { useUiStore } from './uiStore';

/** 统一管理浏览器原生桌面消息提醒的权限申请与开关状态。 */
export function useDesktopNotifyControl() {
  const enabled = useUiStore((s) => s.desktopNotificationsEnabled);
  const setEnabled = useUiStore((s) => s.setDesktopNotificationsEnabled);
  const [status, setStatus] = useState<DesktopNotificationStatus>(() =>
    getDesktopNotificationStatus(),
  );

  useEffect(() => {
    const sync = () => setStatus(getDesktopNotificationStatus());
    const unsub = subscribeDesktopNotificationStatus(sync);
    window.addEventListener('focus', sync);
    return () => {
      unsub();
      window.removeEventListener('focus', sync);
    };
  }, []);

  const isActive = status === 'granted' && enabled;
  const needsPermission = status === 'default' && enabled;

  const toggle = useCallback(async () => {
    const current = getDesktopNotificationStatus();
    setStatus(current);

    if (current === 'unsupported') {
      toast.info('当前浏览器不支持系统桌面通知，已继续使用站内提醒');
      return;
    }
    if (current === 'insecure') {
      toast.info('当前为非安全 HTTP 环境，仅支持站内消息提醒（HTTPS 或本机访问可启用系统弹窗）');
      return;
    }
    if (current === 'denied') {
      toast.error('浏览器已屏蔽桌面通知，请在地址栏站点权限中将「通知」设为允许');
      return;
    }
    if (current === 'granted') {
      const next = !enabled;
      setEnabled(next);
      toast.success(next ? '已开启系统桌面消息提醒' : '已关闭系统桌面消息提醒');
      return;
    }

    const grantedStatus = await requestDesktopNotificationPermission();
    setStatus(grantedStatus);
    if (grantedStatus === 'granted') {
      setEnabled(true);
      showDesktopNotification({
        title: '元贝桌面消息提醒已开启',
        body: '收到协作群新消息或待审批时将弹出系统提醒',
        tag: 'desktop-notify-welcome',
      });
      toast.success('已开启系统桌面消息提醒');
    } else if (grantedStatus === 'denied') {
      toast.error('你已拒绝桌面通知权限，可随时在浏览器站点权限中重新开启');
    }
  }, [enabled, setEnabled]);

  const tooltip =
    status === 'insecure'
      ? '非安全 HTTP 环境仅支持站内提醒'
      : status === 'unsupported'
        ? '当前浏览器不支持系统桌面提醒'
        : status === 'denied'
          ? '桌面通知已被浏览器屏蔽'
          : isActive
            ? '桌面消息提醒已开启（点击关闭）'
            : '开启系统桌面弹窗提醒（离开页面/浏览器也能收到）';

  const menuLabel = isActive ? '关闭桌面提醒' : '开启桌面提醒';

  return { status, isActive, needsPermission, toggle, tooltip, menuLabel };
}
