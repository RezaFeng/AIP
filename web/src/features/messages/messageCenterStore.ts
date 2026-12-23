import { create } from 'zustand';

export type MessageCenterTab = 'approvals' | 'tasks';

export interface MessageCenterTarget {
  tab: MessageCenterTab;
  ticketId?: string | null;
}

export function buildMessageCenterPath(opts?: {
  tab?: MessageCenterTab;
  ticketId?: string | null;
}): string {
  const params = new URLSearchParams();
  if (opts?.tab === 'tasks') {
    params.set('tab', 'tasks');
  } else if (opts?.tab === 'approvals') {
    params.set('tab', 'approvals');
  }
  if (opts?.ticketId) {
    params.set('ticket', opts.ticketId);
  }
  const qs = params.toString();
  return qs ? `/messages?${qs}` : '/messages';
}

interface MessageCenterState {
  pendingTarget: MessageCenterTarget | null;
  openCenter: (opts?: { tab?: MessageCenterTab; ticketId?: string | null }) => void;
  consumeTarget: () => void;
}

/** 跨模块跳转消息中心页面的轻量通道（如从发布抽屉直达指定审批单）。 */
export const useMessageCenterStore = create<MessageCenterState>()((set) => ({
  pendingTarget: null,
  openCenter: (opts) =>
    set({
      pendingTarget: {
        tab: opts?.tab ?? 'approvals',
        ticketId: opts?.ticketId ?? null,
      },
    }),
  consumeTarget: () => set({ pendingTarget: null }),
}));
