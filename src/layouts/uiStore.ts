import { create } from 'zustand';
import { persist } from 'zustand/middleware';

type ChatPanel = 'conversations' | 'workspace';

/** 推理强度目前仅为前端偏好（后端只有开启/关闭），按智能体记忆。 */
export type ReasoningStrength = 'low' | 'medium' | 'high';

interface UiState {
  navCollapsed: boolean;
  setNavCollapsed: (collapsed: boolean) => void;
  toggleNav: () => void;
  /** 对话页的会话列表栏是否收起（宽屏）。 */
  conversationsHidden: boolean;
  toggleConversations: () => void;
  /** 对话页可拖拽栏的宽度（px）。 */
  chatPanels: Record<ChatPanel, number>;
  resizeChatPanel: (panel: ChatPanel, width: number) => void;
  reasoningStrength: Record<number, ReasoningStrength>;
  setReasoningStrength: (agentId: number, strength: ReasoningStrength) => void;
  /** 对话中每次调用连接器工具前都要求确认（只会收紧连接器的审批设置）。 */
  confirmTools: boolean;
  toggleConfirmTools: () => void;
  /** 是否在浏览器后台/失焦时发送系统级桌面消息弹窗（Windows / macOS / Linux）。 */
  desktopNotificationsEnabled: boolean;
  setDesktopNotificationsEnabled: (enabled: boolean) => void;
}

export const useUiStore = create<UiState>()(
  persist(
    (set) => ({
      navCollapsed: false,
      setNavCollapsed: (collapsed) => set({ navCollapsed: collapsed }),
      toggleNav: () => set((s) => ({ navCollapsed: !s.navCollapsed })),
      conversationsHidden: false,
      toggleConversations: () => set((s) => ({ conversationsHidden: !s.conversationsHidden })),
      chatPanels: { conversations: 264, workspace: 560 },
      resizeChatPanel: (panel, width) =>
        set((s) => ({ chatPanels: { ...s.chatPanels, [panel]: Math.round(width) } })),
      reasoningStrength: {},
      setReasoningStrength: (agentId, strength) =>
        set((s) => ({ reasoningStrength: { ...s.reasoningStrength, [agentId]: strength } })),
      confirmTools: false,
      toggleConfirmTools: () => set((s) => ({ confirmTools: !s.confirmTools })),
      desktopNotificationsEnabled: true,
      setDesktopNotificationsEnabled: (enabled) => set({ desktopNotificationsEnabled: enabled }),
    }),
    {
      name: 'nashu.ui',
      // 新增的栏位在旧的本地存储中没有宽度，按默认值补齐
      merge: (persisted, current) => {
        const saved = persisted as Partial<UiState>;
        return { ...current, ...saved, chatPanels: { ...current.chatPanels, ...saved.chatPanels } };
      },
    },
  ),
);
