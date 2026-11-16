import { create } from 'zustand';
import { persist } from 'zustand/middleware';

export type ChatPanel = 'conversations' | 'files';

interface UiState {
  navCollapsed: boolean;
  toggleNav: () => void;
  /** 对话页可拖拽栏的宽度（px）。 */
  chatPanels: Record<ChatPanel, number>;
  resizeChatPanel: (panel: ChatPanel, width: number) => void;
}

export const useUiStore = create<UiState>()(
  persist(
    (set) => ({
      navCollapsed: false,
      toggleNav: () => set((s) => ({ navCollapsed: !s.navCollapsed })),
      chatPanels: { conversations: 264, files: 360 },
      resizeChatPanel: (panel, width) =>
        set((s) => ({ chatPanels: { ...s.chatPanels, [panel]: Math.round(width) } })),
    }),
    { name: 'nashu.ui' },
  ),
);
