import { create } from 'zustand';

export type MessageCenterTab = 'approvals' | 'tasks';

interface MessageCenterState {
  open: boolean;
  /** 首次打开后置为 true，避免未打开时挂载弹窗内部查询。 */
  mounted: boolean;
  activeTab: MessageCenterTab;
  selectedTicketId: string | null;
  openCenter: (opts?: { tab?: MessageCenterTab; ticketId?: string | null }) => void;
  closeCenter: () => void;
  setOpen: (open: boolean) => void;
  setActiveTab: (tab: MessageCenterTab) => void;
  selectTicket: (ticketId: string | null) => void;
}

export const useMessageCenterStore = create<MessageCenterState>()((set) => ({
  open: false,
  mounted: false,
  activeTab: 'approvals',
  selectedTicketId: null,
  openCenter: (opts) =>
    set((state) => ({
      open: true,
      mounted: true,
      activeTab: opts?.tab ?? state.activeTab,
      selectedTicketId: opts?.ticketId !== undefined ? opts.ticketId : state.selectedTicketId,
    })),
  closeCenter: () => set({ open: false }),
  setOpen: (open) => set((state) => ({ open, mounted: state.mounted || open })),
  setActiveTab: (activeTab) => set({ activeTab }),
  selectTicket: (selectedTicketId) => set({ selectedTicketId }),
}));
