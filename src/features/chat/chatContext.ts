import { createContext, useContext } from 'react';
import type { FileRef } from '@/api/chat';
import type { Turn } from './reply';

/** 消息气泡里的交互，通过 context 下发以保持 Bubble.List 的 role 配置稳定。 */
export interface ChatActions {
  agentName: string;
  running: boolean;
  decide: (decision: 'approve' | 'reject') => Promise<void>;
  regenerate: (turn: Turn) => void;
  previewFile: (file: FileRef) => void;
  downloadFile: (file: FileRef) => void;
}

export const ChatActionsContext = createContext<ChatActions | null>(null);

export function useChatActions() {
  const actions = useContext(ChatActionsContext);
  if (!actions) throw new Error('useChatActions 必须在 ChatActionsContext 中使用');
  return actions;
}
