import { createContext, useContext } from 'react';
import type { FileRef } from '@/api/chat';
import type { SubagentTabTarget } from './subagentStatus';
import type { ApprovalDecision } from './submit';

/**
 * 消息气泡里的业务交互，通过 context 下发以保持组件引用稳定。
 * 编辑与重发由 assistant-ui useExternalStoreRuntime 驱动；这里只保留审批、文件与协作成员跳转。
 */
export interface ChatActions {
  sessionId: string;
  annotationScope?: string;
  agentName: string;
  decide: (decision: ApprovalDecision) => Promise<void>;
  previewFile: (file: FileRef, options?: { scope?: string }) => void;
  downloadFile: (file: FileRef) => void;
  openSubagent: (target: SubagentTabTarget) => void;
}

export const ChatActionsContext = createContext<ChatActions | null>(null);

export function useChatActions() {
  const actions = useContext(ChatActionsContext);
  if (!actions) throw new Error('useChatActions 必须在 ChatActionsContext 中使用');
  return actions;
}
