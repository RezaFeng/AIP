import { createContext, useContext } from 'react';
import type { FileRef } from '@/api/chat';
import type { Turn } from './reply';
import type { ApprovalDecision } from './submit';

/**
 * 消息气泡里的交互，通过 context 下发以保持 Bubble.List 的 role 配置稳定。
 * 不含“是否在运行”这类随运行变化的状态：变化会让所有气泡重渲染，需要时由操作自行判断。
 */
export interface ChatActions {
  /** 当前会话：气泡据此订阅自己那一轮的实时回复。 */
  sessionId: string;
  agentName: string;
  decide: (decision: ApprovalDecision) => Promise<void>;
  /** 以原提问（或编辑后的文字）与原附件重新发送；运行中提示等待。 */
  resend: (turn: Turn, text?: string) => void;
  /** 正在编辑的提问（消息 ID），undefined 表示未在编辑。 */
  editingId?: string;
  /** 开始编辑某条提问（运行中提示等待），undefined 结束编辑。 */
  editQuestion: (id: string | undefined) => void;
  previewFile: (file: FileRef) => void;
  downloadFile: (file: FileRef) => void;
}

export const ChatActionsContext = createContext<ChatActions | null>(null);

export function useChatActions() {
  const actions = useContext(ChatActionsContext);
  if (!actions) throw new Error('useChatActions 必须在 ChatActionsContext 中使用');
  return actions;
}
