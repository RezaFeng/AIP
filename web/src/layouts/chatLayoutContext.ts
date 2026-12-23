import { createContext, useContext } from 'react';
import type { Project } from '@/api/projects';

export interface OpenProjectDrawerOptions {
  projectId?: string;
  initialTab?: 'config' | 'files';
  onCreated?: (project: Project) => void;
}

export interface ChatLayout {
  /** 会话列表不可见时（窄屏抽屉或宽屏收起）由页面头部按钮打开。 */
  openConversations?: () => void;
  openProjectDrawer: (options?: OpenProjectDrawerOptions) => void;
  requestDeleteProject: (project: Project, onDeleted?: (deletedSessions: boolean) => void) => void;
}

export const ChatLayoutContext = createContext<ChatLayout>({
  openProjectDrawer: () => undefined,
  requestDeleteProject: () => undefined,
});

export const useChatLayout = () => useContext(ChatLayoutContext);
