import { Drawer, Splitter } from 'antd';
import { createContext, useContext, useState } from 'react';
import { Outlet, useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ConversationList } from './ConversationList';
import styles from './ChatPage.module.css';

interface ChatLayout {
  /** 会话列表不可见时（窄屏抽屉或宽屏收起）由页面头部按钮打开。 */
  openConversations?: () => void;
}

const ChatLayoutContext = createContext<ChatLayout>({});

export const useChatLayout = () => useContext(ChatLayoutContext);

/** 对话页：会话列表 | 对话内容（内容区自行决定是否显示文件栏）。 */
export function ChatPage() {
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const { chatPanels, resizeChatPanel, conversationsHidden, toggleConversations } = useUiStore();
  const [drawerOpen, setDrawerOpen] = useState(false);
  const { pathname } = useLocation();
  const [lastPath, setLastPath] = useState(pathname);
  if (pathname !== lastPath) {
    setLastPath(pathname);
    setDrawerOpen(false);
  }

  if (!isLaptopUp) {
    return (
      <ChatLayoutContext.Provider value={{ openConversations: () => setDrawerOpen(true) }}>
        <div className={styles.page}>
          <Outlet />
        </div>
        <Drawer
          open={drawerOpen}
          onClose={() => setDrawerOpen(false)}
          placement="left"
          size={300}
          closable={false}
          styles={{ body: { padding: 0 } }}
        >
          <ConversationList />
        </Drawer>
      </ChatLayoutContext.Provider>
    );
  }

  // 会话列表由侧栏“对话”菜单项上的按钮收起；收起后对话头部也提供展开入口
  if (conversationsHidden) {
    return (
      <ChatLayoutContext.Provider value={{ openConversations: toggleConversations }}>
        <div className={styles.page}>
          <Outlet />
        </div>
      </ChatLayoutContext.Provider>
    );
  }

  return (
    <Splitter
      className={styles.page}
      onResizeEnd={([conversations]) => resizeChatPanel('conversations', conversations)}
    >
      <Splitter.Panel defaultSize={chatPanels.conversations} min={220} max={360}>
        <ConversationList />
      </Splitter.Panel>
      <Splitter.Panel min={480}>
        <Outlet />
      </Splitter.Panel>
    </Splitter>
  );
}
