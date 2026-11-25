import { createContext, useContext, useMemo, useRef, useState } from 'react';
import { useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from '@/components/ui/resizable';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ChatWorkspace } from './ChatSession';
import { ConversationList } from './ConversationList';

interface ChatLayout {
  /** 会话列表不可见时（窄屏抽屉或宽屏收起）由页面头部按钮打开。 */
  openConversations?: () => void;
}

const ChatLayoutContext = createContext<ChatLayout>({});

export const useChatLayout = () => useContext(ChatLayoutContext);

/** 对话页：会话列表 | 对话内容（内容区自行决定是否显示文件栏）。 */
export function ChatPage() {
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const conversationsWidth = useUiStore((s) => s.chatPanels.conversations);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const conversationsHidden = useUiStore((s) => s.conversationsHidden);
  const toggleConversations = useUiStore((s) => s.toggleConversations);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const { pathname } = useLocation();
  const [lastPath, setLastPath] = useState(pathname);
  const widthRef = useRef(conversationsWidth);
  const drawerLayout = useMemo(() => ({ openConversations: () => setDrawerOpen(true) }), []);
  const hiddenLayout = useMemo(
    () => ({ openConversations: toggleConversations }),
    [toggleConversations],
  );
  if (pathname !== lastPath) {
    setLastPath(pathname);
    setDrawerOpen(false);
  }

  if (!isLaptopUp) {
    return (
      <ChatLayoutContext.Provider value={drawerLayout}>
        <div className="h-full min-h-0 overflow-hidden">
          <ChatWorkspace />
        </div>
        <Sheet open={drawerOpen} onOpenChange={setDrawerOpen}>
          <SheetContent
            side="left"
            showCloseButton={false}
            className="w-[300px] max-w-full gap-0 p-0"
          >
            <SheetTitle className="sr-only">对话列表</SheetTitle>
            <SheetDescription className="sr-only">查看、搜索并切换历史对话</SheetDescription>
            <ConversationList />
          </SheetContent>
        </Sheet>
      </ChatLayoutContext.Provider>
    );
  }

  // 会话列表由侧栏“对话”菜单项上的按钮收起；收起后对话头部也提供展开入口
  if (conversationsHidden) {
    return (
      <ChatLayoutContext.Provider value={hiddenLayout}>
        <div className="h-full min-h-0 overflow-hidden">
          <ChatWorkspace />
        </div>
      </ChatLayoutContext.Provider>
    );
  }

  return (
    <ResizablePanelGroup
      orientation="horizontal"
      className="h-full min-h-0"
      onLayoutChanged={() => resizeChatPanel('conversations', widthRef.current)}
    >
      <ResizablePanel
        id="conversations"
        defaultSize={conversationsWidth}
        minSize={220}
        maxSize={360}
        style={{ overflow: 'hidden' }}
        onResize={(size) => {
          widthRef.current = size.inPixels;
        }}
      >
        <ConversationList />
      </ResizablePanel>
      <ResizableHandle />
      <ResizablePanel id="chat-outlet" minSize={480} style={{ overflow: 'hidden' }}>
        <ChatWorkspace />
      </ResizablePanel>
    </ResizablePanelGroup>
  );
}
