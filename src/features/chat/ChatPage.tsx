import {
  ReducedMotionConfig,
  transition as motionTransition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { ChevronLeft, ChevronRight } from 'lucide-react';
import { motion } from 'motion/react';
import {
  createContext,
  useContext,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent,
  type RefObject,
} from 'react';
import { useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { ChatWorkspace } from './ChatSession';
import { SpaceView } from './collab/SpaceView';
import { ConversationList } from './ConversationList';

const MIN_WIDTH = 220;
const MAX_WIDTH = 360;
const MIN_CHAT_WIDTH = 480;
const KEYBOARD_STEP = 16;

interface ChatLayout {
  /** 会话列表不可见时（窄屏抽屉或宽屏收起）由页面头部按钮打开。 */
  openConversations?: () => void;
}

const ChatLayoutContext = createContext<ChatLayout>({});
const EMPTY_LAYOUT: ChatLayout = {};

export const useChatLayout = () => useContext(ChatLayoutContext);

function clampWidth(value: number, containerWidth?: number) {
  const max = containerWidth
    ? Math.max(MIN_WIDTH, Math.min(MAX_WIDTH, containerWidth - MIN_CHAT_WIDTH))
    : MAX_WIDTH;
  return Math.round(Math.min(max, Math.max(MIN_WIDTH, value)));
}

/** 对话页：会话列表 | 对话内容（内容区自行决定是否显示文件栏）。 */
export function ChatPage() {
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const conversationsWidth = useUiStore((s) => s.chatPanels.conversations);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const conversationsHidden = useUiStore((s) => s.conversationsHidden);
  const toggleConversations = useUiStore((s) => s.toggleConversations);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const { pathname } = useLocation();
  const isCollab = pathname === '/chat/spaces' || pathname.startsWith('/chat/spaces/');
  const [lastPath, setLastPath] = useState(pathname);
  const containerRef = useRef<HTMLDivElement>(null);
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
        <div className="relative h-full min-h-0 overflow-hidden">
          {isCollab ? <SpaceView /> : <ChatWorkspace />}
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

  // 中间会话列表栏由左侧栏与中间栏交界垂直居中把手统一切换，不受左侧栏收起影响
  return (
    <ChatLayoutContext.Provider value={conversationsHidden ? hiddenLayout : EMPTY_LAYOUT}>
      <div ref={containerRef} className="relative flex h-full min-h-0 w-full overflow-hidden">
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                data-slot="conversations-edge-toggle"
                aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                aria-expanded={!conversationsHidden}
                onPointerDown={(e) => e.stopPropagation()}
                onClick={toggleConversations}
                className="absolute top-1/2 left-0 z-20 inline-flex h-11 w-4 -translate-y-1/2 cursor-pointer items-center justify-center rounded-r-lg border border-l-0 border-border bg-card/95 text-muted-foreground shadow-xs transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)] focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              />
            }
          >
            {conversationsHidden ? (
              <ChevronRight className="size-3.5" aria-hidden="true" />
            ) : (
              <ChevronLeft className="size-3.5" aria-hidden="true" />
            )}
          </TooltipTrigger>
          <TooltipContent side="right" sideOffset={6}>
            {conversationsHidden ? '展开会话列表' : '收起会话列表'}
          </TooltipContent>
        </Tooltip>

        <DesktopConversationsDrawer
          hidden={conversationsHidden}
          storedWidth={conversationsWidth}
          containerRef={containerRef}
          onWidthCommit={(next) => resizeChatPanel('conversations', next)}
        />
        <div className="relative h-full min-h-0 min-w-0 flex-1 overflow-hidden">
          {isCollab ? <SpaceView /> : <ChatWorkspace />}
        </div>
      </div>
    </ChatLayoutContext.Provider>
  );
}

interface DrawerProps {
  hidden: boolean;
  storedWidth: number;
  containerRef: RefObject<HTMLDivElement | null>;
  onWidthCommit: (width: number) => void;
}

function DesktopConversationsDrawer(props: DrawerProps) {
  return (
    <ReducedMotionConfig remount>
      <DesktopConversationsDrawerInner {...props} />
    </ReducedMotionConfig>
  );
}

/**
 * 桌面端左侧对话列表抽屉：进入对话或切换展开/收起时使用与 Sheet 一致的左缘推入/收回动效；
 * 外层裁剪宽度占位、内层固定宽滑块平移，避免动画过程挤压内部文字折行，并保持右侧工作区持续挂载。
 */
function DesktopConversationsDrawerInner({
  hidden,
  storedWidth,
  containerRef,
  onWidthCommit,
}: DrawerProps) {
  const [width, setWidth] = useState(() => clampWidth(storedWidth));
  const [dragging, setDragging] = useState(false);
  const dragStateRef = useRef<{ startX: number; startWidth: number } | null>(null);
  const latestWidthRef = useRef(width);

  const reduce = useShouldReduceMotion();
  const enter = useTempoTransition(motionTransition.sheet);
  const leave = useTempoTransition(motionTransition.dismiss);
  const fade = useTempoTransition(motionTransition.fade);
  const instant = motionTransition.instant;

  const shownTransform = 'translateX(0%)';
  const hiddenTransform = reduce ? shownTransform : 'translateX(-100%)';

  const handlePointerDown = (event: PointerEvent<HTMLDivElement>) => {
    event.preventDefault();
    event.currentTarget.setPointerCapture(event.pointerId);
    dragStateRef.current = { startX: event.clientX, startWidth: width };
    latestWidthRef.current = width;
    setDragging(true);
  };

  const handlePointerMove = (event: PointerEvent<HTMLDivElement>) => {
    const state = dragStateRef.current;
    if (!state) return;
    const next = clampWidth(
      state.startWidth + (event.clientX - state.startX),
      containerRef.current?.clientWidth,
    );
    latestWidthRef.current = next;
    setWidth(next);
  };

  const finishDrag = () => {
    if (!dragStateRef.current) return;
    dragStateRef.current = null;
    setDragging(false);
    onWidthCommit(latestWidthRef.current);
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
    event.preventDefault();
    const delta = event.key === 'ArrowRight' ? KEYBOARD_STEP : -KEYBOARD_STEP;
    const next = clampWidth(width + delta, containerRef.current?.clientWidth);
    latestWidthRef.current = next;
    setWidth(next);
    onWidthCommit(next);
  };

  return (
    <>
      <motion.div
        data-slot="conversations-panel"
        aria-hidden={hidden || undefined}
        inert={hidden}
        initial={{ width: hidden || !reduce ? 0 : width }}
        animate={{ width: hidden ? 0 : width }}
        transition={dragging || reduce ? instant : hidden ? leave : enter}
        className="relative h-full shrink-0 overflow-hidden"
      >
        <motion.div
          style={{ width }}
          initial={{ opacity: 0, transform: hiddenTransform }}
          animate={{
            opacity: hidden ? 0 : 1,
            transform: hidden ? hiddenTransform : shownTransform,
          }}
          transition={dragging ? instant : reduce ? fade : hidden ? leave : enter}
          className="h-full"
        >
          <ConversationList />
        </motion.div>
      </motion.div>

      {!hidden && (
        <div
          role="separator"
          aria-orientation="vertical"
          aria-label="调整对话列表宽度"
          aria-valuemin={MIN_WIDTH}
          aria-valuemax={MAX_WIDTH}
          aria-valuenow={width}
          tabIndex={0}
          data-dragging={dragging || undefined}
          onPointerDown={handlePointerDown}
          onPointerMove={handlePointerMove}
          onPointerUp={finishDrag}
          onPointerCancel={finishDrag}
          onKeyDown={handleKeyDown}
          className="relative z-10 -ml-1 h-full w-2 shrink-0 cursor-col-resize outline-none select-none after:pointer-events-none after:absolute after:inset-y-0 after:left-1 after:w-px after:bg-transparent after:transition-colors hover:after:bg-[var(--nw-primary-border)] focus-visible:after:bg-primary data-[dragging=true]:after:bg-primary"
        />
      )}
    </>
  );
}
