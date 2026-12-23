import {
  transition as motionTransition,
  ReducedMotionConfig,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { motion } from 'motion/react';
import {
  lazy,
  Suspense,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent,
  type RefObject,
} from 'react';
import { useLocation, useNavigate } from 'react-router';
import type { Project } from '@/api/projects';
import { breakpoints } from '@/app/breakpoints';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import {
  ChatLayoutContext,
  type ChatLayout,
  type OpenProjectDrawerOptions,
} from '@/layouts/chatLayoutContext';
import { useUiStore } from '@/layouts/uiStore';
import { ChatWorkspace } from './ChatSession';
import { ConversationList } from './ConversationList';
import { preloadSpaces, SpaceView } from './spaceLazy';

const ProjectDrawer = lazy(() =>
  import('@/features/projects/ProjectDrawer').then((m) => ({ default: m.ProjectDrawer })),
);
const DeleteProjectDialog = lazy(() =>
  import('@/features/projects/DeleteProjectDialog').then((m) => ({
    default: m.DeleteProjectDialog,
  })),
);

const MIN_WIDTH = 220;
const MAX_WIDTH = 360;
const MIN_CHAT_WIDTH = 480;
const KEYBOARD_STEP = 16;

function clampWidth(value: number, containerWidth?: number) {
  const max = containerWidth
    ? Math.max(MIN_WIDTH, Math.min(MAX_WIDTH, containerWidth - MIN_CHAT_WIDTH))
    : MAX_WIDTH;
  return Math.round(Math.min(max, Math.max(MIN_WIDTH, value)));
}

/** 对话页：会话列表 | 对话内容（内容区自行决定是否显示文件栏）。 */
export function ChatPage() {
  const navigate = useNavigate();
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const conversationsWidth = useUiStore((s) => s.chatPanels.conversations);
  const resizeChatPanel = useUiStore((s) => s.resizeChatPanel);
  const conversationsHidden = useUiStore((s) => s.conversationsHidden);
  const toggleConversations = useUiStore((s) => s.toggleConversations);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [projectDrawerMounted, setProjectDrawerMounted] = useState(false);
  const [projectDrawerOpen, setProjectDrawerOpen] = useState(false);
  const [projectDrawerId, setProjectDrawerId] = useState<string | undefined>();
  const [projectDrawerTab, setProjectDrawerTab] = useState<'config' | 'files'>('config');
  const [projectDrawerKey, setProjectDrawerKey] = useState(0);
  const projectOnCreatedRef = useRef<((project: Project) => void) | undefined>(undefined);
  const [deletingProject, setDeletingProject] = useState<Project | null>(null);
  const projectOnDeletedRef = useRef<((deletedSessions: boolean) => void) | undefined>(undefined);
  const { pathname } = useLocation();
  const isCollab = pathname === '/chat/spaces' || pathname.startsWith('/chat/spaces/');
  const [lastPath, setLastPath] = useState(pathname);
  const containerRef = useRef<HTMLDivElement>(null);
  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: !isLaptopUp && !drawerOpen,
    onSwipeRight: () => setDrawerOpen(true),
  });

  useEffect(() => {
    const timer = setTimeout(preloadSpaces, 600);
    return () => clearTimeout(timer);
  }, []);

  const openProjectDrawer = useCallback((options: OpenProjectDrawerOptions = {}) => {
    setProjectDrawerMounted(true);
    setProjectDrawerId(options.projectId);
    setProjectDrawerTab(options.initialTab ?? 'config');
    projectOnCreatedRef.current = options.onCreated;
    setProjectDrawerKey((k) => k + 1);
    setProjectDrawerOpen(true);
  }, []);

  const requestDeleteProject = useCallback(
    (project: Project, onDeleted?: (deletedSessions: boolean) => void) => {
      projectOnDeletedRef.current = onDeleted;
      setDeletingProject(project);
    },
    [],
  );

  const layout = useMemo<ChatLayout>(
    () => ({
      openConversations: !isLaptopUp
        ? () => setDrawerOpen(true)
        : conversationsHidden
          ? toggleConversations
          : undefined,
      openProjectDrawer,
      requestDeleteProject,
    }),
    [conversationsHidden, isLaptopUp, openProjectDrawer, requestDeleteProject, toggleConversations],
  );
  if (pathname !== lastPath) {
    setLastPath(pathname);
    setDrawerOpen(false);
  }

  const reduce = useShouldReduceMotion();
  const mainFade = useTempoTransition(motionTransition.fade);

  const content = (
    <motion.div
      key={isCollab ? 'team' : 'personal'}
      initial={reduce ? false : { opacity: 0 }}
      animate={{ opacity: 1 }}
      transition={reduce ? motionTransition.instant : mainFade}
      className="h-full min-h-0 w-full"
    >
      {isCollab ? (
        <Suspense
          fallback={
            <div className="flex h-full min-h-0 flex-1 flex-col gap-4 bg-background p-6">
              <Skeleton className="h-10 w-48 rounded-lg" />
              <Skeleton className="h-24 w-full max-w-2xl rounded-xl" />
              <Skeleton className="h-24 w-full max-w-xl rounded-xl" />
            </div>
          }
        >
          <SpaceView />
        </Suspense>
      ) : (
        <ChatWorkspace />
      )}
    </motion.div>
  );

  const projectOverlays = (
    <>
      {projectDrawerMounted && (
        <Suspense fallback={null}>
          <ProjectDrawer
            open={projectDrawerOpen}
            projectId={projectDrawerId}
            initialTab={projectDrawerTab}
            sessionKey={projectDrawerKey}
            onOpenChange={setProjectDrawerOpen}
            onCreated={(created) => projectOnCreatedRef.current?.(created)}
            onRequestDelete={(project) =>
              requestDeleteProject(project, (deletedSessions) => {
                if (deletedSessions && pathname.startsWith('/chat/')) {
                  void navigate('/chat');
                }
              })
            }
          />
        </Suspense>
      )}
      {deletingProject && (
        <Suspense fallback={null}>
          <DeleteProjectDialog
            project={deletingProject}
            onClose={() => setDeletingProject(null)}
            onDeleted={(_project, deletedSessions) => {
              projectOnDeletedRef.current?.(deletedSessions);
              projectOnDeletedRef.current = undefined;
            }}
          />
        </Suspense>
      )}
    </>
  );

  if (!isLaptopUp) {
    return (
      <ChatLayoutContext.Provider value={layout}>
        <div {...swipeHandlers} className="relative h-full min-h-0 touch-pan-y overflow-hidden">
          {content}
        </div>
        <Sheet side="left" open={drawerOpen} onOpenChange={setDrawerOpen}>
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
        {projectOverlays}
      </ChatLayoutContext.Provider>
    );
  }

  // 中间会话列表栏由 SideNav 右缘横跨中线的圆形按钮统一切换，不受左侧栏收起影响
  return (
    <ChatLayoutContext.Provider value={layout}>
      <div ref={containerRef} className="relative flex h-full min-h-0 w-full overflow-hidden">
        <DesktopConversationsDrawer
          hidden={conversationsHidden}
          storedWidth={conversationsWidth}
          containerRef={containerRef}
          onWidthCommit={(next) => resizeChatPanel('conversations', next)}
        />
        <div className="relative h-full min-h-0 min-w-0 flex-1 overflow-hidden contain-layout contain-style">
          {content}
        </div>
      </div>
      {projectOverlays}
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
  const [prevHidden, setPrevHidden] = useState(hidden);
  const [entering, setEntering] = useState(false);
  if (prevHidden !== hidden) {
    setPrevHidden(hidden);
    setEntering(!hidden && !reduce);
  }
  const enter = useTempoTransition(motionTransition.sheet);
  const leave = useTempoTransition(motionTransition.dismiss);
  const fade = useTempoTransition(motionTransition.fade);
  const instant = motionTransition.instant;

  const hiddenX = reduce ? 0 : '-100%';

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

  const floating = hidden || entering;

  return (
    <>
      {/* 滑入/滑出阶段浮层纯 GPU transform 平移，落地后单次并排停靠，无白边空洞也不触发主区逐帧重排 */}
      <div
        data-slot="conversations-panel"
        aria-hidden={hidden || undefined}
        inert={hidden || undefined}
        style={{ width: floating ? 0 : width }}
        className="relative h-full shrink-0"
      >
        <motion.div
          style={{ width }}
          initial={false}
          animate={{
            opacity: hidden && reduce ? 0 : 1,
            x: hidden ? hiddenX : 0,
          }}
          transition={dragging ? instant : reduce ? fade : hidden ? leave : enter}
          onAnimationComplete={() => {
            if (entering && !hidden) setEntering(false);
          }}
          className={
            hidden
              ? 'pointer-events-none absolute inset-y-0 left-0 z-20 h-full shadow-[var(--nw-drawer-shadow)]'
              : entering
                ? 'absolute inset-y-0 left-0 z-20 h-full shadow-[var(--nw-drawer-shadow)]'
                : 'relative z-20 h-full'
          }
        >
          <ConversationList />
        </motion.div>
      </div>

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
