import {
  transition as motionTransition,
  toCssTiming,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import {
  lazy,
  Suspense,
  useCallback,
  useEffect,
  useLayoutEffect,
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
  const mainContentRef = useRef<HTMLDivElement>(null);
  const prevCollabRef = useRef(isCollab);

  useLayoutEffect(() => {
    const changed = prevCollabRef.current !== isCollab;
    prevCollabRef.current = isCollab;
    if (!changed || reduce) return;
    const el = mainContentRef.current;
    if (!el || typeof el.animate !== 'function') return;
    const anim = el.animate([{ opacity: 0 }, { opacity: 1 }], toCssTiming(mainFade));
    return () => anim.cancel();
  }, [isCollab, mainFade, reduce]);

  const content = (
    <div ref={mainContentRef} className="h-full min-h-0 w-full">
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
    </div>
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

/**
 * 桌面端左侧对话列表抽屉：采用 Animate UI Sidebar.Gap 同源的原生 CSS width 推拉过渡，
 * 内层固定宽度避免挤压折行，零 JS 逐帧动画开销且保持文字原生清晰。
 */
function DesktopConversationsDrawer({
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
  const timing = toCssTiming(useTempoTransition(motionTransition.collapse));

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
      <div
        data-slot="conversations-panel"
        aria-hidden={hidden || undefined}
        inert={hidden || undefined}
        style={{
          width: hidden ? 0 : width,
          transitionProperty: dragging || reduce ? 'none' : 'width',
          transitionDuration: dragging || reduce ? '0ms' : `${timing.duration}ms`,
          transitionTimingFunction: timing.easing,
        }}
        className="relative h-full shrink-0 overflow-hidden"
      >
        <div style={{ width }} className="h-full shrink-0">
          <ConversationList />
        </div>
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
