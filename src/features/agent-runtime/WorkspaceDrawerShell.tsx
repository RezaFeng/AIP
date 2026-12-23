import {
  transition as motionTransition,
  ReducedMotionConfig,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { X } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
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
  type ReactNode,
  type RefObject,
} from 'react';
import type { FileRef } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import { cn } from '@/lib/utils';
import { TONE_DOT_CLASS, type SubagentTone } from './subagentStatus';

const FilePreview = lazy(() =>
  import('./FilePreview').then((module) => ({ default: module.FilePreview })),
);

const MAX_HIDDEN_PREVIEW_TABS = 3;

export interface DrawerTabItem {
  key: string;
  label: string;
  count?: number;
  icon: ReactNode;
  dotClass?: string;
  closable: boolean;
}

/** 顶栏纯图标抽屉切换按钮，供个人对话与协作群顶部栏共用。 */
export function HeaderIconButton({
  icon,
  ariaLabel,
  tooltip,
  active,
  tone,
  onClick,
}: {
  icon: ReactNode;
  ariaLabel: string;
  tooltip: string;
  active: boolean;
  tone?: SubagentTone;
  onClick: () => void;
}) {
  const showDot = tone === 'warning' || tone === 'running' || tone === 'error';

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label={ariaLabel}
            aria-pressed={active}
            onClick={onClick}
            className={cn(
              'relative size-8 rounded-lg shadow-none',
              active
                ? 'border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]'
                : 'text-muted-foreground hover:bg-muted hover:text-foreground',
            )}
          />
        }
      >
        {icon}
        {showDot && tone && (
          <span
            aria-hidden="true"
            className={cn(
              'absolute top-1 right-1 size-1.5 rounded-full',
              TONE_DOT_CLASS[tone],
              (tone === 'running' || tone === 'warning') &&
                'animate-pulse motion-reduce:animate-none',
            )}
          />
        )}
      </TooltipTrigger>
      <TooltipContent>{tooltip}</TooltipContent>
    </Tooltip>
  );
}

/** 右侧抽屉统一头部：有动态子标签时展示可关闭标签 strip，无子标签时展示简洁标题与计数徽章。 */
export function WorkspaceDrawerHeader({
  rootLabel,
  rootCount,
  items,
  activeKey,
  onSelect,
  onCloseTab,
  onCollapse,
  extra,
  dataAttr,
}: {
  rootLabel: string;
  rootCount?: number;
  items: DrawerTabItem[];
  activeKey: string;
  onSelect: (key: string) => void;
  onCloseTab: (key: string) => void;
  onCollapse: () => void;
  extra?: ReactNode;
  dataAttr?: 'chat' | 'space';
}) {
  const hasSubTabs = items.length > 1;
  const headerAttr =
    dataAttr === 'space' ? { 'data-space-sidebar-header': '' } : { 'data-chat-sidebar-header': '' };

  return (
    <header
      {...headerAttr}
      className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-4"
    >
      {hasSubTabs ? (
        <Tabs
          value={activeKey}
          onValueChange={(next) => onSelect(String(next))}
          className="min-w-0 flex-1"
        >
          <TabsList
            aria-label={rootLabel}
            className="w-full min-w-0 justify-start gap-1 overflow-x-auto bg-transparent p-0 group-data-[orientation=horizontal]/tabs:h-auto"
          >
            {items.map((item) => {
              const trigger = (
                <TabsTrigger
                  key={item.closable ? undefined : item.key}
                  value={item.key}
                  title={item.label}
                  className={cn(
                    'h-8 max-w-44 flex-none shrink-0 gap-1.5 rounded-md border border-transparent px-2.5 py-1 text-xs font-medium text-muted-foreground hover:bg-muted/70 hover:text-foreground group-data-[variant=default]/tabs-list:data-active:shadow-none data-active:border-[var(--nw-primary-border)] data-active:bg-[var(--nw-primary-subtle)] data-active:text-[var(--nw-type-accent)]',
                    item.closable && 'w-full pr-6',
                  )}
                >
                  {item.dotClass && (
                    <span
                      aria-hidden="true"
                      className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)}
                    />
                  )}
                  {item.icon}
                  <span className="truncate font-medium">{item.label}</span>
                  {item.count !== undefined && item.count > 0 && (
                    <span className="shrink-0 text-xs opacity-80 tabular-nums">{item.count}</span>
                  )}
                </TabsTrigger>
              );

              if (!item.closable) return trigger;

              return (
                <div
                  key={item.key}
                  className="group relative inline-flex max-w-44 shrink-0 items-center"
                >
                  {trigger}
                  <button
                    type="button"
                    onClick={() => onCloseTab(item.key)}
                    aria-label={`关闭 ${item.label}`}
                    className="absolute right-1 z-10 inline-flex size-5 shrink-0 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-background/80 hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                  >
                    <X className="size-3" />
                  </button>
                </div>
              );
            })}
          </TabsList>
        </Tabs>
      ) : (
        <div className="flex min-w-0 items-center gap-2">
          <span className="truncate text-sm font-semibold text-foreground">{rootLabel}</span>
          {rootCount !== undefined && (
            <Badge
              variant="outline"
              className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0.5 text-xs font-medium text-muted-foreground tabular-nums"
            >
              {rootCount}
            </Badge>
          )}
        </div>
      )}

      <div className="flex shrink-0 items-center gap-1">
        {extra}
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                onClick={onCollapse}
                aria-label="关闭侧边栏"
                className="shrink-0 text-muted-foreground hover:text-foreground"
              />
            }
          >
            <X className="size-4" />
          </TooltipTrigger>
          <TooltipContent>关闭侧边栏</TooltipContent>
        </Tooltip>
      </div>
    </header>
  );
}

/** 带 LRU 保活上限（最多同时保留 3 个隐藏预览实例）的懒加载文件预览面板容器。 */
export function WorkspacePreviewPane({
  tabs,
  activeKey,
  showFiles,
  fallback,
  onDownload,
}: {
  tabs: Array<{ key: string; file: FileRef }>;
  activeKey: string;
  showFiles: boolean;
  fallback: ReactNode;
  onDownload: (file: FileRef) => void;
}) {
  const [recentKeys, setRecentKeys] = useState<string[]>([]);
  const activeIsFile = showFiles && tabs.some((t) => t.key === activeKey);

  if (activeIsFile && recentKeys[0] !== activeKey) {
    setRecentKeys((prev) =>
      [activeKey, ...prev.filter((k) => k !== activeKey)].slice(0, MAX_HIDDEN_PREVIEW_TABS + 1),
    );
  }

  const mountedSet = useMemo(() => {
    const keep = new Set(recentKeys);
    if (activeIsFile) keep.add(activeKey);
    return keep;
  }, [activeIsFile, activeKey, recentKeys]);

  return (
    <>
      {tabs.map((tab) => {
        if (!mountedSet.has(tab.key)) return null;
        const isActive = showFiles && tab.key === activeKey;
        return (
          <div key={tab.key} className={cn('h-full min-h-0', !isActive && 'hidden')}>
            <Suspense fallback={fallback}>
              <FilePreview
                key={tab.file.artifact_id}
                file={tab.file}
                onDownload={() => onDownload(tab.file)}
              />
            </Suspense>
          </div>
        );
      })}
    </>
  );
}

const MIN_DRAWER_WIDTH = 360;
const MIN_MAIN_WIDTH = 480;
const MAX_DRAWER_WIDTH = 860;
const KEYBOARD_STEP = 24;

function clampDrawerWidth(value: number, containerWidth?: number): number {
  const maxByContainer = containerWidth
    ? Math.max(MIN_DRAWER_WIDTH, containerWidth - MIN_MAIN_WIDTH)
    : MAX_DRAWER_WIDTH;
  const max = Math.min(MAX_DRAWER_WIDTH, maxByContainer);
  return Math.round(Math.min(max, Math.max(MIN_DRAWER_WIDTH, value)));
}

interface DesktopWorkspaceDrawerProps {
  open: boolean;
  storedWidth: number;
  containerRef: RefObject<HTMLDivElement | null>;
  panelId: string;
  onWidthCommit: (width: number) => void;
  renderDrawer: () => ReactNode;
}

function DesktopWorkspaceDrawer(props: DesktopWorkspaceDrawerProps) {
  return (
    <ReducedMotionConfig remount>
      <DesktopWorkspaceDrawerInner {...props} />
    </ReducedMotionConfig>
  );
}

/**
 * 桌面端右侧工作区滑出抽屉：与左侧对话列表抽屉保持一致的滑出/收回动效；
 * 外层平滑裁剪宽度，内层保持固定宽度平移，避免动画期间抽屉内文本反复折行重排。
 */
function DesktopWorkspaceDrawerInner({
  open,
  storedWidth,
  containerRef,
  panelId,
  onWidthCommit,
  renderDrawer,
}: DesktopWorkspaceDrawerProps) {
  const [width, setWidth] = useState(() => clampDrawerWidth(storedWidth));
  const [prevStoredWidth, setPrevStoredWidth] = useState(storedWidth);
  if (prevStoredWidth !== storedWidth) {
    setPrevStoredWidth(storedWidth);
    setWidth(clampDrawerWidth(storedWidth));
  }
  const [dragging, setDragging] = useState(false);
  const dragStateRef = useRef<{ startX: number; startWidth: number } | null>(null);
  const latestWidthRef = useRef(width);

  const reduce = useShouldReduceMotion();
  const [prevOpen, setPrevOpen] = useState(open);
  const [entering, setEntering] = useState(false);
  if (prevOpen !== open) {
    setPrevOpen(open);
    setEntering(open && !reduce);
  }
  const enter = useTempoTransition(motionTransition.sheet);
  const leave = useTempoTransition(motionTransition.dismiss);
  const fade = useTempoTransition(motionTransition.fade);
  const instant = motionTransition.instant;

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
    const next = clampDrawerWidth(
      state.startWidth - (event.clientX - state.startX),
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
    const delta = event.key === 'ArrowLeft' ? KEYBOARD_STEP : -KEYBOARD_STEP;
    const next = clampDrawerWidth(width + delta, containerRef.current?.clientWidth);
    latestWidthRef.current = next;
    setWidth(next);
    onWidthCommit(next);
  };

  const hiddenX = reduce ? 0 : '100%';

  return (
    <AnimatePresence mode="popLayout" initial={false}>
      {open && (
        <motion.div
          key={panelId}
          data-slot="workspace-drawer-panel"
          style={{ width }}
          initial={{ opacity: reduce ? 0 : 1, x: hiddenX }}
          animate={{ opacity: 1, x: 0 }}
          exit={{
            opacity: reduce ? 0 : 1,
            x: hiddenX,
            transition: dragging ? instant : reduce ? fade : leave,
          }}
          transition={dragging ? instant : reduce ? fade : enter}
          onAnimationComplete={() => {
            if (entering && open) setEntering(false);
          }}
          className={cn(
            'z-20 flex h-full shrink-0 overflow-hidden border-l border-border bg-background',
            entering ? 'absolute inset-y-0 right-0 shadow-[var(--nw-drawer-shadow)]' : 'relative',
          )}
        >
          <div
            role="separator"
            aria-orientation="vertical"
            aria-label="调整工作区宽度"
            aria-valuemin={MIN_DRAWER_WIDTH}
            aria-valuemax={MAX_DRAWER_WIDTH}
            aria-valuenow={width}
            tabIndex={0}
            data-dragging={dragging || undefined}
            onPointerDown={handlePointerDown}
            onPointerMove={handlePointerMove}
            onPointerUp={finishDrag}
            onPointerCancel={finishDrag}
            onKeyDown={handleKeyDown}
            className="absolute inset-y-0 left-0 z-20 w-2 -translate-x-1/2 cursor-col-resize outline-none select-none after:pointer-events-none after:absolute after:inset-y-0 after:left-1 after:w-px after:bg-transparent after:transition-colors hover:after:bg-[var(--nw-primary-border)] focus-visible:after:bg-primary data-[dragging=true]:after:bg-primary"
          />
          <div className="h-full w-full overflow-hidden">{renderDrawer()}</div>
        </motion.div>
      )}
    </AnimatePresence>
  );
}

/** 桌面端可拖拽滑出双栏 + 平板/窄屏右侧 Sheet 抽屉外壳，供个人对话与协作群共用。 */
export function WorkspaceSplitLayout({
  open,
  onCollapse,
  onExpand,
  width,
  onWidthCommit,
  panelId,
  sheetTitle,
  sheetDescription,
  main,
  renderDrawer,
}: {
  open: boolean;
  onCollapse: () => void;
  onExpand?: () => void;
  width: number;
  onWidthCommit: (width: number) => void;
  panelId: string;
  sheetTitle: string;
  sheetDescription: string;
  main: ReactNode;
  renderDrawer: () => ReactNode;
}) {
  const isDesktop = useMinWidth(breakpoints.desktop);
  const isTablet = useMinWidth(breakpoints.tablet);
  const containerRef = useRef<HTMLDivElement>(null);
  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: !open && Boolean(onExpand),
    onSwipeLeft: onExpand,
  });

  if (isDesktop) {
    return (
      <div ref={containerRef} className="relative flex h-full min-h-0 w-full overflow-hidden">
        <div className="relative h-full min-h-0 min-w-0 flex-1 overflow-hidden contain-layout contain-style">
          {main}
        </div>
        <DesktopWorkspaceDrawer
          open={open}
          storedWidth={width}
          containerRef={containerRef}
          panelId={panelId}
          onWidthCommit={onWidthCommit}
          renderDrawer={renderDrawer}
        />
      </div>
    );
  }

  return (
    <>
      <div {...swipeHandlers} className="h-full min-h-0 w-full touch-pan-y">
        {main}
      </div>
      <Sheet side="right" open={open} onOpenChange={(next) => !next && onCollapse()}>
        <SheetContent
          side="right"
          showCloseButton={false}
          className={
            isTablet
              ? 'w-full gap-0 p-0 sm:max-w-[min(720px,92vw)]'
              : 'w-full max-w-full gap-0 p-0 sm:max-w-full'
          }
        >
          <SheetTitle className="sr-only">{sheetTitle}</SheetTitle>
          <SheetDescription className="sr-only">{sheetDescription}</SheetDescription>
          {renderDrawer()}
        </SheetContent>
      </Sheet>
    </>
  );
}

/** 通用模块化抽屉标签状态管理 hook（支持动态子标签与分区记忆）。 */
export function useSectionDynamicTabs<TSection extends string, TTab extends { key: string }>(
  sections: readonly TSection[],
  defaultSection: TSection,
  sectionOfTab: (tab: TTab) => TSection,
  sectionOfKey: (key: string) => TSection,
) {
  const [open, setOpen] = useState(false);
  const [section, setSection] = useState<TSection>(defaultSection);
  const [activeBySection, setActiveBySection] = useState<Record<TSection, string>>(() => {
    const init = {} as Record<TSection, string>;
    for (const s of sections) init[s] = s;
    return init;
  });
  const [dynamicTabs, setDynamicTabs] = useState<TTab[]>([]);

  const sectionRef = useRef(sectionOfTab);
  const keyRef = useRef(sectionOfKey);
  useEffect(() => {
    sectionRef.current = sectionOfTab;
    keyRef.current = sectionOfKey;
  });

  const active = activeBySection[section] ?? section;

  const setActive = useCallback((key: string) => {
    const targetSection = keyRef.current(key);
    setSection(targetSection);
    setActiveBySection((prev) => ({ ...prev, [targetSection]: key }));
  }, []);

  const toggleSection = useCallback(
    (target: TSection) => {
      if (open && section === target) {
        setOpen(false);
        return;
      }
      setSection(target);
      setOpen(true);
    },
    [open, section],
  );

  const openRoot = useCallback((target: TSection) => {
    setSection(target);
    setActiveBySection((prev) => ({ ...prev, [target]: target }));
    setOpen(true);
  }, []);

  const openTab = useCallback((tab: TTab, updater?: (prev: TTab[]) => TTab[]) => {
    const targetSection = sectionRef.current(tab);
    setDynamicTabs((prev) =>
      updater ? updater(prev) : prev.some((t) => t.key === tab.key) ? prev : [...prev, tab],
    );
    setSection(targetSection);
    setActiveBySection((prev) => ({ ...prev, [targetSection]: tab.key }));
    setOpen(true);
  }, []);

  const closeTab = useCallback((key: string) => {
    const targetSection = keyRef.current(key);
    setDynamicTabs((prev) => {
      const sectionTabs = prev.filter((t) => sectionRef.current(t) === targetSection);
      const idx = sectionTabs.findIndex((t) => t.key === key);
      if (idx === -1) return prev;
      const restAll = prev.filter((t) => t.key !== key);
      const restInSection = sectionTabs.filter((t) => t.key !== key);
      setActiveBySection((curr) => {
        if (curr[targetSection] !== key) return curr;
        const nextActive =
          restInSection.length > 0
            ? restInSection[Math.min(idx, restInSection.length - 1)].key
            : targetSection;
        return { ...curr, [targetSection]: nextActive };
      });
      return restAll;
    });
  }, []);

  const collapse = useCallback(() => setOpen(false), []);
  const expand = useCallback(() => setOpen(true), []);

  return useMemo(
    () => ({
      open,
      section,
      active,
      dynamicTabs,
      setActive,
      toggleSection,
      openRoot,
      openTab,
      closeTab,
      collapse,
      expand,
    }),
    [
      open,
      section,
      active,
      dynamicTabs,
      setActive,
      toggleSection,
      openRoot,
      openTab,
      closeTab,
      collapse,
      expand,
    ],
  );
}
