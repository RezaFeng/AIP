import { Bot, FolderOpen, LoaderCircle, RefreshCw, Timer, Upload, X } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';

const loadPreview = () => import('../FilePreview');
const FilePreview = lazy(() => loadPreview().then((m) => ({ default: m.FilePreview })));

export type SpaceRootTab = 'tasks' | 'files' | 'automations' | 'members' | 'settings';

const FILE_PREFIX = 'file:';
const TASK_PREFIX = 'task:';
const AUTO_PREFIX = 'automation:';

export type SpaceDynamicTab =
  | { kind: 'file'; key: string; file: FileRef }
  | { kind: 'task'; key: string; runId: string; title: string; tone: SubagentTone }
  | { kind: 'automation'; key: string; automationId: string; title: string; tone: SubagentTone };

function sectionOfTab(tab: SpaceDynamicTab): SpaceRootTab {
  if (tab.kind === 'task') return 'tasks';
  if (tab.kind === 'automation') return 'automations';
  return 'files';
}

function sectionOfKey(key: string): SpaceRootTab {
  if (key.startsWith(TASK_PREFIX)) return 'tasks';
  if (key.startsWith(AUTO_PREFIX)) return 'automations';
  if (key.startsWith(FILE_PREFIX)) return 'files';
  if (
    key === 'tasks' ||
    key === 'files' ||
    key === 'automations' ||
    key === 'members' ||
    key === 'settings'
  ) {
    return key;
  }
  return 'tasks';
}

/**
 * 协作群右侧独立抽屉状态：
 * 任务 / 文件 / 自动任务 / 成员 / 设置五个模块各自独立，
 * 由群顶栏 5 个纯图标入口统一切换与收起。
 */
export function useSpaceWorkspaceTabs() {
  const [open, setOpen] = useState(true);
  const [section, setSection] = useState<SpaceRootTab>('tasks');
  const [activeBySection, setActiveBySection] = useState<Record<SpaceRootTab, string>>({
    tasks: 'tasks',
    files: 'files',
    automations: 'automations',
    members: 'members',
    settings: 'settings',
  });
  const [dynamicTabs, setDynamicTabs] = useState<SpaceDynamicTab[]>([]);

  const active = activeBySection[section] ?? section;

  const setActive = useCallback((key: string) => {
    const targetSection = sectionOfKey(key);
    setSection(targetSection);
    setActiveBySection((prev) => ({ ...prev, [targetSection]: key }));
  }, []);

  const toggleSection = useCallback(
    (target: SpaceRootTab) => {
      if (open && section === target) {
        setOpen(false);
        return;
      }
      setSection(target);
      setOpen(true);
    },
    [open, section],
  );

  const openRoot = useCallback((target: SpaceRootTab) => {
    setSection(target);
    setActiveBySection((prev) => ({ ...prev, [target]: target }));
    setOpen(true);
  }, []);

  const openFilePreview = useCallback((file: FileRef) => {
    const key = `${FILE_PREFIX}${file.artifact_id}`;
    setDynamicTabs((prev) =>
      prev.some((t) => t.key === key) ? prev : [...prev, { kind: 'file', key, file }],
    );
    setSection('files');
    setActiveBySection((prev) => ({ ...prev, files: key }));
    setOpen(true);
  }, []);

  const openTaskTab = useCallback((runId: string, title: string, tone: SubagentTone) => {
    const key = `${TASK_PREFIX}${runId}`;
    setDynamicTabs((prev) =>
      prev.some((t) => t.key === key)
        ? prev.map((t) => (t.key === key && t.kind === 'task' ? { ...t, title, tone } : t))
        : [...prev, { kind: 'task', key, runId, title, tone }],
    );
    setSection('tasks');
    setActiveBySection((prev) => ({ ...prev, tasks: key }));
    setOpen(true);
  }, []);

  const openAutomationTab = useCallback(
    (automationId: string, title: string, tone: SubagentTone) => {
      const key = `${AUTO_PREFIX}${automationId}`;
      setDynamicTabs((prev) =>
        prev.some((t) => t.key === key)
          ? prev.map((t) => (t.key === key && t.kind === 'automation' ? { ...t, title, tone } : t))
          : [...prev, { kind: 'automation', key, automationId, title, tone }],
      );
      setSection('automations');
      setActiveBySection((prev) => ({ ...prev, automations: key }));
      setOpen(true);
    },
    [],
  );

  const closeTab = useCallback((key: string) => {
    const targetSection = sectionOfKey(key);
    setDynamicTabs((prev) => {
      const sectionTabs = prev.filter((t) => sectionOfTab(t) === targetSection);
      const idxInSection = sectionTabs.findIndex((t) => t.key === key);
      if (idxInSection === -1) return prev;
      const restAll = prev.filter((t) => t.key !== key);
      const restInSection = sectionTabs.filter((t) => t.key !== key);

      setActiveBySection((curr) => {
        if (curr[targetSection] !== key) return curr;
        const nextActive =
          restInSection.length > 0
            ? restInSection[Math.min(idxInSection, restInSection.length - 1)].key
            : targetSection;
        return { ...curr, [targetSection]: nextActive };
      });
      return restAll;
    });
  }, []);

  const collapse = useCallback(() => setOpen(false), []);

  return {
    open,
    section,
    active,
    dynamicTabs,
    setActive,
    toggleSection,
    openRoot,
    openFilePreview,
    openTaskTab,
    openAutomationTab,
    closeTab,
    collapse,
  };
}

export type SpaceWorkspaceTabs = ReturnType<typeof useSpaceWorkspaceTabs>;

interface Props {
  tabs: SpaceWorkspaceTabs;
  taskCount: number;
  taskTone: SubagentTone;
  fileCount: number;
  automationCount: number;
  automationTone: SubagentTone;
  humanCount: number;
  agentCount: number;
  tasksRefreshing?: boolean;
  onRefreshTasks?: () => void;
  filesUploading?: boolean;
  onUploadFiles?: () => void;
  resolveTaskTone?: (runId: string, fallback: SubagentTone) => SubagentTone;
  tasksPanel: ReactNode;
  filesPanel: ReactNode;
  automationsPanel: ReactNode;
  membersPanel: ReactNode;
  settingsPanel: ReactNode;
  renderTaskTab: (runId: string, title: string) => ReactNode;
  renderAutomationTab: (automationId: string, title: string) => ReactNode;
  onDownloadFile: (file: FileRef) => void;
}

interface SidebarTabItem {
  key: string;
  label: string;
  count?: number;
  icon: ReactNode;
  dotClass?: string;
  closable: boolean;
  content: ReactNode;
}

/** 协作群右侧独立 IM 抽屉：无动态子标签时展示简洁抽屉标题栏，有子标签时仅展示当前模块标签页。 */
export function SpaceWorkspace({
  tabs,
  taskCount,
  taskTone,
  fileCount,
  automationCount,
  automationTone,
  humanCount,
  agentCount,
  tasksRefreshing,
  onRefreshTasks,
  filesUploading,
  onUploadFiles,
  resolveTaskTone,
  tasksPanel,
  filesPanel,
  automationsPanel,
  membersPanel,
  settingsPanel,
  renderTaskTab,
  renderAutomationTab,
  onDownloadFile,
}: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const closeButton = (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={tabs.collapse}
            aria-label="关闭侧边栏"
            className="shrink-0 text-muted-foreground hover:text-foreground"
          />
        }
      >
        <X className="size-4" />
      </TooltipTrigger>
      <TooltipContent>关闭侧边栏</TooltipContent>
    </Tooltip>
  );

  if (tabs.section === 'members') {
    return (
      <div
        data-space-sidebar-section="members"
        className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background"
      >
        <div
          data-space-sidebar-header
          className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-3.5"
        >
          <div className="flex min-w-0 items-center gap-1.5">
            <span className="truncate text-sm font-semibold text-foreground">群成员</span>
            <Badge
              variant="outline"
              className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0.5 text-xs font-medium text-muted-foreground tabular-nums"
            >
              {humanCount}人
            </Badge>
            <Badge
              variant="outline"
              className="shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0.5 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums"
            >
              {agentCount} AI
            </Badge>
          </div>
          {closeButton}
        </div>
        <div className="relative min-h-0 flex-1 overflow-hidden">{membersPanel}</div>
      </div>
    );
  }

  if (tabs.section === 'settings') {
    return (
      <div
        data-space-sidebar-section="settings"
        className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background"
      >
        <div
          data-space-sidebar-header
          className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-3.5"
        >
          <span className="truncate text-sm font-semibold text-foreground">群设置</span>
          {closeButton}
        </div>
        <div className="relative min-h-0 flex-1 overflow-hidden">{settingsPanel}</div>
      </div>
    );
  }

  const rootItem: SidebarTabItem =
    tabs.section === 'tasks'
      ? {
          key: 'tasks',
          label: '群任务清单',
          count: taskCount,
          icon: <Bot className="size-3.5 shrink-0" />,
          dotClass:
            taskCount > 0 &&
            (taskTone === 'warning' || taskTone === 'running' || taskTone === 'error')
              ? TONE_DOT_CLASS[taskTone]
              : undefined,
          closable: false,
          content: tasksPanel,
        }
      : tabs.section === 'files'
        ? {
            key: 'files',
            label: '群文件',
            count: fileCount,
            icon: <FolderOpen className="size-3.5 shrink-0" />,
            closable: false,
            content: filesPanel,
          }
        : {
            key: 'automations',
            label: '自动任务',
            count: automationCount,
            icon: <Timer className="size-3.5 shrink-0" />,
            dotClass:
              automationCount > 0 &&
              (automationTone === 'warning' ||
                automationTone === 'running' ||
                automationTone === 'error')
                ? TONE_DOT_CLASS[automationTone]
                : undefined,
            closable: false,
            content: automationsPanel,
          };

  const sectionDynamicItems: SidebarTabItem[] = tabs.dynamicTabs
    .filter((tab) => sectionOfTab(tab) === tabs.section)
    .map((tab) => {
      if (tab.kind === 'file') {
        return {
          key: tab.key,
          label: tab.file.filename,
          icon: <FileTypeIcon name={tab.file.filename} size={14} />,
          closable: true,
          content: (
            <Suspense fallback={<PreviewLoading />}>
              <FilePreview
                key={tab.file.artifact_id}
                file={tab.file}
                onDownload={() => onDownloadFile(tab.file)}
              />
            </Suspense>
          ),
        };
      }
      if (tab.kind === 'task') {
        const liveTone = resolveTaskTone ? resolveTaskTone(tab.runId, tab.tone) : tab.tone;
        return {
          key: tab.key,
          label: tab.title,
          icon: <Bot className="size-3.5 shrink-0 text-primary" />,
          dotClass: TONE_DOT_CLASS[liveTone],
          closable: true,
          content: renderTaskTab(tab.runId, tab.title),
        };
      }
      return {
        key: tab.key,
        label: tab.title,
        icon: <Timer className="size-3.5 shrink-0 text-primary" />,
        dotClass: TONE_DOT_CLASS[tab.tone],
        closable: true,
        content: renderAutomationTab(tab.automationId, tab.title),
      };
    });

  const visibleItems = [rootItem, ...sectionDynamicItems];
  const activeItem = visibleItems.find((item) => item.key === tabs.active) ?? rootItem;
  const hasSubTabs = sectionDynamicItems.length > 0;

  return (
    <div
      data-space-sidebar-section={tabs.section}
      className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background"
    >
      <div
        data-space-sidebar-header
        className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-3.5"
      >
        {hasSubTabs ? (
          <div
            role="tablist"
            aria-label={rootItem.label}
            className="flex min-w-0 flex-1 items-center gap-1 overflow-x-auto"
          >
            {visibleItems.map((item) => {
              const selected = item.key === activeItem.key;
              return (
                <div
                  key={item.key}
                  className={cn(
                    'group flex h-8 max-w-44 shrink-0 items-center rounded-md border text-xs transition-colors',
                    selected
                      ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                      : 'border-transparent text-muted-foreground hover:bg-muted/70 hover:text-foreground',
                  )}
                >
                  <button
                    type="button"
                    role="tab"
                    aria-selected={selected}
                    onClick={() => tabs.setActive(item.key)}
                    className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 px-2.5 py-1 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    {item.dotClass && (
                      <span className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)} />
                    )}
                    {item.icon}
                    <span className="truncate font-medium">{item.label}</span>
                    {item.count !== undefined && item.count > 0 && (
                      <span className="shrink-0 text-[11px] opacity-80 tabular-nums">
                        {item.count}
                      </span>
                    )}
                  </button>
                  {item.closable && (
                    <button
                      type="button"
                      aria-label={`关闭 ${item.label}`}
                      onClick={() => tabs.closeTab(item.key)}
                      className="mr-1 inline-flex size-5 shrink-0 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-background/80 hover:text-foreground"
                    >
                      <X className="size-3" />
                    </button>
                  )}
                </div>
              );
            })}
          </div>
        ) : (
          <div className="flex min-w-0 items-center gap-2">
            <span className="truncate text-sm font-semibold text-foreground">{rootItem.label}</span>
            {rootItem.count !== undefined && (
              <Badge
                variant="outline"
                className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0.5 text-xs font-medium text-muted-foreground tabular-nums"
              >
                {rootItem.count}
              </Badge>
            )}
          </div>
        )}

        <div className="flex shrink-0 items-center gap-1.5">
          {!hasSubTabs && tabs.section === 'tasks' && onRefreshTasks && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    onClick={onRefreshTasks}
                    aria-label="刷新任务"
                    className="text-muted-foreground hover:text-foreground"
                  />
                }
              >
                <RefreshCw
                  className={cn(
                    'size-3.5',
                    tasksRefreshing && 'animate-spin motion-reduce:animate-none',
                  )}
                />
              </TooltipTrigger>
              <TooltipContent>刷新任务</TooltipContent>
            </Tooltip>
          )}
          {!hasSubTabs && tabs.section === 'files' && onUploadFiles && (
            <Button
              type="button"
              variant="outline"
              size="xs"
              loading={filesUploading}
              onClick={onUploadFiles}
              className="h-7 gap-1.5 rounded-lg border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/70 px-2.5 text-xs font-medium text-[var(--nw-type-accent)] shadow-none hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
            >
              <Upload className="size-3.5" />
              上传
            </Button>
          )}
          {closeButton}
        </div>
      </div>

      <div className="relative min-h-0 flex-1 overflow-hidden">{activeItem.content}</div>
    </div>
  );
}

function PreviewLoading() {
  return (
    <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
      <LoaderCircle className="size-4 animate-spin text-primary motion-reduce:animate-none" />
      <span>正在加载文件预览…</span>
    </div>
  );
}
