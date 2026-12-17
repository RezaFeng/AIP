import { Bot, FolderOpen, LoaderCircle, RefreshCw, X } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { subagentStateTone, TONE_DOT_CLASS, type SubagentThreadView } from './subagentStatus';

/** 预览引擎体积大，不进入首屏包；工作区打开后空闲时预取，点击文件时无需再等待代码加载。 */
const loadPreview = () => import('./FilePreview');
const FilePreview = lazy(() => loadPreview().then((module) => ({ default: module.FilePreview })));

export type ChatWorkspaceSection = 'files' | 'subagents';

export const FILES_TAB = 'files';
export const SUBAGENTS_TAB = 'subagents';
const FILE_PREFIX = 'file:';
const SUBAGENT_PREFIX = 'subagent:';

export interface SubagentTabTarget {
  threadId: string;
  runId?: string;
  title: string;
}

type DynamicTab =
  | { kind: 'file'; key: string; file: FileRef }
  | { kind: 'subagent'; key: string; threadId: string; title: string };

function sectionOfTab(tab: DynamicTab): ChatWorkspaceSection {
  return tab.kind === 'subagent' ? 'subagents' : 'files';
}

function sectionOfKey(key: string): ChatWorkspaceSection {
  if (key === SUBAGENTS_TAB || key.startsWith(SUBAGENT_PREFIX)) return 'subagents';
  return 'files';
}

/**
 * 个人对话右侧独立工作区状态：
 * 「会话文件」与「协作成员」各自拥有独立的侧边栏与子标签记忆，
 * 由顶栏纯图标入口统一切换与收起。
 */
export function useWorkspaceTabs() {
  const [open, setOpen] = useState(false);
  const [section, setSection] = useState<ChatWorkspaceSection>('files');
  const [activeBySection, setActiveBySection] = useState<Record<ChatWorkspaceSection, string>>({
    files: FILES_TAB,
    subagents: SUBAGENTS_TAB,
  });
  const [dynamicTabs, setDynamicTabs] = useState<DynamicTab[]>([]);

  const active = activeBySection[section] ?? section;

  const setActive = useCallback((key: string) => {
    const targetSection = sectionOfKey(key);
    setSection(targetSection);
    setActiveBySection((prev) => ({ ...prev, [targetSection]: key }));
  }, []);

  const toggleSection = useCallback(
    (target: ChatWorkspaceSection) => {
      if (open && section === target) {
        setOpen(false);
        return;
      }
      setSection(target);
      setOpen(true);
    },
    [open, section],
  );

  const openFiles = useCallback(() => {
    setSection('files');
    setActiveBySection((prev) => ({ ...prev, files: FILES_TAB }));
    setOpen(true);
  }, []);

  const openSubagents = useCallback(() => {
    setSection('subagents');
    setActiveBySection((prev) => ({ ...prev, subagents: SUBAGENTS_TAB }));
    setOpen(true);
  }, []);

  const openPreview = useCallback((file: FileRef) => {
    const key = `${FILE_PREFIX}${file.artifact_id}`;
    setDynamicTabs((tabs) => {
      if (tabs.some((t) => t.key === key)) {
        return tabs.map((t) => (t.key === key && t.kind === 'file' ? { ...t, file } : t));
      }
      const sameNameIdx = tabs.findIndex(
        (t) =>
          t.kind === 'file' &&
          t.file.filename === file.filename &&
          !file.included_in_context &&
          !t.file.included_in_context,
      );
      if (sameNameIdx !== -1) {
        return tabs.map((t, idx) => (idx === sameNameIdx ? { kind: 'file', key, file } : t));
      }
      return [...tabs, { kind: 'file', key, file }];
    });
    setSection('files');
    setActiveBySection((prev) => ({ ...prev, files: key }));
    setOpen(true);
  }, []);

  const openSubagent = useCallback(({ threadId, title }: SubagentTabTarget) => {
    const key = `${SUBAGENT_PREFIX}${threadId}`;
    setDynamicTabs((tabs) =>
      tabs.some((t) => t.key === key)
        ? tabs.map((t) => (t.key === key && t.kind === 'subagent' ? { ...t, title } : t))
        : [...tabs, { kind: 'subagent', key, threadId, title }],
    );
    setSection('subagents');
    setActiveBySection((prev) => ({ ...prev, subagents: key }));
    setOpen(true);
  }, []);

  const close = useCallback((key: string) => {
    const targetSection = sectionOfKey(key);
    setDynamicTabs((tabs) => {
      const sectionTabs = tabs.filter((t) => sectionOfTab(t) === targetSection);
      const idxInSection = sectionTabs.findIndex((t) => t.key === key);
      if (idxInSection === -1) return tabs;
      const restAll = tabs.filter((t) => t.key !== key);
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
    dynamicTabs,
    active,
    activeFileId: active.startsWith(FILE_PREFIX) ? active.slice(FILE_PREFIX.length) : undefined,
    activeSubagentThreadId: active.startsWith(SUBAGENT_PREFIX)
      ? active.slice(SUBAGENT_PREFIX.length)
      : undefined,
    setActive,
    toggleSection,
    openFiles,
    openSubagents,
    openPreview,
    openSubagent,
    close,
    collapse,
  };
}

type WorkspaceTabs = ReturnType<typeof useWorkspaceTabs>;

interface Props {
  tabs: WorkspaceTabs;
  files: ReactNode;
  subagents: ReactNode;
  renderSubagent: (threadId: string, title: string) => ReactNode;
  fileCount: number;
  subagentCount: number;
  filesRefreshing?: boolean;
  onRefreshFiles?: () => void;
  subagentsRefreshing?: boolean;
  onRefreshSubagents?: () => void;
  subagentsByThreadId: ReadonlyMap<string, SubagentThreadView>;
  latestGeneratedByName?: ReadonlyMap<string, FileRef>;
  uploadIds?: ReadonlySet<string>;
  onDownload: (file: FileRef) => void;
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

/** 个人对话右侧独立 IM 抽屉：无动态子标签时展示简洁抽屉标题栏，有子标签时仅展示当前模块标签页。 */
export function Workspace({
  tabs,
  files,
  subagents,
  renderSubagent,
  fileCount,
  subagentCount,
  filesRefreshing,
  onRefreshFiles,
  subagentsRefreshing,
  onRefreshSubagents,
  subagentsByThreadId,
  latestGeneratedByName,
  uploadIds,
  onDownload,
}: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const rootItem: SidebarTabItem =
    tabs.section === 'subagents'
      ? {
          key: SUBAGENTS_TAB,
          label: '协作成员',
          count: subagentCount,
          icon: <Bot className="size-3.5 shrink-0" />,
          closable: false,
          content: subagents,
        }
      : {
          key: FILES_TAB,
          label: '会话文件',
          count: fileCount,
          icon: <FolderOpen className="size-3.5 shrink-0" />,
          closable: false,
          content: files,
        };

  const sectionDynamicItems: SidebarTabItem[] = tabs.dynamicTabs
    .filter((tab) => sectionOfTab(tab) === tabs.section)
    .map((tab) => {
      if (tab.kind === 'file') {
        const resolvedFile = !uploadIds?.has(tab.file.artifact_id)
          ? (latestGeneratedByName?.get(tab.file.filename) ?? tab.file)
          : tab.file;
        return {
          key: tab.key,
          label: resolvedFile.filename,
          icon: <FileTypeIcon name={resolvedFile.filename} size={14} />,
          closable: true,
          // 已打开的文件预览在主体容器中常驻保活，切换标签页时不卸载重解析
          content: null,
        };
      }
      const liveInfo = subagentsByThreadId.get(tab.threadId);
      const label = liveInfo?.display_name || liveInfo?.agent_name || tab.title;
      const tone = liveInfo
        ? subagentStateTone(liveInfo.latest_state, liveInfo.interrupt_kind)
        : 'muted';
      return {
        key: tab.key,
        label,
        icon: <Bot className="size-3.5 shrink-0 text-primary" />,
        dotClass: TONE_DOT_CLASS[tone],
        closable: true,
        content: renderSubagent(tab.threadId, label),
      };
    });

  const openFileTabs = tabs.dynamicTabs.filter((tab) => tab.kind === 'file');
  const visibleItems = [rootItem, ...sectionDynamicItems];
  const activeItem = visibleItems.find((item) => item.key === tabs.active) ?? rootItem;
  const activeIsOpenFileTab =
    tabs.section === 'files' && openFileTabs.some((tab) => tab.key === activeItem.key);
  const hasSubTabs = sectionDynamicItems.length > 0;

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

  return (
    <aside
      aria-label="对话工作区"
      data-chat-sidebar-section={tabs.section}
      className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden border-l border-border bg-background"
    >
      <header
        data-chat-sidebar-header
        className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-4"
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
                    title={item.label}
                    onClick={() => tabs.setActive(item.key)}
                    className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 px-2.5 py-1 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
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
                  </button>
                  {item.closable && (
                    <button
                      type="button"
                      onClick={() => tabs.close(item.key)}
                      aria-label={`关闭 ${item.label}`}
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

        <div className="flex shrink-0 items-center gap-1">
          {!hasSubTabs && tabs.section === 'files' && onRefreshFiles && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    onClick={onRefreshFiles}
                    aria-label="刷新文件"
                    className="text-muted-foreground hover:text-foreground"
                  />
                }
              >
                <RefreshCw
                  className={cn(
                    'size-3.5',
                    filesRefreshing && 'animate-spin motion-reduce:animate-none',
                  )}
                />
              </TooltipTrigger>
              <TooltipContent>刷新文件</TooltipContent>
            </Tooltip>
          )}
          {!hasSubTabs && tabs.section === 'subagents' && onRefreshSubagents && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    onClick={onRefreshSubagents}
                    aria-label="刷新协作成员"
                    className="text-muted-foreground hover:text-foreground"
                  />
                }
              >
                <RefreshCw
                  className={cn(
                    'size-3.5',
                    subagentsRefreshing && 'animate-spin motion-reduce:animate-none',
                  )}
                />
              </TooltipTrigger>
              <TooltipContent>刷新协作成员</TooltipContent>
            </Tooltip>
          )}
          {closeButton}
        </div>
      </header>

      <div className="relative min-h-0 flex-1 overflow-hidden">
        {openFileTabs.map((tab) => {
          const resolvedFile = !uploadIds?.has(tab.file.artifact_id)
            ? (latestGeneratedByName?.get(tab.file.filename) ?? tab.file)
            : tab.file;
          const isActive = tabs.section === 'files' && activeItem.key === tab.key;
          return (
            <div key={tab.key} className={cn('h-full min-h-0', !isActive && 'hidden')}>
              <Suspense
                fallback={
                  <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
                    <LoaderCircle className="size-6 animate-spin text-primary motion-reduce:animate-none" />
                  </div>
                }
              >
                <FilePreview
                  key={resolvedFile.artifact_id}
                  file={resolvedFile}
                  onDownload={onDownload}
                />
              </Suspense>
            </div>
          );
        })}
        {!activeIsOpenFileTab && activeItem.content}
      </div>
    </aside>
  );
}
