import { Bot, FolderOpen, LoaderCircle, PanelRightClose, X } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { subagentStateTone, TONE_DOT_CLASS, type SubagentThreadView } from './subagentStatus';

/** 预览引擎体积大，不进入首屏包；工作区打开后空闲时预取，点击文件时无需再等待代码加载。 */
const loadPreview = () => import('./FilePreview');
const FilePreview = lazy(() => loadPreview().then((module) => ({ default: module.FilePreview })));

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

/**
 * 右侧对话工作区的标签页状态：固定提供“协作成员”（存在成员时）与“文件”根标签，
 * 每个预览的文件与每个协作成员各占一个独立可关闭标签页；收起按钮隐藏工作区并保留已打开的标签。
 */
export function useWorkspaceTabs() {
  const [open, setOpen] = useState(false);
  const [showSubagents, setShowSubagents] = useState(false);
  const [dynamicTabs, setDynamicTabs] = useState<DynamicTab[]>([]);
  const [active, setActive] = useState<string>(FILES_TAB);

  const openFiles = useCallback(() => {
    setActive(FILES_TAB);
    setOpen(true);
  }, []);

  const openSubagents = useCallback(() => {
    setShowSubagents(true);
    setActive(SUBAGENTS_TAB);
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
    setActive(key);
    setOpen(true);
  }, []);

  const openSubagent = useCallback(({ threadId, title }: SubagentTabTarget) => {
    const key = `${SUBAGENT_PREFIX}${threadId}`;
    setShowSubagents(true);
    setDynamicTabs((tabs) =>
      tabs.some((t) => t.key === key)
        ? tabs.map((t) => (t.key === key && t.kind === 'subagent' ? { ...t, title } : t))
        : [...tabs, { kind: 'subagent', key, threadId, title }],
    );
    setActive(key);
    setOpen(true);
  }, []);

  const close = useCallback(
    (key: string) => {
      const idx = dynamicTabs.findIndex((t) => t.key === key);
      if (idx === -1) return;
      const rest = dynamicTabs.filter((t) => t.key !== key);
      setDynamicTabs(rest);

      if (key === active) {
        if (rest.length > 0) {
          setActive(rest[Math.min(idx, rest.length - 1)].key);
        } else {
          setActive(key.startsWith(SUBAGENT_PREFIX) ? SUBAGENTS_TAB : FILES_TAB);
        }
      }
    },
    [active, dynamicTabs],
  );

  const collapse = useCallback(() => setOpen(false), []);

  return {
    open,
    showSubagents,
    dynamicTabs,
    active,
    activeFileId: active.startsWith(FILE_PREFIX) ? active.slice(FILE_PREFIX.length) : undefined,
    activeSubagentThreadId: active.startsWith(SUBAGENT_PREFIX)
      ? active.slice(SUBAGENT_PREFIX.length)
      : undefined,
    setActive,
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
  subagentsByThreadId: ReadonlyMap<string, SubagentThreadView>;
  latestGeneratedByName?: ReadonlyMap<string, FileRef>;
  uploadIds?: ReadonlySet<string>;
  onDownload: (file: FileRef) => void;
}

export function Workspace({
  tabs,
  files,
  subagents,
  renderSubagent,
  fileCount,
  subagentCount,
  subagentsByThreadId,
  latestGeneratedByName,
  uploadIds,
  onDownload,
}: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const showSubagentsTab = tabs.showSubagents || subagentCount > 0;

  const items: Array<{
    key: string;
    label: string;
    badge?: number;
    icon: ReactNode;
    dotClass?: string;
    closable: boolean;
    content: ReactNode;
  }> = [
    ...(showSubagentsTab
      ? [
          {
            key: SUBAGENTS_TAB,
            label: '协作成员',
            badge: subagentCount > 0 ? subagentCount : undefined,
            icon: <Bot className="size-4 shrink-0 text-primary" />,
            closable: false,
            content: subagents,
          },
        ]
      : []),
    {
      key: FILES_TAB,
      label: '文件',
      badge: fileCount > 0 ? fileCount : undefined,
      icon: <FolderOpen className="size-4 shrink-0 text-[var(--nw-folder)]" />,
      closable: false,
      content: files,
    },
    ...tabs.dynamicTabs.map((tab) => {
      if (tab.kind === 'file') {
        const resolvedFile = !uploadIds?.has(tab.file.artifact_id)
          ? (latestGeneratedByName?.get(tab.file.filename) ?? tab.file)
          : tab.file;
        return {
          key: tab.key,
          label: resolvedFile.filename,
          icon: <FileTypeIcon name={resolvedFile.filename} />,
          closable: true,
          content: (
            <Suspense
              fallback={
                <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
                  <LoaderCircle className="size-6 animate-spin text-primary motion-reduce:animate-pulse" />
                </div>
              }
            >
              <FilePreview
                key={resolvedFile.artifact_id}
                file={resolvedFile}
                onDownload={onDownload}
              />
            </Suspense>
          ),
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
    }),
  ];

  const activeItem = items.find((item) => item.key === tabs.active) ?? items[0];

  return (
    <aside
      aria-label="对话工作区"
      className="relative flex h-full min-h-0 flex-col overflow-hidden border-l border-border bg-background"
    >
      <header className="flex h-11 shrink-0 items-center gap-1 border-b border-border bg-[var(--nw-surface-muted)] px-2">
        <div
          role="tablist"
          aria-label="工作区标签页"
          className="flex min-w-0 flex-1 items-center gap-1 overflow-x-auto"
        >
          {items.map((item) => {
            const isActive = item.key === activeItem?.key;
            return (
              <div
                key={item.key}
                className={cn(
                  'group flex h-8 max-w-[196px] shrink-0 items-center gap-1 rounded-md pl-2.5 text-xs transition-colors',
                  item.closable ? 'pr-1' : 'pr-2.5',
                  isActive
                    ? 'border border-border bg-background font-medium text-foreground shadow-xs'
                    : 'border border-transparent text-muted-foreground hover:bg-accent/60 hover:text-foreground',
                )}
              >
                <button
                  type="button"
                  role="tab"
                  aria-selected={isActive}
                  title={item.label}
                  onClick={() => tabs.setActive(item.key)}
                  className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 outline-none"
                >
                  {item.dotClass && (
                    <span
                      aria-hidden="true"
                      className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)}
                    />
                  )}
                  {item.icon}
                  <span className="truncate">{item.label}</span>
                  {item.badge !== undefined && (
                    <span
                      className={cn(
                        'shrink-0 rounded-full px-1.5 py-0.5 text-[10px] leading-none font-medium tabular-nums',
                        isActive
                          ? 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                          : 'bg-muted text-muted-foreground',
                      )}
                    >
                      {item.badge}
                    </span>
                  )}
                </button>
                {item.closable && (
                  <button
                    type="button"
                    onClick={() => tabs.close(item.key)}
                    aria-label={`关闭 ${item.label}`}
                    className="cursor-pointer rounded-xs p-0.5 text-muted-foreground opacity-65 transition-opacity hover:bg-accent hover:text-foreground group-hover:opacity-100"
                  >
                    <X className="size-3" />
                  </button>
                )}
              </div>
            );
          })}
        </div>

        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                onClick={tabs.collapse}
                aria-label="收起工作区"
              />
            }
          >
            <PanelRightClose className="size-4" />
          </TooltipTrigger>
          <TooltipContent>收起工作区</TooltipContent>
        </Tooltip>
      </header>

      <div className="relative min-h-0 flex-1 overflow-hidden">{activeItem?.content}</div>
    </aside>
  );
}
