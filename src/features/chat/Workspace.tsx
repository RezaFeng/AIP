import { FolderOpen, LoaderCircle, PanelRightClose, X } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

/** 预览引擎体积大，不进入首屏包；文件栏打开后空闲时预取，点击文件时无需再等待代码加载。 */
const loadPreview = () => import('./FilePreview');
const FilePreview = lazy(() => loadPreview().then((module) => ({ default: module.FilePreview })));

const FILES_TAB = 'files';

/**
 * 文件栏的标签页状态：“文件”标签显示文件树，每个预览的文件各占一个标签。
 * 关闭全部标签即收起文件栏；收起按钮只隐藏文件栏，保留已打开的标签。
 */
export function useWorkspaceTabs() {
  const [open, setOpen] = useState(false);
  const [previews, setPreviews] = useState<FileRef[]>([]);
  const [showFiles, setShowFiles] = useState(true);
  const [active, setActive] = useState(FILES_TAB);

  const openFiles = () => {
    setShowFiles(true);
    setActive(FILES_TAB);
    setOpen(true);
  };

  // 引用稳定：经对话操作 context 传给每个文件卡片
  const openPreview = useCallback((file: FileRef) => {
    setPreviews((tabs) =>
      tabs.some((t) => t.artifact_id === file.artifact_id) ? tabs : [...tabs, file],
    );
    setActive(file.artifact_id);
    setOpen(true);
  }, []);

  const close = (key: string) => {
    const keys = [...(showFiles ? [FILES_TAB] : []), ...previews.map((f) => f.artifact_id)];
    const rest = keys.filter((k) => k !== key);
    if (key === FILES_TAB) setShowFiles(false);
    else setPreviews((tabs) => tabs.filter((t) => t.artifact_id !== key));
    if (rest.length === 0) {
      setOpen(false);
      setShowFiles(true);
      setActive(FILES_TAB);
    } else if (key === active) {
      // 关闭当前标签时激活相邻的标签
      setActive(rest[Math.min(keys.indexOf(key), rest.length - 1)]);
    }
  };

  return {
    open,
    previews,
    showFiles,
    active,
    activeFileId: active === FILES_TAB ? undefined : active,
    setActive,
    openFiles,
    openPreview,
    close,
    collapse: () => setOpen(false),
  };
}

type WorkspaceTabs = ReturnType<typeof useWorkspaceTabs>;

interface Props {
  tabs: WorkspaceTabs;
  files: ReactNode;
  onDownload: (file: FileRef) => void;
}

export function Workspace({ tabs, files, onDownload }: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const items = [
    ...(tabs.showFiles
      ? [
          {
            key: FILES_TAB,
            label: '文件',
            icon: <FolderOpen className="size-4 text-[var(--nw-folder)]" />,
            content: files,
          },
        ]
      : []),
    ...tabs.previews.map((file) => ({
      key: file.artifact_id,
      label: file.filename,
      icon: <FileTypeIcon name={file.filename} />,
      content: (
        <Suspense
          fallback={
            <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
              <LoaderCircle className="size-6 animate-spin text-primary motion-reduce:animate-pulse" />
            </div>
          }
        >
          <FilePreview file={file} onDownload={onDownload} />
        </Suspense>
      ),
    })),
  ];

  const activeItem = items.find((item) => item.key === tabs.active) ?? items[0];

  return (
    <aside className="flex h-full flex-col border-l border-border bg-background">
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
                  'group flex h-8 max-w-[180px] shrink-0 items-center gap-1 rounded-md pr-1 pl-2.5 text-xs transition-colors',
                  isActive
                    ? 'bg-background font-medium text-foreground shadow-xs'
                    : 'text-muted-foreground hover:bg-accent/60 hover:text-foreground',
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
                  {item.icon}
                  <span className="truncate">{item.label}</span>
                </button>
                <button
                  type="button"
                  onClick={() => tabs.close(item.key)}
                  aria-label={`关闭 ${item.label}`}
                  className="cursor-pointer rounded-xs p-0.5 text-muted-foreground opacity-65 transition-opacity hover:bg-accent hover:text-foreground group-hover:opacity-100"
                >
                  <X className="size-3" />
                </button>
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
                aria-label="收起文件栏"
              />
            }
          >
            <PanelRightClose className="size-4" />
          </TooltipTrigger>
          <TooltipContent>收起文件栏</TooltipContent>
        </Tooltip>
      </header>

      <div className="min-h-0 flex-1">{activeItem?.content}</div>
    </aside>
  );
}
