import { ChevronDown, Download, Eye, FolderClosed, FolderOpen, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import type { FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';

interface Props {
  title: string;
  uploads: FileRef[];
  generated: FileRef[];
  selectedId?: string;
  refreshing: boolean;
  onRefresh: () => void;
  onPreview: (file: FileRef) => void;
  onDownload: (file: FileRef) => void;
}

/** 文件栏“文件”标签页：用户上传的附件与 AI 生成的交付物。单击在新标签中预览，右键可下载。 */
export function SessionFiles(props: Props) {
  const { title, uploads, generated, selectedId, refreshing, onRefresh, onPreview, onDownload } =
    props;
  const groups = [
    { key: 'generated', title: 'AI生成的', files: generated },
    { key: 'uploads', title: '我上传的', files: uploads },
  ].filter((group) => group.files.length > 0);
  const [expanded, setExpanded] = useState<Record<string, boolean>>({
    generated: true,
    uploads: true,
  });
  const count = new Set([...uploads, ...generated].map((f) => f.artifact_id)).size;

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex items-center gap-2 border-b border-border px-3 py-2">
        <span
          className="min-w-0 flex-1 truncate text-xs text-muted-foreground"
          title={`工作区 / ${title}`}
        >
          工作区 / {title}
        </span>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                loading={refreshing}
                onClick={onRefresh}
                aria-label="刷新文件"
              />
            }
          >
            {!refreshing && <RefreshCw className="size-3.5" />}
          </TooltipTrigger>
          <TooltipContent>刷新</TooltipContent>
        </Tooltip>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-2">
        {count ? (
          <div className="flex flex-col gap-1">
            {groups.map((group) => {
              const isOpen = expanded[group.key] ?? true;
              const FolderIcon = isOpen ? FolderOpen : FolderClosed;
              return (
                <Collapsible
                  key={group.key}
                  open={isOpen}
                  onOpenChange={(next) => setExpanded((prev) => ({ ...prev, [group.key]: next }))}
                >
                  <CollapsibleTrigger
                    render={
                      <button
                        type="button"
                        className="flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-xs font-medium text-foreground hover:bg-accent"
                      />
                    }
                  >
                    <ChevronDown
                      className={cn(
                        'size-3.5 text-muted-foreground transition-transform duration-150',
                        !isOpen && '-rotate-90',
                      )}
                    />
                    <FolderIcon className="size-4 text-[var(--nw-folder)]" />
                    <span className="flex-1 truncate">{group.title}</span>
                    <span className="text-[11px] text-[var(--nw-text-tertiary)]">
                      {group.files.length}
                    </span>
                  </CollapsibleTrigger>
                  <CollapsibleContent className="flex flex-col gap-1 pt-1 pl-4">
                    {group.files.map((file) => {
                      const selected = file.artifact_id === selectedId;
                      return (
                        <ContextMenu key={file.artifact_id} disabled={!file.available}>
                          <ContextMenuTrigger
                            render={
                              <button
                                type="button"
                                disabled={!file.available}
                                title={file.filename}
                                onClick={() => file.available && onPreview(file)}
                                className={cn(
                                  'flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-xs transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                  file.available
                                    ? 'cursor-pointer hover:bg-accent'
                                    : 'cursor-not-allowed opacity-55',
                                  selected &&
                                    'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]',
                                )}
                              />
                            }
                          >
                            <FileTypeIcon name={file.filename} />
                            <span className="min-w-0 flex-1 truncate">{file.filename}</span>
                            <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)]">
                              {file.available ? formatBytes(file.byte_size) : '已失效'}
                            </span>
                          </ContextMenuTrigger>
                          <ContextMenuContent>
                            <ContextMenuItem onClick={() => onPreview(file)}>
                              <Eye className="size-3.5" />
                              预览
                            </ContextMenuItem>
                            <ContextMenuItem onClick={() => onDownload(file)}>
                              <Download className="size-3.5" />
                              下载
                            </ContextMenuItem>
                          </ContextMenuContent>
                        </ContextMenu>
                      );
                    })}
                  </CollapsibleContent>
                </Collapsible>
              );
            })}
          </div>
        ) : (
          <EmptyState compact description="上传的附件和 AI 生成的文件会显示在这里" />
        )}
      </div>

      <footer className="flex items-center justify-between border-t border-border px-3 py-2 text-xs text-[var(--nw-text-tertiary)]">
        <span>{count} 个文件</span>
        <span>右键文件可下载</span>
      </footer>
    </div>
  );
}
