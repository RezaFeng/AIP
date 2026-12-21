import { Download, Eye } from 'lucide-react';
import type { FileRef } from '@/api/chat';
import { fileType, FileTypeIcon } from '@/components/FileTypeIcon';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { useChatActions } from './chatContext';
import { useFilePrefetchHandlers } from './filePreviewPrefetch';

/** 消息中的文件：点击预览，悬停或聚焦时浮层显示预览与下载，常态不挤占文件名宽度。 */
function FileChip({ file, className }: { file: FileRef; className?: string }) {
  const { previewFile, downloadFile } = useChatActions();
  const prefetchHandlers = useFilePrefetchHandlers(file);
  const { label, color } = fileType(file.filename);
  const sourceHint =
    file.visibility === 'internal'
      ? file.producer_name
        ? `${file.producer_name} · 内部交接`
        : '内部交接'
      : file.producer_name || undefined;
  const metaText = file.available
    ? [label, formatBytes(file.byte_size), sourceHint].filter(Boolean).join(' · ')
    : '文件已失效';

  return (
    <div
      role="button"
      tabIndex={file.available ? 0 : -1}
      aria-disabled={!file.available}
      onClick={() => file.available && previewFile(file)}
      {...prefetchHandlers}
      onKeyDown={(e) => {
        if (
          (e.key === 'Enter' || e.key === ' ') &&
          e.target === e.currentTarget &&
          file.available
        ) {
          e.preventDefault();
          previewFile(file);
        }
      }}
      className={cn(
        'group relative flex min-w-0 items-center gap-3 overflow-hidden rounded-lg border border-border bg-card px-3 py-2 text-left transition-colors outline-none',
        file.available
          ? 'cursor-pointer hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)]/35 focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50'
          : 'cursor-not-allowed opacity-60',
        className,
      )}
    >
      <span
        className="inline-flex size-9 shrink-0 items-center justify-center rounded-md"
        style={{ color, backgroundColor: `${color}14` }}
      >
        <FileTypeIcon name={file.filename} size={18} />
      </span>
      <div className="min-w-0 flex-1">
        <div className="truncate text-sm font-medium text-foreground" title={file.filename}>
          {file.filename}
        </div>
        <div className="truncate text-xs text-muted-foreground" title={metaText}>
          {metaText}
        </div>
      </div>
      {file.available && (
        <span
          className="pointer-events-none absolute top-1/2 right-2 flex -translate-y-1/2 items-center gap-0.5 rounded-md border border-border bg-card/95 p-0.5 opacity-0 shadow-xs backdrop-blur-xs transition-opacity group-focus-within:pointer-events-auto group-focus-within:opacity-100 group-hover:pointer-events-auto group-hover:opacity-100"
          onClick={(e) => e.stopPropagation()}
        >
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="预览"
                  onClick={() => previewFile(file)}
                />
              }
            >
              <Eye className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>预览</TooltipContent>
          </Tooltip>
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="下载"
                  onClick={() => downloadFile(file)}
                />
              }
            >
              <Download className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>下载</TooltipContent>
          </Tooltip>
        </span>
      )}
    </div>
  );
}

export function FileChips({
  files,
  align = 'start',
}: {
  files: FileRef[];
  align?: 'start' | 'end';
}) {
  if (!files.length) return null;

  if (align === 'end') {
    return (
      <div className="flex flex-wrap justify-end gap-2">
        {files.map((file) => (
          <FileChip
            key={file.artifact_id}
            file={file}
            className={
              files.length === 1
                ? 'w-full max-w-[340px] min-w-[200px]'
                : 'max-w-[320px] min-w-[200px] flex-[1_1_210px]'
            }
          />
        ))}
      </div>
    );
  }

  if (files.length === 1) {
    return (
      <div className="flex w-full">
        <FileChip file={files[0]} className="w-full max-w-[360px]" />
      </div>
    );
  }

  return (
    <div className="grid w-full grid-cols-[repeat(auto-fill,minmax(min(100%,210px),1fr))] gap-2">
      {files.map((file) => (
        <FileChip key={file.artifact_id} file={file} className="w-full" />
      ))}
    </div>
  );
}
