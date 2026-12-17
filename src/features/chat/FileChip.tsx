import { Download, Eye } from 'lucide-react';
import { useEffect } from 'react';
import type { FileRef } from '@/api/chat';
import { fileType, FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { useChatActions } from './chatContext';
import {
  isDocxFile,
  isMarkdownFile,
  scheduleIdleWarmPreview,
  useFilePrefetchHandlers,
} from './filePreviewPrefetch';

/** 消息中的文件：点击预览，悬停显示预览与下载。 */
function FileChip({ file }: { file: FileRef }) {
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
        'group flex min-w-[200px] max-w-[280px] items-center gap-3 rounded-lg border border-border bg-card px-3 py-2 text-left transition-colors outline-none',
        file.available
          ? 'cursor-pointer hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)]/35 focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50'
          : 'cursor-not-allowed opacity-60',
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
          className="flex shrink-0 items-center gap-0.5 opacity-0 transition-opacity group-hover:opacity-100 group-focus-within:opacity-100"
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

export function FileChips({ files }: { files: FileRef[] }) {
  const hasPreviewable = files.some((file) => file.available && !isMarkdownFile(file.filename));
  const hasDocx = files.some((file) => file.available && isDocxFile(file.filename));

  useEffect(() => {
    if (!hasPreviewable) return;
    return scheduleIdleWarmPreview(hasDocx);
  }, [hasDocx, hasPreviewable]);

  if (!files.length) return null;
  return (
    <div className="flex flex-wrap gap-2">
      {files.map((file) => (
        <FileChip key={file.artifact_id} file={file} />
      ))}
    </div>
  );
}
