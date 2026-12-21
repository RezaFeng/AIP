import { FolderOpen } from 'lucide-react';
import { memo, useMemo, useState } from 'react';
import type { SpaceFile, SpaceFileSourceType } from '@/api/spaces';
import { FileTypeIcon } from '@/components/fileType';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';

const SOURCE_LABELS: Record<SpaceFileSourceType, string> = {
  user_upload: '用户上传',
  agent_generated: 'AI 产物',
  automation_generated: '自动任务',
};

export function spaceFileSourceLabel(source: SpaceFileSourceType): string {
  return SOURCE_LABELS[source] ?? '群文件';
}

interface Props {
  files: SpaceFile[];
  selectedFiles: SpaceFile[];
  onToggleFile: (file: SpaceFile) => void;
  onClearSelected?: () => void;
  disabled?: boolean;
}

/** 群聊输入框工具栏「群文件」选择器：支持搜索文件名、展示版本 vN 与来源标签，勾选后同步到引用芯片条。 */
export const SpaceFilePicker = memo(function SpaceFilePicker({
  files,
  selectedFiles,
  onToggleFile,
  onClearSelected,
  disabled = false,
}: Props) {
  const [open, setOpen] = useState(false);
  const [keyword, setKeyword] = useState('');

  const selectedIds = useMemo(() => new Set(selectedFiles.map((f) => f.id)), [selectedFiles]);
  const filtered = useMemo(
    () =>
      files.filter((file) =>
        matchesKeyword(
          keyword,
          `${file.filename} ${file.producer_name} ${spaceFileSourceLabel(file.source_type)}`,
        ),
      ),
    [files, keyword],
  );
  const selectedCount = selectedFiles.length;

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="sm"
            disabled={disabled}
            aria-label="选择群文件"
            className={cn(
              'h-8 gap-1 px-2 text-xs font-normal',
              selectedCount > 0
                ? 'text-primary hover:text-primary'
                : 'text-muted-foreground hover:text-foreground',
            )}
          />
        }
      >
        <FolderOpen className="size-3.5" />
        <span>群文件{selectedCount > 0 ? `（${selectedCount}）` : ''}</span>
      </PopoverTrigger>

      <PopoverContent side="top" align="start" className="w-80 max-w-[calc(100vw-1rem)]">
        <div className="border-b border-border p-2">
          <SearchInput
            value={keyword}
            onChange={setKeyword}
            placeholder="搜索群文件"
            aria-label="搜索群文件"
          />
        </div>

        <div className="max-h-64 overflow-y-auto p-1">
          {filtered.length === 0 ? (
            <div className="px-3 py-6 text-center text-xs text-muted-foreground">
              {files.length === 0 ? '暂无群文件' : '未找到匹配的群文件'}
            </div>
          ) : (
            <ul className="flex flex-col gap-0.5">
              {filtered.map((file) => {
                const checked = selectedIds.has(file.id);
                const isAvailable = file.available ?? true;
                return (
                  <li key={file.id}>
                    <button
                      type="button"
                      role="option"
                      disabled={!isAvailable}
                      aria-selected={checked}
                      onClick={() => onToggleFile(file)}
                      className={cn(
                        'flex w-full items-start gap-2 rounded-md px-2 py-1.5 text-left transition-colors',
                        !isAvailable
                          ? 'cursor-not-allowed opacity-60'
                          : checked
                            ? 'cursor-pointer bg-[var(--nw-primary-subtle)]/70'
                            : 'cursor-pointer hover:bg-accent/70',
                      )}
                    >
                      <Checkbox
                        checked={checked}
                        disabled={!isAvailable}
                        tabIndex={-1}
                        className="pointer-events-none mt-1 shrink-0"
                      />
                      <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-md bg-muted">
                        <FileTypeIcon name={file.filename} size={15} />
                      </span>
                      <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                        <span className="flex items-center gap-1.5">
                          <span className="min-w-0 flex-1 truncate text-xs font-medium text-foreground">
                            {file.filename}
                          </span>
                          {!isAvailable && (
                            <Badge
                              variant="outline"
                              className="h-4 shrink-0 bg-muted px-1.5 text-[10px] font-normal text-muted-foreground"
                            >
                              不可用
                            </Badge>
                          )}
                          <Badge
                            variant="outline"
                            className="h-4 shrink-0 bg-muted px-1.5 text-[10px] font-normal text-muted-foreground"
                          >
                            v{file.version_no}
                          </Badge>
                        </span>
                        <span className="flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground">
                          <span>{spaceFileSourceLabel(file.source_type)}</span>
                          <span aria-hidden="true">·</span>
                          <span className="truncate">{file.producer_name}</span>
                          <span aria-hidden="true">·</span>
                          <span className="tabular-nums">{formatBytes(file.byte_size)}</span>
                        </span>
                      </span>
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        {selectedCount > 0 && onClearSelected && (
          <div className="flex items-center justify-between border-t border-border bg-[var(--nw-surface-muted)] px-2.5 py-1.5 text-xs">
            <span className="text-muted-foreground tabular-nums">
              已选 {selectedCount} 个群文件
            </span>
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={onClearSelected}
              className="h-6 text-xs text-muted-foreground hover:text-foreground"
            >
              清空
            </Button>
          </div>
        )}
      </PopoverContent>
    </Popover>
  );
});
