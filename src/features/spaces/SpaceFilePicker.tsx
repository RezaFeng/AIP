import { FolderOpen } from 'lucide-react';
import { memo, useCallback } from 'react';
import type { SpaceFile, SpaceFileSourceType } from '@/api/spaces';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Combobox,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxInput,
  ComboboxItem,
  ComboboxList,
  ComboboxTrigger,
} from '@/components/ui/combobox';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';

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

/** 群聊输入框工具栏「群文件」选择器：基于 Base UI Combobox（inputInsidePopup），支持搜索文件名、展示版本 vN 与来源标签。 */
export const SpaceFilePicker = memo(function SpaceFilePicker({
  files,
  selectedFiles,
  onToggleFile,
  onClearSelected,
  disabled = false,
}: Props) {
  const selectedCount = selectedFiles.length;

  const isItemEqualToValue = useCallback((a: SpaceFile, b: SpaceFile) => a.id === b.id, []);
  const itemToStringLabel = useCallback(
    (file: SpaceFile) =>
      `${file.filename} ${file.producer_name} ${spaceFileSourceLabel(file.source_type)}`,
    [],
  );

  const handleValueChange = useCallback(
    (nextSelected: SpaceFile[]) => {
      if (nextSelected.length === 0 && onClearSelected) {
        onClearSelected();
        return;
      }
      const prevIds = new Set(selectedFiles.map((f) => f.id));
      const nextIds = new Set(nextSelected.map((f) => f.id));
      for (const file of nextSelected) {
        if (!prevIds.has(file.id)) onToggleFile(file);
      }
      for (const file of selectedFiles) {
        if (!nextIds.has(file.id)) onToggleFile(file);
      }
    },
    [onClearSelected, onToggleFile, selectedFiles],
  );

  return (
    <Combobox
      multiple
      disabled={disabled}
      items={files}
      value={selectedFiles}
      onValueChange={handleValueChange}
      isItemEqualToValue={isItemEqualToValue}
      itemToStringLabel={itemToStringLabel}
    >
      <ComboboxTrigger
        disabled={disabled}
        render={
          <Button
            type="button"
            variant="ghost"
            size="sm"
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
      </ComboboxTrigger>

      <ComboboxContent side="top" align="start" className="w-80 min-w-80 max-w-[calc(100vw-1rem)]">
        <div className="border-b border-border p-2">
          <ComboboxInput
            showTrigger={false}
            showClear
            placeholder="搜索群文件"
            aria-label="搜索群文件"
          />
        </div>

        <ComboboxEmpty className="py-6 text-xs">
          {files.length === 0 ? '暂无群文件' : '未找到匹配的群文件'}
        </ComboboxEmpty>

        <ComboboxList className="max-h-64">
          {(file: SpaceFile) => {
            const isAvailable = file.available ?? true;
            return (
              <ComboboxItem
                key={file.id}
                value={file}
                disabled={!isAvailable}
                className={cn(
                  'items-start gap-2 px-2 py-1.5 pr-8',
                  !isAvailable && 'cursor-not-allowed opacity-60',
                )}
              >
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
              </ComboboxItem>
            );
          }}
        </ComboboxList>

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
      </ComboboxContent>
    </Combobox>
  );
});
