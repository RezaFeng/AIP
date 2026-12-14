import { ChevronDown, Eye, GitBranch, Hash, MoreHorizontal, Trash2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import type { FileRef } from '@/api/chat';
import { spaceApi, type SpaceFile, type SpaceFileSourceType } from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/fileType';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatBytes, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { useSpaceCache, useSpaceFileVersions } from './queries';

type FileFilter = 'all' | SpaceFileSourceType;

interface Props {
  spaceId: string;
  files: SpaceFile[];
  currentUserId?: number;
  canManage: boolean;
  onPreview: (file: FileRef) => void;
  onReference: (file: SpaceFile) => void;
  onOpenRun: (runId: string, title: string) => void;
}

export function spaceFileToRef(item: SpaceFile): FileRef {
  return {
    artifact_id: item.artifact_id,
    filename: item.filename,
    media_type: item.media_type,
    byte_size: item.byte_size,
    available: true,
    producer_name: item.producer_name,
    version_count: item.version_count,
  };
}

function sourceBadgeClass(sourceType: SpaceFileSourceType): string {
  if (sourceType === 'automation_generated') {
    return 'border-transparent bg-[var(--nw-success-bg)] text-[var(--nw-success)]';
  }
  if (sourceType === 'agent_generated') {
    return 'border-transparent bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]';
  }
  return 'border-transparent bg-muted text-muted-foreground';
}

/** 协作群右侧「群文件」抽屉：搜索、下划线来源分类、细分割线文件行、点击即预览与版本时间轴。 */
export function SpaceFilesPanel({
  spaceId,
  files,
  currentUserId,
  canManage,
  onPreview,
  onReference,
  onOpenRun,
}: Props) {
  const cache = useSpaceCache();
  const [keyword, setKeyword] = useState('');
  const [filter, setFilter] = useState<FileFilter>('all');
  const [expandedFileId, setExpandedFileId] = useState<string | null>(null);

  const counts = useMemo(
    () => ({
      all: files.length,
      agent_generated: files.filter((f) => f.source_type === 'agent_generated').length,
      user_upload: files.filter((f) => f.source_type === 'user_upload').length,
      automation_generated: files.filter((f) => f.source_type === 'automation_generated').length,
    }),
    [files],
  );

  const visible = useMemo(
    () =>
      files.filter(
        (f) =>
          (filter === 'all' || f.source_type === filter) &&
          matchesKeyword(keyword, `${f.filename} ${f.producer_name}`),
      ),
    [files, filter, keyword],
  );

  const handleDelete = async (item: SpaceFile) => {
    const ok = await confirmDialog({
      title: `移除群文件「${item.filename}」？`,
      description: '移除后该文件将不再展示在群文件列表中。',
      confirmText: '移除',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.deleteFile(spaceId, item.id);
      await cache.refreshFiles(spaceId);
      toast.success('已移除群文件');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '移除群文件失败');
    }
  };

  const filterItems: Array<{ key: FileFilter; label: string }> = [
    { key: 'all', label: `全部 ${counts.all}` },
    { key: 'agent_generated', label: `AI交付物 ${counts.agent_generated}` },
    { key: 'user_upload', label: `成员上传 ${counts.user_upload}` },
    { key: 'automation_generated', label: `自动任务 ${counts.automation_generated}` },
  ];

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="shrink-0 px-3.5 pt-2.5 pb-1">
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索文件名或上传者…"
          className="[&_input]:border-transparent [&_input]:bg-muted [&_input]:focus-visible:border-primary [&_input]:focus-visible:bg-background"
        />
      </div>

      <div className="no-scrollbar flex h-9 shrink-0 items-center gap-4 overflow-x-auto border-b border-border px-3.5">
        {filterItems.map((item) => {
          const active = filter === item.key;
          return (
            <button
              key={item.key}
              type="button"
              onClick={() => setFilter(item.key)}
              className={cn(
                'relative flex h-full shrink-0 cursor-pointer items-center text-xs transition-colors outline-none focus-visible:text-primary',
                active
                  ? 'font-semibold text-primary'
                  : 'font-normal text-muted-foreground hover:text-foreground',
              )}
            >
              <span className="tabular-nums">{item.label}</span>
              {active && (
                <span
                  aria-hidden="true"
                  className="absolute inset-x-0 bottom-0 mx-auto h-0.5 w-6 rounded-full bg-primary"
                />
              )}
            </button>
          );
        })}
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto">
        {visible.length === 0 ? (
          <div className="p-4">
            <EmptyState
              compact
              title="暂无群文件"
              description="成员上传的附件与 AI 交付物将归集于此"
            />
          </div>
        ) : (
          <div className="divide-y divide-border/70">
            {visible.map((item) => {
              const isExpanded = expandedFileId === item.id;
              const isMine = currentUserId !== undefined && item.producer_user_id === currentUserId;
              const canDelete = canManage || isMine;
              const hasVersions = (item.version_count ?? 1) > 1;
              const sourceLabel =
                item.source_type === 'automation_generated'
                  ? '自动任务'
                  : item.producer_name || '群成员';

              return (
                <div
                  key={item.id}
                  className="group flex flex-col gap-2 px-3.5 py-2.5 transition-colors hover:bg-muted/50"
                >
                  <div className="flex items-center gap-2.5">
                    <button
                      type="button"
                      onClick={() => onPreview(spaceFileToRef(item))}
                      className="flex min-w-0 flex-1 cursor-pointer items-center gap-2.5 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      <span className="inline-flex size-8 shrink-0 items-center justify-center rounded-lg bg-muted">
                        <FileTypeIcon name={item.filename} size={17} />
                      </span>
                      <div className="flex min-w-0 flex-1 flex-col gap-1">
                        <div className="flex min-w-0 items-center gap-1.5">
                          <span className="truncate text-sm font-medium text-foreground">
                            {item.filename}
                          </span>
                          {!hasVersions && (
                            <Badge
                              variant="outline"
                              className="h-4.5 shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground tabular-nums"
                            >
                              v{item.version_no}
                            </Badge>
                          )}
                        </div>
                        <div className="flex min-w-0 flex-wrap items-center gap-1.5 text-xs">
                          <Badge
                            variant="outline"
                            className={cn(
                              'h-4.5 max-w-32 shrink-0 rounded-md px-1.5 text-[11px] font-medium',
                              sourceBadgeClass(item.source_type),
                            )}
                          >
                            <span className="truncate">{sourceLabel}</span>
                          </Badge>
                          <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
                            {formatBytes(item.byte_size)}
                          </span>
                          <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
                            {formatTime(item.created_at)}
                          </span>
                        </div>
                      </div>
                    </button>

                    <div className="flex shrink-0 items-center gap-0.5">
                      {hasVersions && (
                        <button
                          type="button"
                          onClick={() =>
                            setExpandedFileId((prev) => (prev === item.id ? null : item.id))
                          }
                          aria-label={`展开 ${item.filename} 历史版本`}
                          className="mr-0.5 inline-flex h-5 cursor-pointer items-center gap-0.5 rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-medium text-[var(--nw-type-accent)] tabular-nums transition-colors hover:opacity-90"
                        >
                          <span>v{item.version_no}</span>
                          <ChevronDown
                            className={cn(
                              'size-3 transition-transform',
                              isExpanded && 'rotate-180',
                            )}
                          />
                        </button>
                      )}

                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-xs"
                              aria-label={`引用 ${item.filename}`}
                              onClick={() => onReference(item)}
                              className="size-7 text-muted-foreground hover:text-foreground"
                            />
                          }
                        >
                          <Hash className="size-3.5" />
                        </TooltipTrigger>
                        <TooltipContent>引用到对话</TooltipContent>
                      </Tooltip>

                      <DropdownMenu>
                        <DropdownMenuTrigger
                          render={
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-xs"
                              aria-label={`更多操作 ${item.filename}`}
                              className="size-7 text-muted-foreground hover:text-foreground"
                            />
                          }
                        >
                          <MoreHorizontal className="size-4" />
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end" className="min-w-36">
                          <DropdownMenuItem onClick={() => onPreview(spaceFileToRef(item))}>
                            <Eye className="size-3.5" />
                            <span>预览文件</span>
                          </DropdownMenuItem>
                          <DropdownMenuItem onClick={() => onReference(item)}>
                            <Hash className="size-3.5" />
                            <span>引用到对话</span>
                          </DropdownMenuItem>
                          {item.run_id && (
                            <DropdownMenuItem
                              onClick={() => onOpenRun(item.run_id!, item.producer_name)}
                            >
                              <GitBranch className="size-3.5" />
                              <span>溯源对应任务</span>
                            </DropdownMenuItem>
                          )}
                          {canDelete && (
                            <>
                              <DropdownMenuSeparator />
                              <DropdownMenuItem
                                onClick={() => void handleDelete(item)}
                                className="text-[var(--nw-error)] focus:text-[var(--nw-error)]"
                              >
                                <Trash2 className="size-3.5" />
                                <span>移除群文件</span>
                              </DropdownMenuItem>
                            </>
                          )}
                        </DropdownMenuContent>
                      </DropdownMenu>
                    </div>
                  </div>

                  {isExpanded && (
                    <FileVersionList
                      spaceId={spaceId}
                      file={item}
                      onPreviewVersion={(ver) => onPreview(spaceFileToRef(ver))}
                    />
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}

function FileVersionList({
  spaceId,
  file,
  onPreviewVersion,
}: {
  spaceId: string;
  file: SpaceFile;
  onPreviewVersion: (ver: SpaceFile) => void;
}) {
  const { data: versions = [], isPending } = useSpaceFileVersions(spaceId, file.id, true);

  return (
    <div className="pl-10">
      <div className="flex flex-col gap-1.5 border-l-2 border-[var(--nw-primary-border)] py-0.5 pl-2.5">
        {isPending ? (
          <span className="text-xs text-muted-foreground">正在加载版本记录…</span>
        ) : versions.length === 0 ? (
          <span className="text-xs text-muted-foreground">暂无历史版本记录</span>
        ) : (
          versions.map((ver) => {
            const isCurrent = ver.version_no === file.version_no;
            return (
              <div key={ver.id} className="flex items-center justify-between gap-2 text-xs">
                <div className="flex min-w-0 items-center gap-1.5">
                  <Badge
                    variant="outline"
                    className={cn(
                      'h-4.5 shrink-0 rounded-md px-1.5 text-[10px] font-medium tabular-nums',
                      isCurrent
                        ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                        : 'border-transparent bg-muted text-muted-foreground',
                    )}
                  >
                    v{ver.version_no}
                  </Badge>
                  <span
                    className={cn(
                      'min-w-0 truncate',
                      isCurrent ? 'font-medium text-foreground' : 'text-muted-foreground',
                    )}
                  >
                    {ver.change_summary || ver.producer_name}
                  </span>
                  <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                    {formatTime(ver.created_at)}
                  </span>
                </div>
                {isCurrent ? (
                  <Badge
                    variant="outline"
                    className="h-4.5 shrink-0 rounded-md border-transparent bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
                  >
                    当前
                  </Badge>
                ) : (
                  <button
                    type="button"
                    onClick={() => onPreviewVersion(ver)}
                    className="shrink-0 cursor-pointer text-xs text-muted-foreground transition-colors hover:text-foreground"
                  >
                    查看
                  </button>
                )}
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
