import {
  ChevronDown,
  Eye,
  GitBranch,
  Hash,
  LoaderCircle,
  MoreHorizontal,
  Trash2,
} from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
import type { FileRef } from '@/api/chat';
import { spaceApi, type SpaceFile, type SpaceFileSourceType } from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/FileTypeIcon';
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
import { Skeleton } from '@/components/ui/skeleton';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useFilePrefetcher } from '@/features/agent-runtime/filePreviewPrefetch';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { cn } from '@/lib/utils';
import { formatBytes, formatTime } from '@/utils/format';
import { useSpaceCache, useSpaceFilesInfinite, useSpaceFileVersions } from './queries';

type FileFilter = 'all' | SpaceFileSourceType;

const FILE_PAGE_SIZE = 20;

interface Props {
  spaceId: string;
  currentUserId?: number;
  canManage: boolean;
  /** 复用父级已拉取的全量群文件，在无筛选搜索时避免重复请求。 */
  prefetchedFiles?: SpaceFile[];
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
    available: item.available ?? true,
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

/** 协作群右侧「群文件」抽屉：服务端分页滚动加载、标准线型 Tabs 分类与倒序版本时间轴。 */
export function SpaceFilesPanel({
  spaceId,
  currentUserId,
  canManage,
  prefetchedFiles,
  onPreview,
  onReference,
  onOpenRun,
}: Props) {
  const cache = useSpaceCache();
  const prefetch = useFilePrefetcher();
  const [keyword, setKeyword] = useState('');
  const debouncedKeyword = useDebouncedValue(keyword.trim(), 200);
  const [filter, setFilter] = useState<FileFilter>('all');
  const [expandedFileId, setExpandedFileId] = useState<string | null>(null);
  const scrollRef = useRef<HTMLDivElement>(null);
  const sentinelRef = useRef<HTMLDivElement>(null);

  const usePrefetched = Boolean(prefetchedFiles && filter === 'all' && !debouncedKeyword);
  const filesQuery = useSpaceFilesInfinite(spaceId, {
    sourceType: filter === 'all' ? undefined : filter,
    q: debouncedKeyword || undefined,
    pageSize: FILE_PAGE_SIZE,
    enabled: !usePrefetched,
  });

  const { hasNextPage, isFetchingNextPage, fetchNextPage } = filesQuery;

  const visible = useMemo(() => {
    if (usePrefetched && prefetchedFiles) return prefetchedFiles;
    const seen = new Set<string>();
    const merged: SpaceFile[] = [];
    for (const page of filesQuery.data?.pages ?? []) {
      for (const item of page) {
        if (seen.has(item.id)) continue;
        seen.add(item.id);
        merged.push(item);
      }
    }
    return merged;
  }, [filesQuery.data, prefetchedFiles, usePrefetched]);

  useEffect(() => {
    const root = scrollRef.current;
    const target = sentinelRef.current;
    if (usePrefetched || !root || !target || !hasNextPage) return;

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting) && !isFetchingNextPage) {
          void fetchNextPage();
        }
      },
      { root, rootMargin: '120px' },
    );
    observer.observe(target);
    return () => observer.disconnect();
  }, [fetchNextPage, hasNextPage, isFetchingNextPage, usePrefetched, visible.length]);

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
    { key: 'all', label: '全部' },
    { key: 'agent_generated', label: 'AI交付物' },
    { key: 'user_upload', label: '成员上传' },
    { key: 'automation_generated', label: '自动任务' },
  ];

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="shrink-0 px-4 pt-3 pb-2">
        <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索群文件名…" />
      </div>

      <Tabs
        value={filter}
        onValueChange={(value) => setFilter(value as FileFilter)}
        className="shrink-0 gap-0 bg-background"
      >
        <TabsList variant="line" className="no-scrollbar gap-4 overflow-x-auto px-4">
          {filterItems.map((item) => (
            <TabsTrigger key={item.key} value={item.key} className="text-xs">
              {item.label}
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <div ref={scrollRef} className="min-h-0 flex-1 overflow-y-auto overscroll-contain">
        {!usePrefetched && filesQuery.isPending ? (
          <div className="flex flex-col gap-3 p-4">
            {Array.from({ length: 5 }, (_, idx) => (
              <Skeleton key={idx} className="h-12 w-full rounded-lg" />
            ))}
          </div>
        ) : visible.length === 0 ? (
          <div className="p-4">
            <EmptyState
              compact
              title="暂无群文件"
              description="成员上传的附件与 AI 交付物将归集于此"
            />
          </div>
        ) : (
          <div data-space-files-list className="divide-y divide-border/70">
            {visible.map((item) => {
              const isExpanded = expandedFileId === item.id;
              const isMine = currentUserId !== undefined && item.producer_user_id === currentUserId;
              const canDelete = canManage || isMine;
              const hasVersions = (item.version_count ?? 1) > 1;
              const isAvailable = item.available ?? true;
              const sourceLabel =
                item.source_type === 'automation_generated'
                  ? '自动任务'
                  : item.producer_name || '群成员';

              return (
                <div
                  key={item.id}
                  data-space-file-row={item.id}
                  className="group flex flex-col gap-2 px-4 py-3 transition-colors hover:bg-muted/50"
                >
                  <div className="flex items-center gap-3">
                    <button
                      type="button"
                      disabled={!isAvailable}
                      onClick={() => onPreview(spaceFileToRef(item))}
                      onPointerEnter={() => isAvailable && prefetch.onEnter(spaceFileToRef(item))}
                      onPointerLeave={prefetch.onLeave}
                      onFocus={() => isAvailable && prefetch.onImmediate(spaceFileToRef(item))}
                      onPointerDown={() =>
                        isAvailable && prefetch.onImmediate(spaceFileToRef(item))
                      }
                      className={cn(
                        'flex min-w-0 flex-1 items-center gap-3 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        isAvailable ? 'cursor-pointer' : 'cursor-not-allowed opacity-60',
                      )}
                    >
                      <span className="inline-flex size-8 shrink-0 items-center justify-center rounded-lg bg-muted">
                        <FileTypeIcon name={item.filename} size={16} />
                      </span>
                      <div className="flex min-w-0 flex-1 flex-col gap-1">
                        <div className="flex min-w-0 items-center gap-2">
                          <span className="truncate text-sm font-medium text-foreground">
                            {item.filename}
                          </span>
                          {!isAvailable && (
                            <Badge
                              variant="outline"
                              className="shrink-0 rounded-md bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground"
                            >
                              不可用
                            </Badge>
                          )}
                          {!hasVersions && (
                            <Badge
                              variant="outline"
                              className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                            >
                              v{item.version_no}
                            </Badge>
                          )}
                        </div>
                        <div className="flex min-w-0 flex-wrap items-center gap-2 text-xs">
                          <Badge
                            variant="outline"
                            className={cn(
                              'max-w-32 shrink-0 rounded-md px-1.5 py-0 text-xs font-medium',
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

                    <div className="flex shrink-0 items-center gap-1">
                      {hasVersions && (
                        <Button
                          type="button"
                          variant="outline"
                          size="xs"
                          onClick={() =>
                            setExpandedFileId((prev) => (prev === item.id ? null : item.id))
                          }
                          aria-label={`展开 ${item.filename} 历史版本`}
                          className="h-6 gap-1 rounded-full border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums shadow-none hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
                        >
                          <span>v{item.version_no}</span>
                          <ChevronDown
                            className={cn(
                              'size-3 transition-transform',
                              isExpanded && 'rotate-180',
                            )}
                          />
                        </Button>
                      )}

                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-xs"
                              disabled={!isAvailable}
                              aria-label={`引用 ${item.filename}`}
                              onClick={() => onReference(item)}
                              className="size-7 text-muted-foreground hover:text-foreground"
                            />
                          }
                        >
                          <Hash className="size-3.5" />
                        </TooltipTrigger>
                        <TooltipContent>{isAvailable ? '引用到对话' : '文件不可用'}</TooltipContent>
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
                          <DropdownMenuItem
                            disabled={!isAvailable}
                            onClick={() => onPreview(spaceFileToRef(item))}
                          >
                            <Eye className="size-3.5" />
                            <span>预览文件</span>
                          </DropdownMenuItem>
                          <DropdownMenuItem
                            disabled={!isAvailable}
                            onClick={() => onReference(item)}
                          >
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

            <div ref={sentinelRef} className="flex items-center justify-center py-3">
              {isFetchingNextPage ? (
                <span className="inline-flex items-center gap-2 text-xs text-muted-foreground">
                  <LoaderCircle className="size-3.5 animate-spin text-primary motion-reduce:animate-none" />
                  <span>正在加载更多群文件…</span>
                </span>
              ) : hasNextPage ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => void fetchNextPage()}
                  className="text-xs text-muted-foreground hover:text-foreground"
                >
                  加载更多
                </Button>
              ) : null}
            </div>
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
  const prefetch = useFilePrefetcher();
  const { data: versions = [], isPending } = useSpaceFileVersions(spaceId, file.id, true);

  const sortedVersions = useMemo(
    () =>
      [...versions].sort(
        (a, b) =>
          b.version_no - a.version_no || Date.parse(b.created_at) - Date.parse(a.created_at),
      ),
    [versions],
  );

  return (
    <div className="pl-11">
      <div
        data-file-version-timeline={file.id}
        className="flex flex-col gap-2 border-l-2 border-[var(--nw-primary-border)] py-1 pl-3"
      >
        {isPending ? (
          <span className="text-xs text-muted-foreground">正在加载版本记录…</span>
        ) : sortedVersions.length === 0 ? (
          <span className="text-xs text-muted-foreground">暂无历史版本记录</span>
        ) : (
          sortedVersions.map((ver) => {
            const isCurrent = ver.version_no === file.version_no;
            return (
              <div
                key={ver.id}
                data-file-version-no={ver.version_no}
                className="flex items-center justify-between gap-2 text-xs"
              >
                <div className="flex min-w-0 items-center gap-2">
                  <Badge
                    variant="outline"
                    className={cn(
                      'shrink-0 rounded-md px-1.5 py-0 text-xs font-medium tabular-nums',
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
                  <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
                    {formatTime(ver.created_at)}
                  </span>
                </div>
                {isCurrent ? (
                  <Badge
                    variant="outline"
                    className="shrink-0 rounded-md border-transparent bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-medium text-[var(--nw-type-accent)]"
                  >
                    当前
                  </Badge>
                ) : (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    onClick={() => onPreviewVersion(ver)}
                    onPointerEnter={() => prefetch.onEnter(spaceFileToRef(ver))}
                    onPointerLeave={prefetch.onLeave}
                    onFocus={() => prefetch.onImmediate(spaceFileToRef(ver))}
                    onPointerDown={() => prefetch.onImmediate(spaceFileToRef(ver))}
                    className="h-6 shrink-0 px-2 text-xs text-muted-foreground hover:text-foreground"
                  >
                    查看
                  </Button>
                )}
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
