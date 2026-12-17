import { Bot, Download, Eye, MoreHorizontal } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import type { FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/fileType';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { useFilePrefetcher } from './filePreviewPrefetch';
import type { SubagentTabTarget } from './Workspace';

type SessionFileFilter = 'all' | 'generated' | 'uploads';

const FILE_BATCH_SIZE = 20;

interface SessionFileItem {
  file: FileRef;
  source: 'generated' | 'uploads';
}

interface Props {
  uploads: FileRef[];
  generated: FileRef[];
  selectedId?: string;
  onPreview: (file: FileRef) => void;
  onDownload: (file: FileRef) => void;
  onOpenSubagent?: (target: SubagentTabTarget) => void;
}

/** 个人对话右侧「会话文件」抽屉：搜索、标准线型 Tabs 分类、细分割线文件行与窗口滚动加载。 */
export function SessionFiles({
  uploads,
  generated,
  selectedId,
  onPreview,
  onDownload,
  onOpenSubagent,
}: Props) {
  const prefetch = useFilePrefetcher();
  const [keyword, setKeyword] = useState('');
  const [filter, setFilter] = useState<SessionFileFilter>('all');
  const [batch, setBatch] = useState<{ key: string; limit: number }>({
    key: 'all:',
    limit: FILE_BATCH_SIZE,
  });

  const scrollRef = useRef<HTMLDivElement>(null);
  const sentinelRef = useRef<HTMLDivElement>(null);

  const allItems = useMemo<SessionFileItem[]>(() => {
    const seen = new Set<string>();
    const list: SessionFileItem[] = [];
    for (const file of generated) {
      if (seen.has(file.artifact_id)) continue;
      seen.add(file.artifact_id);
      list.push({ file, source: 'generated' });
    }
    for (const file of uploads) {
      if (seen.has(file.artifact_id)) continue;
      seen.add(file.artifact_id);
      list.push({ file, source: 'uploads' });
    }
    return list;
  }, [generated, uploads]);

  const filtered = useMemo(
    () =>
      allItems.filter(
        ({ file, source }) =>
          (filter === 'all' || source === filter) &&
          matchesKeyword(keyword, `${file.filename} ${file.producer_name ?? ''}`),
      ),
    [allItems, filter, keyword],
  );

  const batchKey = `${filter}:${keyword.trim()}`;
  const visibleLimit = batch.key === batchKey ? batch.limit : FILE_BATCH_SIZE;
  const visible = useMemo(() => filtered.slice(0, visibleLimit), [filtered, visibleLimit]);
  const hasMore = visible.length < filtered.length;

  useEffect(() => {
    const root = scrollRef.current;
    const target = sentinelRef.current;
    if (!root || !target || !hasMore) return;

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          setBatch((prev) => {
            const current = prev.key === batchKey ? prev.limit : FILE_BATCH_SIZE;
            return {
              key: batchKey,
              limit: Math.min(filtered.length, current + FILE_BATCH_SIZE),
            };
          });
        }
      },
      { root, rootMargin: '120px' },
    );
    observer.observe(target);
    return () => observer.disconnect();
  }, [batchKey, filtered.length, hasMore, visible.length]);

  const filterItems: Array<{ key: SessionFileFilter; label: string }> = [
    { key: 'all', label: '全部' },
    { key: 'generated', label: 'AI交付物' },
    { key: 'uploads', label: '我上传的' },
  ];

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="shrink-0 px-4 pt-3 pb-2">
        <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索文件名…" />
      </div>

      <Tabs
        value={filter}
        onValueChange={(value) => setFilter(value as SessionFileFilter)}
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
        {visible.length > 0 ? (
          <div data-session-files-list className="divide-y divide-border/70">
            {visible.map(({ file, source }) => {
              const selected = file.artifact_id === selectedId;
              const isGenerated = source === 'generated';
              const sourceLabel = isGenerated ? file.producer_name || 'AI交付物' : '我上传的';
              const canJumpSource = Boolean(file.producer_thread_id && onOpenSubagent);
              const openSource = () => {
                if (!file.producer_thread_id || !onOpenSubagent) return;
                onOpenSubagent({
                  threadId: file.producer_thread_id,
                  title: file.producer_name || 'AI员工',
                });
              };

              return (
                <ContextMenu key={file.artifact_id} disabled={!file.available}>
                  <ContextMenuTrigger
                    render={
                      <div
                        data-session-file-row={file.artifact_id}
                        className={cn(
                          'group flex items-center gap-3 px-4 py-3 transition-colors',
                          file.available ? 'hover:bg-muted/50' : 'opacity-55',
                          selected && 'bg-[var(--nw-primary-subtle)]/50',
                        )}
                      />
                    }
                  >
                    <button
                      type="button"
                      disabled={!file.available}
                      title={file.filename}
                      onClick={() => file.available && onPreview(file)}
                      onPointerEnter={() => prefetch.onEnter(file)}
                      onPointerLeave={prefetch.onLeave}
                      onFocus={() => prefetch.onImmediate(file)}
                      onPointerDown={() => prefetch.onImmediate(file)}
                      className={cn(
                        'flex min-w-0 flex-1 items-center gap-3 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        file.available ? 'cursor-pointer' : 'cursor-not-allowed',
                      )}
                    >
                      <span className="inline-flex size-8 shrink-0 items-center justify-center rounded-lg bg-muted">
                        <FileTypeIcon name={file.filename} size={16} />
                      </span>
                      <div className="flex min-w-0 flex-1 flex-col gap-1">
                        <div className="flex min-w-0 items-center gap-2">
                          <span
                            className={cn(
                              'truncate text-sm font-medium',
                              selected ? 'text-[var(--nw-type-accent)]' : 'text-foreground',
                            )}
                          >
                            {file.filename}
                          </span>
                          {(file.version_count ?? 1) > 1 && (
                            <Badge
                              variant="outline"
                              className="shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums"
                            >
                              v{file.version_count}
                            </Badge>
                          )}
                        </div>
                        <div className="flex min-w-0 flex-wrap items-center gap-2 text-xs">
                          <Badge
                            variant="outline"
                            className={cn(
                              'max-w-32 shrink-0 rounded-md border-transparent px-1.5 py-0 text-xs font-medium',
                              isGenerated
                                ? 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                                : 'bg-muted text-muted-foreground',
                            )}
                          >
                            <span className="truncate">{sourceLabel}</span>
                          </Badge>
                          <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
                            {file.available ? formatBytes(file.byte_size) : '已失效'}
                          </span>
                        </div>
                      </div>
                    </button>

                    <div className="flex shrink-0 items-center gap-1">
                      {canJumpSource && (
                        <Tooltip>
                          <TooltipTrigger
                            render={
                              <Button
                                type="button"
                                variant="ghost"
                                size="icon-xs"
                                onClick={openSource}
                                aria-label={`查看来源对话（${file.producer_name || 'AI员工'}）`}
                                className="size-7 text-muted-foreground hover:text-primary"
                              />
                            }
                          >
                            <Bot className="size-3.5" />
                          </TooltipTrigger>
                          <TooltipContent>
                            查看来源对话（{file.producer_name || 'AI员工'}）
                          </TooltipContent>
                        </Tooltip>
                      )}

                      {file.available && (
                        <DropdownMenu>
                          <DropdownMenuTrigger
                            render={
                              <Button
                                type="button"
                                variant="ghost"
                                size="icon-xs"
                                aria-label={`更多操作 ${file.filename}`}
                                className="size-7 text-muted-foreground hover:text-foreground"
                              />
                            }
                          >
                            <MoreHorizontal className="size-4" />
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end" className="min-w-36">
                            <DropdownMenuItem onClick={() => onPreview(file)}>
                              <Eye className="size-3.5" />
                              <span>预览文件</span>
                            </DropdownMenuItem>
                            <DropdownMenuItem onClick={() => onDownload(file)}>
                              <Download className="size-3.5" />
                              <span>下载文件</span>
                            </DropdownMenuItem>
                            {canJumpSource && (
                              <DropdownMenuItem onClick={openSource}>
                                <Bot className="size-3.5" />
                                <span>查看来源对话</span>
                              </DropdownMenuItem>
                            )}
                          </DropdownMenuContent>
                        </DropdownMenu>
                      )}
                    </div>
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
                    {canJumpSource && (
                      <ContextMenuItem onClick={openSource}>
                        <Bot className="size-3.5" />
                        查看来源对话
                      </ContextMenuItem>
                    )}
                  </ContextMenuContent>
                </ContextMenu>
              );
            })}

            {hasMore && (
              <div ref={sentinelRef} className="flex justify-center py-3">
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() =>
                    setBatch({
                      key: batchKey,
                      limit: Math.min(filtered.length, visibleLimit + FILE_BATCH_SIZE),
                    })
                  }
                  className="text-xs text-muted-foreground tabular-nums hover:text-foreground"
                >
                  加载更多（已显示 {visible.length} / {filtered.length}）
                </Button>
              </div>
            )}
          </div>
        ) : (
          <div className="p-4">
            <EmptyState
              compact
              title="暂无会话文件"
              description="上传的附件和 AI 生成的交付物会显示在这里"
            />
          </div>
        )}
      </div>
    </div>
  );
}
