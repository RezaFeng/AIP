import { ChevronDown, Globe, Lock, RefreshCw, Trash2, Upload } from 'lucide-react';
import { useMemo, useRef, useState, type ChangeEvent } from 'react';
import { toast } from 'sonner';
import type { FileRef } from '@/api/chat';
import { spaceApi, type SpaceFile, type SpaceFileSourceType, type SpaceMember } from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/fileType';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { formatBytes, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { useSpaceCache, useSpaceFileVersions } from './queries';
import { memberDisplayName } from './SpaceMembersPanel';

type FileFilter = 'all' | SpaceFileSourceType;

interface Props {
  spaceId: string;
  files: SpaceFile[];
  members: SpaceMember[];
  currentUserId?: number;
  canManage: boolean;
  refreshing?: boolean;
  onRefresh: () => void;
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

/** 协作群右侧「文件」根标签：来源筛选、版本演进历史展开、敏感隔离标识与一键公开、引用/溯源/预览。 */
export function SpaceFilesPanel({
  spaceId,
  files,
  members,
  currentUserId,
  canManage,
  refreshing,
  onRefresh,
  onPreview,
  onReference,
  onOpenRun,
}: Props) {
  const cache = useSpaceCache();
  const pickerRef = useRef<HTMLInputElement>(null);
  const [keyword, setKeyword] = useState('');
  const [filter, setFilter] = useState<FileFilter>('all');
  const [expandedFileId, setExpandedFileId] = useState<string | null>(null);
  const [uploading, setUploading] = useState(false);

  const memberNameMap = useMemo(
    () => new Map(members.map((m) => [m.user_id, memberDisplayName(m)])),
    [members],
  );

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

  const handleUpload = async (event: ChangeEvent<HTMLInputElement>) => {
    const selected = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (selected.length === 0) return;
    setUploading(true);
    try {
      await spaceApi.uploadFiles(spaceId, selected);
      await cache.refreshFiles(spaceId);
      toast.success(
        selected.length === 1
          ? `已上传「${selected[0].name}」`
          : `已上传 ${selected.length} 个文件`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '上传群文件失败');
    } finally {
      setUploading(false);
    }
  };

  const handlePublish = async (item: SpaceFile) => {
    try {
      await spaceApi.publishFile(spaceId, item.id);
      await cache.refreshFiles(spaceId);
      toast.success(`已将「${item.filename}」公开到全群`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '公开文件失败');
    }
  };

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
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden">
      <input ref={pickerRef} type="file" multiple hidden onChange={(e) => void handleUpload(e)} />

      <div className="flex shrink-0 flex-col gap-2.5 border-b border-border p-3">
        <div className="flex items-center gap-2">
          <div className="min-w-0 flex-1">
            <SearchInput
              value={keyword}
              onChange={setKeyword}
              placeholder="搜索群文件名或产出者…"
            />
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            loading={uploading}
            onClick={() => pickerRef.current?.click()}
            className="shrink-0 gap-1.5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/60 text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]"
          >
            <Upload className="size-3.5" />
            上传
          </Button>
        </div>

        <div className="flex items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-1.5">
            {filterItems.map((item) => (
              <button
                key={item.key}
                type="button"
                onClick={() => setFilter(item.key)}
                className={cn(
                  'cursor-pointer rounded-md px-2 py-1 text-xs transition-colors',
                  filter === item.key
                    ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                    : 'bg-muted text-muted-foreground hover:text-foreground',
                )}
              >
                {item.label}
              </button>
            ))}
          </div>
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={onRefresh}
            aria-label="刷新群文件"
            className="text-muted-foreground hover:text-foreground"
          >
            <RefreshCw
              className={cn('size-3.5', refreshing && 'animate-spin motion-reduce:animate-none')}
            />
          </Button>
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {visible.length === 0 ? (
          <EmptyState
            compact
            title="暂无群文件"
            description="成员上传的附件与 AI 交付物将归集于此"
          />
        ) : (
          <div className="flex flex-col gap-2.5">
            {visible.map((item) => {
              const isPrivate = item.visibility === 'private_to_trigger';
              const isExpanded = expandedFileId === item.id;
              const isMine =
                currentUserId !== undefined &&
                (item.visible_to_user_id === currentUserId ||
                  item.producer_user_id === currentUserId);
              const privateLabel =
                currentUserId !== undefined && item.visible_to_user_id === currentUserId
                  ? '仅你可见'
                  : `仅${(item.visible_to_user_id && memberNameMap.get(item.visible_to_user_id)) || '发起人'}可见`;

              return (
                <div
                  key={item.id}
                  className={cn(
                    'flex flex-col gap-2 rounded-xl border p-3 transition-colors',
                    isPrivate
                      ? 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)]/60'
                      : isExpanded
                        ? 'border-[var(--nw-primary-border)] bg-card'
                        : 'border-border bg-card',
                  )}
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2.5">
                      <span
                        className={cn(
                          'inline-flex size-8 shrink-0 items-center justify-center rounded-lg',
                          isPrivate
                            ? 'bg-[var(--nw-private-bg)] text-[var(--nw-private)]'
                            : 'bg-muted',
                        )}
                      >
                        {isPrivate ? (
                          <Lock className="size-4" />
                        ) : (
                          <FileTypeIcon name={item.filename} size={16} />
                        )}
                      </span>
                      <div className="flex min-w-0 flex-col gap-0.5">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className="truncate text-sm font-medium text-foreground">
                            {item.filename}
                          </span>
                          {(item.version_count ?? 1) > 1 ? (
                            <button
                              type="button"
                              onClick={() =>
                                setExpandedFileId((prev) => (prev === item.id ? null : item.id))
                              }
                              className="inline-flex cursor-pointer items-center gap-0.5 rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 py-0.5 text-[11px] font-medium text-[var(--nw-type-accent)]"
                            >
                              <span>v{item.version_no}</span>
                              <ChevronDown
                                className={cn(
                                  'size-3 transition-transform',
                                  isExpanded && 'rotate-180',
                                )}
                              />
                            </button>
                          ) : (
                            <Badge variant="outline" className="bg-muted text-muted-foreground">
                              v{item.version_no}
                            </Badge>
                          )}
                          {isPrivate && (
                            <Badge
                              variant="outline"
                              className="border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] text-[var(--nw-private)]"
                            >
                              {privateLabel}
                            </Badge>
                          )}
                          {item.source_type === 'automation_generated' && (
                            <Badge
                              variant="outline"
                              className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]"
                            >
                              自动任务
                            </Badge>
                          )}
                        </div>
                        <span className="truncate text-xs text-muted-foreground">
                          {item.producer_name} · {formatBytes(item.byte_size)} ·{' '}
                          {formatTime(item.created_at)}
                        </span>
                      </div>
                    </div>

                    <div className="flex shrink-0 items-center gap-1">
                      {isPrivate && isMine && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="xs"
                          onClick={() => void handlePublish(item)}
                          className="gap-1 text-[var(--nw-private)] hover:text-[var(--nw-private)]"
                        >
                          <Globe className="size-3" />
                          公开
                        </Button>
                      )}
                      {!isPrivate && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="xs"
                          onClick={() => onReference(item)}
                          className="text-muted-foreground hover:text-foreground"
                        >
                          引用
                        </Button>
                      )}
                      {item.run_id && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="xs"
                          onClick={() => onOpenRun(item.run_id!, item.producer_name)}
                          className="text-muted-foreground hover:text-foreground"
                        >
                          溯源
                        </Button>
                      )}
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        onClick={() => onPreview(spaceFileToRef(item))}
                        className="text-[var(--nw-type-accent)] hover:text-[var(--nw-type-accent)]"
                      >
                        预览
                      </Button>
                      {(canManage || isMine) && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-xs"
                          aria-label={`移除 ${item.filename}`}
                          onClick={() => void handleDelete(item)}
                          className="size-6 text-muted-foreground hover:text-[var(--nw-error)]"
                        >
                          <Trash2 className="size-3" />
                        </Button>
                      )}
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
    <div className="flex flex-col gap-1.5 border-t border-border pt-2">
      {isPending ? (
        <span className="text-xs text-muted-foreground">正在加载版本记录…</span>
      ) : versions.length === 0 ? (
        <span className="text-xs text-muted-foreground">暂无历史版本记录</span>
      ) : (
        versions.map((ver) => {
          const isCurrent = ver.version_no === file.version_no;
          return (
            <div
              key={ver.id}
              className="flex items-center justify-between gap-2 text-xs text-muted-foreground"
            >
              <span className={cn('min-w-0 truncate', isCurrent && 'font-medium text-foreground')}>
                v{ver.version_no} · {formatTime(ver.created_at)}
                {ver.change_summary ? ` ${ver.change_summary}` : ` ${ver.producer_name}`}
              </span>
              {isCurrent ? (
                <span className="shrink-0 font-medium text-[var(--nw-type-accent)]">当前版本</span>
              ) : (
                <button
                  type="button"
                  onClick={() => onPreviewVersion(ver)}
                  className="shrink-0 cursor-pointer text-muted-foreground hover:text-foreground"
                >
                  查看旧版
                </button>
              )}
            </div>
          );
        })
      )}
    </div>
  );
}
