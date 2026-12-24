import { Highlighter, X } from 'lucide-react';
import { memo, useMemo } from 'react';
import type { ArtifactAnnotationOut, FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Badge } from '@/components/ui/badge';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import {
  annotationFileRef,
  formatAnnotationLocator,
  groupAnnotationsByFile,
  useAnnotationDraftStore,
  useScopeDraftAnnotations,
} from './annotationDraftStore';
import { useChatActions } from './chatContext';

interface ArtifactAnnotationsCardProps {
  annotations: ArtifactAnnotationOut[];
  annotationScope?: string;
  align?: 'start' | 'end';
  className?: string;
}

/** 消息时间线内的批注卡片：按文件分组展示定位徽章、引用原文与修订说明，点击可回跳预览区。 */
export const ArtifactAnnotationsCard = memo(function ArtifactAnnotationsCard({
  annotations,
  annotationScope,
  align = 'start',
  className,
}: ArtifactAnnotationsCardProps) {
  const { previewFile } = useChatActions();
  const requestJump = useAnnotationDraftStore((s) => s.requestJump);
  const groups = useMemo(() => groupAnnotationsByFile(annotations), [annotations]);

  if (groups.length === 0) return null;

  const handleOpen = (item: ArtifactAnnotationOut) => {
    const file: FileRef = annotationFileRef(item);
    requestJump({
      artifactId: item.artifact_id,
      filename: item.filename,
      scope: annotationScope,
      target: {
        kind: item.kind,
        locator: item.locator,
        quote: item.quote,
        prefix: item.prefix,
        suffix: item.suffix,
      },
    });
    previewFile(file, annotationScope ? { scope: annotationScope } : undefined);
  };

  return (
    <div
      data-slot="artifact-annotations-card"
      className={cn(
        'flex w-full max-w-[88%] flex-col gap-2 md:max-w-[80%]',
        align === 'end' ? 'items-end' : 'items-start',
        className,
      )}
    >
      {groups.map((group) => (
        <div
          key={group.artifactId}
          className="w-full max-w-lg overflow-hidden rounded-xl border border-[var(--nw-primary-border)] bg-card text-left shadow-xs"
        >
          <div className="flex items-center gap-2 border-b border-border bg-[var(--nw-surface-muted)] px-3 py-2">
            <FileTypeIcon name={group.filename} size={14} />
            <span className="min-w-0 flex-1 truncate text-xs font-medium text-foreground">
              {group.filename}
            </span>
            <Badge
              variant="outline"
              className="shrink-0 rounded-full border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 py-0 text-xs font-normal text-[var(--nw-type-accent)] tabular-nums"
            >
              {group.items.length} 处批注
            </Badge>
          </div>
          <div className="divide-y divide-border">
            {group.items.map((item, idx) => {
              const locatorLabel = formatAnnotationLocator(item);
              const quote = item.quote?.trim();
              return (
                <div
                  key={`${group.artifactId}-${idx}`}
                  role="button"
                  tabIndex={0}
                  onClick={() => handleOpen(item)}
                  onKeyDown={(e) => {
                    if ((e.key === 'Enter' || e.key === ' ') && e.target === e.currentTarget) {
                      e.preventDefault();
                      handleOpen(item);
                    }
                  }}
                  className="flex w-full cursor-pointer flex-col gap-1 px-3 py-2 text-left transition-colors hover:bg-[var(--nw-primary-subtle)]/35 focus-visible:bg-[var(--nw-primary-subtle)]/40 focus-visible:outline-none"
                >
                  {locatorLabel && (
                    <div className="flex items-center gap-1.5">
                      <Badge
                        variant="outline"
                        className="rounded-sm border-border bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                      >
                        {locatorLabel}
                      </Badge>
                      <span className="text-xs text-[var(--nw-text-tertiary)]">点击定位</span>
                    </div>
                  )}
                  {quote && (
                    <Tooltip>
                      <TooltipTrigger
                        render={
                          <p className="line-clamp-2 border-l-2 border-[var(--nw-primary-border)] pl-2 text-xs text-muted-foreground" />
                        }
                      >
                        {quote}
                      </TooltipTrigger>
                      <TooltipContent
                        side="top"
                        align="start"
                        className="max-w-md px-3 py-2 text-left text-pretty"
                      >
                        <div className="max-h-60 overflow-y-auto break-words whitespace-pre-wrap leading-relaxed">
                          {quote}
                        </div>
                      </TooltipContent>
                    </Tooltip>
                  )}
                  <p className="text-ui break-words whitespace-pre-wrap text-foreground">
                    {item.comment}
                  </p>
                </div>
              );
            })}
          </div>
        </div>
      ))}
    </div>
  );
});

interface AnnotationDraftChipsProps {
  scope?: string;
  className?: string;
}

/** 输入框上方待发送批注文件芯片：按文件聚合计数，点击回跳预览，点 × 清空该文件待发批注。 */
export const AnnotationDraftChips = memo(function AnnotationDraftChips({
  scope,
  className,
}: AnnotationDraftChipsProps) {
  const drafts = useScopeDraftAnnotations(scope);
  const removeFileDrafts = useAnnotationDraftStore((s) => s.removeFileDrafts);
  const requestJump = useAnnotationDraftStore((s) => s.requestJump);
  const { previewFile } = useChatActions();
  const groups = useMemo(() => groupAnnotationsByFile(drafts), [drafts]);

  if (!scope || groups.length === 0) return null;

  return (
    <div
      data-slot="annotation-draft-chips"
      className={cn('mb-2 flex flex-wrap items-center gap-1.5', className)}
    >
      <span className="inline-flex items-center gap-1 text-xs text-muted-foreground">
        <Highlighter className="size-3.5 text-primary" aria-hidden="true" />
        已暂存批注
      </span>
      {groups.map((group) => {
        const first = group.items[0];
        return (
          <div
            key={group.artifactId}
            className="inline-flex max-w-full items-center gap-1 rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] py-0.5 pr-1 pl-2 text-xs text-[var(--nw-type-accent)]"
          >
            <button
              type="button"
              onClick={() => {
                requestJump({
                  artifactId: first.artifact_id,
                  filename: first.filename,
                  scope,
                  openDraftId: first.id,
                  target: {
                    kind: first.kind,
                    locator: first.locator,
                    quote: first.quote,
                    prefix: first.prefix,
                    suffix: first.suffix,
                  },
                });
                previewFile(annotationFileRef(first), { scope });
              }}
              className="inline-flex min-w-0 cursor-pointer items-center gap-1.5 hover:underline"
              title={`打开「${group.filename}」查看批注`}
            >
              <FileTypeIcon name={group.filename} size={13} />
              <span className="max-w-40 truncate font-medium">{group.filename}</span>
              <span className="shrink-0 opacity-80 tabular-nums">{group.items.length} 处</span>
            </button>
            <button
              type="button"
              aria-label={`移除「${group.filename}」的待发送批注`}
              onClick={() => removeFileDrafts(scope, group.artifactId)}
              className="inline-flex size-4 shrink-0 cursor-pointer items-center justify-center rounded-full opacity-75 transition-opacity hover:bg-background/70 hover:opacity-100"
            >
              <X className="size-3" />
            </button>
          </div>
        );
      })}
    </div>
  );
});
