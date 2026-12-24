import { useQuery } from '@tanstack/react-query';
import { AlertTriangle, Download, LoaderCircle } from 'lucide-react';
import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import type { FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { detectPreviewFormat } from './annotationCapture';
import { useScopeDraftAnnotations } from './annotationDraftStore';
import { ArtifactAnnotationOverlay } from './ArtifactAnnotationOverlay';
import { artifactFileQueryOptions, isDocxFile, needsAllOfficeFonts } from './filePreviewPrefetch';
import { Markdown } from './Markdown';
import { ensureAllOfficeFonts, ensureOfficeFonts } from './officeFonts';

const FileViewerStage = lazy(() =>
  import('./FileViewerStage').then((m) => ({ default: m.FileViewerStage })),
);

const DOCK_SURFACE = 'bg-background/95 shadow-[var(--nw-floating-shadow)]';

interface Props {
  file: FileRef;
  annotationScope?: string;
  onDownload: (file: FileRef) => void;
}

function PreviewSpinner() {
  return (
    <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
      <LoaderCircle
        className="size-6 animate-spin text-primary motion-reduce:animate-pulse"
        aria-label="加载中"
      />
    </div>
  );
}

/** 会话文件预览：带鉴权取回原件后按需渲染；Markdown 不加载重型办公预览引擎。 */
export function FilePreview({ file, annotationScope, onDownload }: Props) {
  const stage = useRef<HTMLDivElement>(null);
  // 每次重试都重新挂载预览器并生成新的 File，避免沿用已失效的数据
  const [attempt, setAttempt] = useState(0);
  const source = useQuery(artifactFileQueryOptions(file));
  const drafts = useScopeDraftAnnotations(annotationScope);
  const hasBinaryData = Boolean(source.data && source.data.text === undefined);
  const format = detectPreviewFormat(file.filename, file.media_type);

  // 待原件下载完成后再注入字体表，避免 2.74 MB 字体 CSS 在 HTTP/1.1 下抢占原件带宽
  useEffect(() => {
    if (!hasBinaryData) return;
    if (isDocxFile(file.filename)) {
      ensureOfficeFonts(['times-new-roman']);
    } else if (needsAllOfficeFonts(file.filename)) {
      ensureAllOfficeFonts();
    }
  }, [file.filename, hasBinaryData]);

  const download = (
    <Button
      type="button"
      variant="ghost"
      size="icon-sm"
      aria-label="下载"
      title="下载"
      onClick={() => onDownload(file)}
      className="rounded-full"
    >
      <Download className="size-[18px]" />
    </Button>
  );

  if (source.isPending) return <PreviewSpinner />;

  if (source.error) {
    return (
      <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
        <EmptyState
          icon={<AlertTriangle className="size-6 text-[var(--nw-warning)]" />}
          title="文件加载失败"
          description={source.error.message}
          action={
            <Button type="button" variant="outline" onClick={() => void source.refetch()}>
              重试
            </Button>
          }
        />
      </div>
    );
  }

  return (
    <div
      ref={stage}
      data-base-ui-swipe-ignore="x"
      data-swipe-ignore=""
      className="relative h-full min-h-0 overflow-hidden bg-[var(--nw-canvas-bg)]"
    >
      {source.data.text === undefined ? (
        <Suspense fallback={<PreviewSpinner />}>
          <FileViewerStage
            key={`${file.artifact_id}-${attempt}`}
            source={source.data.blob}
            file={file}
            annotationScope={annotationScope}
            stage={stage}
            download={download}
            onRetry={() => setAttempt((n) => n + 1)}
          />
        </Suspense>
      ) : (
        <>
          <div
            className={cn(
              'h-full overflow-y-auto bg-background py-6 pr-18 pl-6',
              drafts.length > 0 && 'pt-18',
            )}
          >
            <Markdown content={source.data.text} streaming={false} />
          </div>
          <ArtifactAnnotationOverlay
            file={file}
            format={format}
            scope={annotationScope}
            stageRef={stage}
            sourceText={source.data.text}
          />
          <div
            className={cn(
              'absolute top-1/2 right-4 z-[2] flex -translate-y-1/2 flex-col items-center gap-1 rounded-full p-2',
              DOCK_SURFACE,
            )}
          >
            {download}
          </div>
        </>
      )}
    </div>
  );
}
