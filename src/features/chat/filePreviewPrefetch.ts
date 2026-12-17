import { queryOptions, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useCallback, useEffect, useRef } from 'react';
import { artifactApi, type FileRef } from '@/api/chat';

const MAX_PREFETCH_BYTES = 20 * 1024 * 1024;
const HOVER_PREFETCH_DELAY_MS = 100;

export const isMarkdownFile = (name: string) => /\.(md|markdown)$/i.test(name);

export const isDocxFile = (name: string) => /\.(docx|docm|dotx|dotm)$/i.test(name);

/** 非 DOCX 的办公文档与 PDF 无法在渲染前预读 OOXML 字体表，按需注入全量 12 套公文字体。 */
export const needsAllOfficeFonts = (name: string) =>
  /\.(pdf|doc|ppt|pptx|xls|xlsx|xlsm|odt|ods|odp|rtf|ofd|wps)$/i.test(name);

export function artifactFileQueryOptions(file: FileRef) {
  return queryOptions({
    queryKey: ['artifact-file', file.artifact_id] as const,
    queryFn: async () => {
      const blob = await artifactApi.download(file.artifact_id);
      return {
        blob,
        text: isMarkdownFile(file.filename) ? await blob.text() : undefined,
      };
    },
    staleTime: Infinity,
  });
}

let previewChunkWarmed = false;
let docxChunkWarmed = false;

/** 幂等预热 FilePreview 与 @file-viewer/docx 子包，消除首次打开 Word 时的动态 chunk 延迟。 */
export function warmPreviewChunks(includeDocx = true) {
  if (!previewChunkWarmed) {
    previewChunkWarmed = true;
    void import('./FilePreview').catch(() => {
      previewChunkWarmed = false;
    });
  }
  if (includeDocx && !docxChunkWarmed) {
    docxChunkWarmed = true;
    void import('@file-viewer/docx').catch(() => {
      docxChunkWarmed = false;
    });
  }
}

/** 在浏览器空闲时预热预览模块，兼容不支持 requestIdleCallback 的环境。 */
export function scheduleIdleWarmPreview(includeDocx = true): () => void {
  if (typeof window === 'undefined') return () => {};
  if (typeof window.requestIdleCallback === 'function') {
    const id = window.requestIdleCallback(() => warmPreviewChunks(includeDocx));
    return () => window.cancelIdleCallback(id);
  }
  const timer = window.setTimeout(() => warmPreviewChunks(includeDocx), 200);
  return () => window.clearTimeout(timer);
}

/** 预取文件二进制到 TanStack Query 缓存并同步预热对应渲染模块；超过 20 MB 不做悬停预取。 */
export function prefetchArtifactFile(queryClient: QueryClient, file: FileRef) {
  if (!file.available) return;
  if ((file.byte_size ?? 0) > MAX_PREFETCH_BYTES) return;
  void queryClient.prefetchQuery(artifactFileQueryOptions(file));
  if (!isMarkdownFile(file.filename)) {
    warmPreviewChunks(isDocxFile(file.filename));
  }
}

/** 供文件列表（.map 内部）共享的悬停防抖预取器：单定时器防鼠标快速扫过时雪崩请求。 */
export function useFilePrefetcher() {
  const queryClient = useQueryClient();
  const timerRef = useRef<number | null>(null);

  const cancel = useCallback(() => {
    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current);
      timerRef.current = null;
    }
  }, []);

  useEffect(() => cancel, [cancel]);

  const onEnter = useCallback(
    (file: FileRef) => {
      if (!file.available) return;
      cancel();
      timerRef.current = window.setTimeout(() => {
        timerRef.current = null;
        prefetchArtifactFile(queryClient, file);
      }, HOVER_PREFETCH_DELAY_MS);
    },
    [cancel, queryClient],
  );

  const onImmediate = useCallback(
    (file: FileRef) => {
      if (!file.available) return;
      cancel();
      prefetchArtifactFile(queryClient, file);
    },
    [cancel, queryClient],
  );

  return { onEnter, onLeave: cancel, onImmediate };
}

/** 供单文件卡片复用的预取事件处理器。 */
export function useFilePrefetchHandlers(file: FileRef) {
  const { onEnter, onLeave, onImmediate } = useFilePrefetcher();
  return {
    onPointerEnter: () => onEnter(file),
    onPointerLeave: onLeave,
    onFocus: () => onImmediate(file),
    onPointerDown: () => onImmediate(file),
  };
}
