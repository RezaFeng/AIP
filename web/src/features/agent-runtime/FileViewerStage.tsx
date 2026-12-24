import { setDefaultFileViewerAssetBaseUrl } from '@file-viewer/core';
import liteRenderers from '@file-viewer/preset-lite';
import officeRenderers from '@file-viewer/preset-office';
import {
  FileViewer,
  useFileViewerState,
  type FileViewerHandle,
  type ViewerOptions,
} from '@file-viewer/react';
import {
  AlertTriangle,
  ChevronDown,
  ChevronUp,
  Maximize,
  MessageSquarePlus,
  Minimize,
  Search,
  X,
  ZoomIn,
  ZoomOut,
} from 'lucide-react';
import { useEffect, useRef, useState, type ReactNode, type RefObject } from 'react';
import type { FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { detectPreviewFormat } from './annotationCapture';
import {
  ArtifactAnnotationOverlay,
  type AnnotationOverlayHandle,
} from './ArtifactAnnotationOverlay';
import { isDocxFile } from './filePreviewPrefetch';
import { ensureOfficeFontsForDocxNames } from './officeFonts';

// Worker / WASM / 字体由 assets:viewer 安装在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

const extensionOf = (name: string) => name.split('.').pop()?.toUpperCase() ?? '';
/** 表格底部有工作表标签栏，缩放控件需上移避让。 */
const isSpreadsheet = (name: string) => /\.(xlsx?|xlsm|csv|tsv|ods)$/i.test(name);

const filteredOfficeRenderers = {
  ...officeRenderers,
  renderers: officeRenderers.renderers.filter(
    (renderer) => (renderer.definitions?.length ?? 0) > 0,
  ),
};

/** 预览器自带的工具栏全部关闭，由悬浮控件统一提供缩放、搜索与下载。 */
const viewerOptions: ViewerOptions = {
  // 显式注册渲染器（不用 vite 插件自动发现：其包解析在 WSL /mnt 盘上极慢）
  preset: [filteredOfficeRenderers, liteRenderers],
  autoRenderers: false,
  theme: 'light',
  locale: 'zh-CN',
  toolbar: false,
  search: true,
  docx: {
    worker: false,
    awaitLayout: false,
    reviewMode: 'final',
    progressive: false,
    renderYieldEveryMs: 0,
  },
  pdf: { toolbar: false, zoomToolbar: false },
  image: { rotation: false },
};

export const PREVIEW_DOCK_SURFACE = 'bg-background/95 shadow-[var(--nw-floating-shadow)]';

interface FileViewerStageProps {
  source: Blob;
  file: FileRef;
  annotationScope?: string;
  stage: RefObject<HTMLDivElement | null>;
  download: ReactNode;
  onRetry: () => void;
}

export function FileViewerStage({
  source,
  file: ref,
  annotationScope,
  stage,
  download,
  onRetry,
}: FileViewerStageProps) {
  const [file] = useState(() => new File([source], ref.filename, { type: ref.media_type }));
  const viewer = useRef<FileViewerHandle>(null);
  const annotationRef = useRef<AnnotationOverlayHandle>(null);
  const { state, onStateChange } = useFileViewerState();
  const [searching, setSearching] = useState(false);
  const fullscreen = useFullscreen(stage);
  const zoom = state.zoom;
  const format = detectPreviewFormat(ref.filename, ref.media_type);

  useEffect(() => {
    const el = stage.current;
    if (!el || !isDocxFile(ref.filename)) return;
    const onDocxFonts = (event: Event) => {
      const detail = (event as CustomEvent<{ fonts?: string[] }>).detail;
      if (Array.isArray(detail?.fonts)) {
        ensureOfficeFontsForDocxNames(detail.fonts);
      }
    };
    el.addEventListener('nw-docx-fonts', onDocxFonts);
    return () => el.removeEventListener('nw-docx-fonts', onDocxFonts);
  }, [ref.filename, stage]);

  return (
    <>
      <FileViewer
        ref={viewer}
        className="h-full"
        file={file}
        options={viewerOptions}
        onStateChange={onStateChange}
      />

      {state.error !== null && (
        <div className="absolute inset-0 z-[1] flex items-center justify-center bg-[var(--nw-canvas-bg)]">
          <EmptyState
            icon={<AlertTriangle className="size-6 text-[var(--nw-warning)]" />}
            title="文件预览失败"
            description="可重新加载，或下载原件查看"
            action={
              <Button type="button" variant="outline" onClick={onRetry}>
                重新加载
              </Button>
            }
          />
        </div>
      )}

      {searching && (
        <SearchBox
          total={state.search?.total ?? 0}
          index={state.search?.currentIndex ?? -1}
          onSearch={(query) =>
            query ? viewer.current?.searchDocument(query) : viewer.current?.clearDocumentSearch()
          }
          onPrevious={() => viewer.current?.previousSearchResult()}
          onNext={() => viewer.current?.nextSearchResult()}
          onClose={() => {
            viewer.current?.clearDocumentSearch();
            setSearching(false);
          }}
        />
      )}

      <ArtifactAnnotationOverlay
        file={ref}
        format={format}
        scope={annotationScope}
        stageRef={stage}
        viewerRef={viewer}
        viewerReady={state.ready}
        controlRef={annotationRef}
      />

      <div
        className={cn(
          'absolute top-1/2 right-4 z-[2] flex -translate-y-1/2 flex-col items-center gap-1 rounded-full p-2',
          PREVIEW_DOCK_SURFACE,
        )}
      >
        {state.ready && annotationScope && format === 'pdf' && (
          <FloatButton
            title="批注当前页"
            onClick={() => annotationRef.current?.openCurrentPage()}
          >
            <MessageSquarePlus className="size-[18px]" />
          </FloatButton>
        )}
        {state.ready && annotationScope && format === 'pptx' && (
          <FloatButton
            title="批注当前幻灯片"
            onClick={() => annotationRef.current?.openCurrentSlide()}
          >
            <MessageSquarePlus className="size-[18px]" />
          </FloatButton>
        )}
        {state.ready && annotationScope && format === 'spreadsheet' && (
          <FloatButton
            title="批注表格区域"
            onClick={() => annotationRef.current?.openSpreadsheetRange()}
          >
            <MessageSquarePlus className="size-[18px]" />
          </FloatButton>
        )}
        {state.ready && (
          <FloatButton title="搜索" active={searching} onClick={() => setSearching(!searching)}>
            <Search className="size-[18px]" />
          </FloatButton>
        )}
        {download}
      </div>

      {state.ready && (
        <div
          className={cn(
            'absolute right-4 z-[2] flex h-11 items-center gap-0.5 rounded-full pr-2 pl-4',
            isSpreadsheet(file.name) ? 'bottom-15' : 'bottom-4',
            PREVIEW_DOCK_SURFACE,
          )}
        >
          <span className="pr-2 text-xs font-semibold tracking-wider text-muted-foreground">
            {extensionOf(file.name)}
          </span>
          {zoom && (
            <>
              <span className="mx-1 h-[18px] w-px bg-border" />
              <FloatButton
                title="缩小"
                disabled={!zoom.canZoomOut}
                onClick={() => viewer.current?.zoomOut()}
              >
                <ZoomOut className="size-[17px]" />
              </FloatButton>
              <Tooltip>
                <TooltipTrigger
                  render={
                    <button
                      type="button"
                      disabled={!zoom.canReset}
                      onClick={() => viewer.current?.resetZoom()}
                      className="h-[30px] min-w-12 cursor-pointer rounded px-1 text-xs text-foreground tabular-nums transition-colors hover:bg-muted disabled:cursor-default disabled:hover:bg-transparent"
                    />
                  }
                >
                  {Math.round(zoom.scale * 100)}%
                </TooltipTrigger>
                <TooltipContent>恢复 100%</TooltipContent>
              </Tooltip>
              <FloatButton
                title="放大"
                disabled={!zoom.canZoomIn}
                onClick={() => viewer.current?.zoomIn()}
              >
                <ZoomIn className="size-[17px]" />
              </FloatButton>
            </>
          )}
          <span className="mx-1 h-[18px] w-px bg-border" />
          <FloatButton title={fullscreen.active ? '退出全屏' : '全屏'} onClick={fullscreen.toggle}>
            {fullscreen.active ? <Minimize className="size-4" /> : <Maximize className="size-4" />}
          </FloatButton>
        </div>
      )}
    </>
  );
}

interface FloatButtonProps {
  title: string;
  active?: boolean;
  disabled?: boolean;
  onClick: () => void;
  children: ReactNode;
}

export function FloatButton({ title, active, disabled, onClick, children }: FloatButtonProps) {
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant={active ? 'secondary' : 'ghost'}
            size="icon-sm"
            disabled={disabled}
            aria-label={title}
            onClick={onClick}
            className={cn('rounded-full', active && 'bg-[var(--nw-primary-subtle)] text-primary')}
          />
        }
      >
        {children}
      </TooltipTrigger>
      <TooltipContent side="left">{title}</TooltipContent>
    </Tooltip>
  );
}

interface SearchBoxProps {
  total: number;
  index: number;
  onSearch: (query: string) => void;
  onPrevious: () => void;
  onNext: () => void;
  onClose: () => void;
}

function SearchBox({ total, index, onSearch, onPrevious, onNext, onClose }: SearchBoxProps) {
  const inputRef = useRef<HTMLInputElement>(null);
  useEffect(() => inputRef.current?.focus(), []);

  return (
    <div
      className={cn(
        'absolute top-4 right-4 z-[2] flex h-11 w-[min(340px,calc(100%-32px))] items-center gap-1 rounded-full px-3',
        PREVIEW_DOCK_SURFACE,
      )}
    >
      <Search className="size-3.5 shrink-0 text-[var(--nw-text-tertiary)]" />
      <Input
        ref={inputRef}
        type="text"
        placeholder="搜索文档"
        aria-label="搜索文档"
        onChange={(event) => onSearch(event.target.value.trim())}
        onKeyDown={(event) => {
          if (event.key === 'Enter') {
            if (event.shiftKey) onPrevious();
            else onNext();
          } else if (event.key === 'Escape') {
            onClose();
          }
        }}
        className="h-7 min-w-0 flex-1 border-0 bg-transparent px-1 shadow-none focus-visible:ring-0"
      />
      <span className="min-w-9 shrink-0 text-center text-xs text-[var(--nw-text-tertiary)] tabular-nums">
        {total ? `${index + 1}/${total}` : '0/0'}
      </span>
      <Button
        type="button"
        variant="ghost"
        size="icon-xs"
        disabled={!total}
        onClick={onPrevious}
        aria-label="上一个"
      >
        <ChevronUp className="size-4" />
      </Button>
      <Button
        type="button"
        variant="ghost"
        size="icon-xs"
        disabled={!total}
        onClick={onNext}
        aria-label="下一个"
      >
        <ChevronDown className="size-4" />
      </Button>
      <Button type="button" variant="ghost" size="icon-xs" onClick={onClose} aria-label="关闭搜索">
        <X className="size-4" />
      </Button>
    </div>
  );
}

/** 预览区域全屏：跟随浏览器全屏状态（含 Esc 退出）。 */
function useFullscreen(target: RefObject<HTMLElement | null>) {
  const [active, setActive] = useState(false);
  useEffect(() => {
    const sync = () => setActive(document.fullscreenElement === target.current);
    document.addEventListener('fullscreenchange', sync);
    return () => document.removeEventListener('fullscreenchange', sync);
  }, [target]);
  const toggle = () => (active ? document.exitFullscreen() : target.current?.requestFullscreen());
  return { active, toggle };
}
