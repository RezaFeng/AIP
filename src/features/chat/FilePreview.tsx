import { setDefaultFileViewerAssetBaseUrl } from '@file-viewer/core';
import liteRenderers from '@file-viewer/preset-lite';
import officeRenderers from '@file-viewer/preset-office';
import {
  FileViewer,
  useFileViewerState,
  type FileViewerHandle,
  type ViewerOptions,
} from '@file-viewer/react';
import { useQuery } from '@tanstack/react-query';
import {
  AlertTriangle,
  ChevronDown,
  ChevronUp,
  Download,
  LoaderCircle,
  Maximize,
  Minimize,
  Search,
  X,
  ZoomIn,
  ZoomOut,
} from 'lucide-react';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { artifactApi, type FileRef } from '@/api/chat';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { Markdown } from './Markdown';

// Worker / WASM / 字体由 assets:viewer 安装在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

const OFFICE_FONTS_LINK_ID = 'nw-office-fonts';
let officeFontsObserver: MutationObserver | null = null;

/**
 * 按需在宿主页 Light DOM 注入自托管公文字体表（穿透 Shadow DOM 与 PDF Canvas），
 * 并确保其顺序始终位于 PDF 渲染器动态追加的 Noto Sans SC 回退样式之后，避免已托管公文字体被覆盖为黑体。
 */
function ensureOfficeFontsStylesheet() {
  const head = document.head;
  if (!head) return;

  let link = document.getElementById(OFFICE_FONTS_LINK_ID) as HTMLLinkElement | null;
  if (!link) {
    link = document.createElement('link');
    link.id = OFFICE_FONTS_LINK_ID;
    link.rel = 'stylesheet';
    link.href = `${import.meta.env.BASE_URL}office-fonts/fonts.css`;
    head.appendChild(link);
  }

  if (!officeFontsObserver) {
    officeFontsObserver = new MutationObserver((mutations) => {
      const current = document.getElementById(OFFICE_FONTS_LINK_ID);
      if (!current || current === head.lastElementChild) return;
      const hasPdfFallback = mutations.some((mutation) =>
        Array.from(mutation.addedNodes).some(
          (node) =>
            node instanceof HTMLStyleElement &&
            node.dataset.fileViewerPdfCjkFallbackFamily !== undefined,
        ),
      );
      if (hasPdfFallback) {
        head.appendChild(current);
      }
    });
    officeFontsObserver.observe(head, { childList: true });
  }
}

const isMarkdown = (name: string) => /\.(md|markdown)$/i.test(name);
const extensionOf = (name: string) => name.split('.').pop()?.toUpperCase() ?? '';
/** 表格底部有工作表标签栏，缩放控件需上移避让。 */
const isSpreadsheet = (name: string) => /\.(xlsx?|xlsm|csv|tsv|ods)$/i.test(name);

/** 预览器自带的工具栏全部关闭，由悬浮控件统一提供缩放、搜索与下载。 */
const viewerOptions: ViewerOptions = {
  // 显式注册渲染器（不用 vite 插件自动发现：其包解析在 WSL /mnt 盘上极慢）
  preset: [officeRenderers, liteRenderers],
  autoRenderers: false,
  theme: 'light',
  locale: 'zh-CN',
  toolbar: false,
  search: true,
  docx: {
    worker: false,
    awaitLayout: false,
  },
  pdf: { toolbar: false, zoomToolbar: false },
  image: { rotation: false },
};

const DOCK_SURFACE = 'bg-background/92 shadow-[var(--nw-floating-shadow)] backdrop-blur-md';

interface Props {
  file: FileRef;
  onDownload: (file: FileRef) => void;
}

/** 会话文件预览：带鉴权取回原件后在浏览器内渲染；Markdown 复用对话中的渲染以保持样式一致。 */
export function FilePreview({ file, onDownload }: Props) {
  const stage = useRef<HTMLDivElement>(null);
  useEffect(() => {
    ensureOfficeFontsStylesheet();
  }, []);
  // 每次重试都重新挂载预览器并生成新的 File，避免沿用已失效的数据
  const [attempt, setAttempt] = useState(0);
  const source = useQuery({
    queryKey: ['artifact-file', file.artifact_id],
    queryFn: async () => {
      const blob = await artifactApi.download(file.artifact_id);
      return { blob, text: isMarkdown(file.filename) ? await blob.text() : undefined };
    },
    staleTime: Infinity,
  });

  const download = (
    <FloatButton title="下载" onClick={() => onDownload(file)}>
      <Download className="size-[18px]" />
    </FloatButton>
  );

  if (source.isPending) {
    return (
      <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
        <LoaderCircle
          className="size-6 animate-spin text-primary motion-reduce:animate-pulse"
          aria-label="加载中"
        />
      </div>
    );
  }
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
    <div ref={stage} className="relative h-full min-h-0 overflow-hidden bg-[var(--nw-canvas-bg)]">
      {source.data.text === undefined ? (
        <DocumentView
          key={`${file.artifact_id}-${attempt}`}
          source={source.data.blob}
          file={file}
          stage={stage}
          download={download}
          onRetry={() => setAttempt((n) => n + 1)}
        />
      ) : (
        <>
          <div className="h-full overflow-y-auto bg-background py-6 pr-18 pl-6">
            <Markdown content={source.data.text} streaming={false} />
          </div>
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

interface DocumentViewProps {
  source: Blob;
  file: FileRef;
  stage: React.RefObject<HTMLDivElement | null>;
  download: ReactNode;
  onRetry: () => void;
}

function DocumentView({ source, file: ref, stage, download, onRetry }: DocumentViewProps) {
  const [file] = useState(() => new File([source], ref.filename, { type: ref.media_type }));
  const viewer = useRef<FileViewerHandle>(null);
  const { state, onStateChange } = useFileViewerState();
  const [searching, setSearching] = useState(false);
  const fullscreen = useFullscreen(stage);
  const zoom = state.zoom;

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

      <div
        className={cn(
          'absolute top-1/2 right-4 z-[2] flex -translate-y-1/2 flex-col items-center gap-1 rounded-full p-2',
          DOCK_SURFACE,
        )}
      >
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
            DOCK_SURFACE,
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

function FloatButton({ title, active, disabled, onClick, children }: FloatButtonProps) {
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
        DOCK_SURFACE,
      )}
    >
      <Search className="size-3.5 shrink-0 text-[var(--nw-text-tertiary)]" />
      <input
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
        className="min-w-0 flex-1 bg-transparent text-sm text-foreground outline-none placeholder:text-muted-foreground"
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
function useFullscreen(target: React.RefObject<HTMLElement | null>) {
  const [active, setActive] = useState(false);
  useEffect(() => {
    const sync = () => setActive(document.fullscreenElement === target.current);
    document.addEventListener('fullscreenchange', sync);
    return () => document.removeEventListener('fullscreenchange', sync);
  }, [target]);
  const toggle = () => (active ? document.exitFullscreen() : target.current?.requestFullscreen());
  return { active, toggle };
}
