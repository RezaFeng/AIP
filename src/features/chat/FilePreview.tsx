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
import { Button, Input, Result, Spin, Tooltip, type InputRef } from 'antd';
import {
  ChevronDown,
  ChevronUp,
  Download,
  Maximize,
  Minimize,
  Search,
  X,
  ZoomIn,
  ZoomOut,
} from 'lucide-react';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { artifactApi, type FileRef } from '@/api/chat';
import { Markdown } from './Markdown';
import styles from './FilePreview.module.css';

// Worker / WASM / 字体由 assets:viewer 安装在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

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
  pdf: { toolbar: false, zoomToolbar: false },
  image: { rotation: false },
};

interface Props {
  file: FileRef;
  onDownload: (file: FileRef) => void;
}

/** 会话文件预览：带鉴权取回原件后在浏览器内渲染；Markdown 复用对话中的渲染以保持样式一致。 */
export function FilePreview({ file, onDownload }: Props) {
  const stage = useRef<HTMLDivElement>(null);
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
      <Download size={18} />
    </FloatButton>
  );

  if (source.isPending) return <Spin className={styles.center} />;
  if (source.error) {
    return (
      <Result
        status="warning"
        title="文件加载失败"
        subTitle={source.error.message}
        extra={<Button onClick={() => source.refetch()}>重试</Button>}
      />
    );
  }

  return (
    <div ref={stage} className={styles.stage}>
      {source.data.text === undefined ? (
        <DocumentView
          key={attempt}
          source={source.data.blob}
          file={file}
          stage={stage}
          download={download}
          onRetry={() => setAttempt((n) => n + 1)}
        />
      ) : (
        <>
          <div className={styles.markdown}>
            <Markdown content={source.data.text} streaming={false} />
          </div>
          <div className={styles.sideDock}>{download}</div>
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
        className={styles.viewer}
        file={file}
        options={viewerOptions}
        onStateChange={onStateChange}
      />

      {state.error !== null && (
        <Result
          className={styles.failure}
          status="warning"
          title="文件预览失败"
          subTitle="可重新加载，或下载原件查看"
          extra={<Button onClick={onRetry}>重新加载</Button>}
        />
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

      <div className={styles.sideDock}>
        {state.ready && (
          <FloatButton title="搜索" active={searching} onClick={() => setSearching(!searching)}>
            <Search size={18} />
          </FloatButton>
        )}
        {download}
      </div>

      {state.ready && (
        <div className={styles.zoomDock} data-raised={isSpreadsheet(file.name)}>
          <span className={styles.format}>{extensionOf(file.name)}</span>
          {zoom && (
            <>
              <span className={styles.divider} />
              <FloatButton
                title="缩小"
                disabled={!zoom.canZoomOut}
                onClick={() => viewer.current?.zoomOut()}
              >
                <ZoomOut size={17} />
              </FloatButton>
              <Tooltip title="恢复 100%">
                <Button
                  type="text"
                  size="small"
                  className={styles.scale}
                  disabled={!zoom.canReset}
                  onClick={() => viewer.current?.resetZoom()}
                >
                  {Math.round(zoom.scale * 100)}%
                </Button>
              </Tooltip>
              <FloatButton
                title="放大"
                disabled={!zoom.canZoomIn}
                onClick={() => viewer.current?.zoomIn()}
              >
                <ZoomIn size={17} />
              </FloatButton>
            </>
          )}
          <span className={styles.divider} />
          <FloatButton title={fullscreen.active ? '退出全屏' : '全屏'} onClick={fullscreen.toggle}>
            {fullscreen.active ? <Minimize size={16} /> : <Maximize size={16} />}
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
    <Tooltip title={title} placement="left">
      <Button
        shape="circle"
        color={active ? 'primary' : 'default'}
        variant={active ? 'filled' : 'text'}
        icon={children}
        disabled={disabled}
        aria-label={title}
        onClick={onClick}
      />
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
  const input = useRef<InputRef>(null);
  useEffect(() => input.current?.focus(), []);

  return (
    <div className={styles.searchBox}>
      <Input
        ref={input}
        variant="borderless"
        placeholder="搜索文档"
        prefix={<Search size={15} className={styles.searchIcon} />}
        onChange={(event) => onSearch(event.target.value.trim())}
        onPressEnter={(event) => (event.shiftKey ? onPrevious() : onNext())}
        onKeyDown={(event) => event.key === 'Escape' && onClose()}
      />
      <span className={styles.searchCount}>{total ? `${index + 1}/${total}` : '0/0'}</span>
      <Button
        type="text"
        size="small"
        icon={<ChevronUp size={16} />}
        disabled={!total}
        onClick={onPrevious}
        aria-label="上一个"
      />
      <Button
        type="text"
        size="small"
        icon={<ChevronDown size={16} />}
        disabled={!total}
        onClick={onNext}
        aria-label="下一个"
      />
      <Button
        type="text"
        size="small"
        icon={<X size={16} />}
        onClick={onClose}
        aria-label="关闭搜索"
      />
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
