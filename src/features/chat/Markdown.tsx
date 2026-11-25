import {
  StreamdownTextPrimitive,
  type StreamdownTextComponents,
} from '@assistant-ui/react-streamdown';
import { cjk } from '@streamdown/cjk';
import { code } from '@streamdown/code';
import { lazy, Suspense, type ComponentPropsWithoutRef } from 'react';
import {
  defaultComponents,
  Streamdown,
  useIsCodeFenceIncomplete,
  type ExtraProps,
  type StreamdownTranslations,
} from 'streamdown';
import { Skeleton } from '@/components/ui/skeleton';

const MermaidBlock = lazy(() =>
  import('./MermaidBlock').then((m) => ({ default: m.MermaidBlock })),
);

const plugins = { code, cjk };
const shikiTheme: [string, string] = ['github-light', 'github-light'];
const controls = { code: true, table: true } as const;
const linkSafety = { enabled: false } as const;

const streamdownTranslations: Partial<StreamdownTranslations> = {
  close: '关闭',
  copied: '已复制',
  copyCode: '复制代码',
  copyLink: '复制链接',
  copyTable: '复制表格',
  copyTableAsCsv: '复制为 CSV',
  copyTableAsMarkdown: '复制为 Markdown',
  copyTableAsTsv: '复制为 TSV',
  downloadFile: '下载代码',
  downloadImage: '下载图片',
  downloadTable: '下载表格',
  downloadTableAsCsv: '下载为 CSV',
  downloadTableAsMarkdown: '下载为 Markdown',
  exitFullscreen: '退出全屏',
  imageNotAvailable: '图片不可用',
  openExternalLink: '打开外部链接',
  openLink: '打开链接',
  resetView: '重置视图',
  viewFullscreen: '全屏查看',
  zoomIn: '放大',
  zoomOut: '缩小',
};

type CodeProps = ComponentPropsWithoutRef<'code'> &
  ExtraProps & {
    'data-block'?: unknown;
  };
type LinkProps = ComponentPropsWithoutRef<'a'> & ExtraProps;

const DefaultCode = defaultComponents.code;

function withoutNode<T extends Record<string, unknown>>(props: T): Omit<T, 'node'> {
  const copy = { ...props };
  delete copy.node;
  return copy;
}

function CodeWithMermaid({ className, children, ...props }: CodeProps) {
  const isIncomplete = useIsCodeFenceIncomplete();
  const isBlock = 'data-block' in props;
  const isMermaid = isBlock && className?.includes('language-mermaid');

  if (isMermaid) {
    if (isIncomplete) {
      return <Skeleton className="my-3 h-40 w-full rounded-lg" />;
    }
    return (
      <Suspense fallback={<Skeleton className="my-3 h-40 w-full rounded-lg" />}>
        <MermaidBlock source={String(children ?? '').replace(/\n$/, '')} />
      </Suspense>
    );
  }

  return (
    <DefaultCode className={className} {...props}>
      {children}
    </DefaultCode>
  );
}

function ExternalLink({ children, ...props }: LinkProps) {
  return (
    <a {...withoutNode(props)} target="_blank" rel="noopener noreferrer">
      {children}
    </a>
  );
}

const components: StreamdownTextComponents = {
  code: CodeWithMermaid as StreamdownTextComponents['code'],
  a: ExternalLink as StreamdownTextComponents['a'],
};

interface Props {
  content: string;
  streaming: boolean;
}

/** 独立 Markdown 渲染器，供工作区等脱离 MessagePrimitive 上下文的区域复用。 */
export function Markdown({ content, streaming }: Props) {
  return (
    <div className="nw-markdown">
      <Streamdown
        plugins={plugins}
        shikiTheme={shikiTheme}
        controls={controls}
        linkSafety={linkSafety}
        translations={streamdownTranslations}
        codeBlockMaxHeight={480}
        isAnimating={streaming}
        components={components}
      >
        {content}
      </Streamdown>
    </div>
  );
}

/** 对话气泡内绑定 assistant-ui 消息文本分片的流式 Markdown 渲染器。 */
export function ChatMarkdownText() {
  return (
    <StreamdownTextPrimitive
      containerClassName="nw-markdown"
      plugins={plugins}
      shikiTheme={shikiTheme}
      controls={controls}
      linkSafety={linkSafety}
      translations={streamdownTranslations}
      codeBlockMaxHeight={480}
      components={components}
      smooth
    />
  );
}
