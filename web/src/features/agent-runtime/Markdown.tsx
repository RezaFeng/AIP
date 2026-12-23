import { useAuiState } from '@assistant-ui/react';
import {
  escapeCurrencyDollars,
  normalizeMathDelimiters,
  StreamdownTextPrimitive,
  type StreamdownTextComponents,
} from '@assistant-ui/react-streamdown';
import { cjk } from '@streamdown/cjk';
import {
  isValidElement,
  lazy,
  Suspense,
  useContext,
  useEffect,
  useSyncExternalStore,
  type ComponentPropsWithoutRef,
  type ReactNode,
} from 'react';
import {
  CodeBlock,
  CodeBlockDownloadButton,
  defaultComponents,
  defaultRemarkPlugins,
  Streamdown,
  StreamdownContext,
  useIsCodeFenceIncomplete,
  type CodeHighlighterPlugin,
  type ExtraProps,
  type MathPlugin,
  type StreamdownProps,
  type StreamdownTranslations,
} from 'streamdown';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Skeleton } from '@/components/ui/skeleton';
import { MarkdownTable, withoutNode } from './MarkdownTable';

const MermaidBlock = lazy(() =>
  import('./MermaidBlock').then((m) => ({ default: m.MermaidBlock })),
);

type LoadedPlugins = NonNullable<StreamdownProps['plugins']>;

let codePlugin: CodeHighlighterPlugin | undefined;
let mathPlugin: MathPlugin | undefined;
let codeLoading = false;
let mathLoading = false;
let pluginsSnapshot: LoadedPlugins = { cjk };
const pluginListeners = new Set<() => void>();

function notifyPlugins() {
  pluginsSnapshot = {
    cjk,
    ...(codePlugin ? { code: codePlugin } : {}),
    ...(mathPlugin ? { math: mathPlugin } : {}),
  };
  for (const listener of pluginListeners) listener();
}

function subscribePlugins(listener: () => void) {
  pluginListeners.add(listener);
  return () => pluginListeners.delete(listener);
}

const hasCodeFence = (text: string) => text.includes('```') || text.includes('~~~');
const hasMathSyntax = (text: string) =>
  text.includes('$') || text.includes('\\(') || text.includes('\\[');

function ensurePluginsForText(text: string) {
  if (!codePlugin && !codeLoading && hasCodeFence(text)) {
    codeLoading = true;
    void import('@streamdown/code')
      .then((mod) => {
        codePlugin = mod.code;
        notifyPlugins();
      })
      .catch(() => {
        codeLoading = false;
      });
  }
  if (!mathPlugin && !mathLoading && hasMathSyntax(text)) {
    mathLoading = true;
    void Promise.all([import('@streamdown/math'), import('katex/dist/katex.min.css')])
      .then(([mod]) => {
        mathPlugin = mod.createMathPlugin({ singleDollarTextMath: true });
        notifyPlugins();
      })
      .catch(() => {
        mathLoading = false;
      });
  }
}

function useDynamicMarkdownPlugins(text: string): LoadedPlugins {
  const plugins = useSyncExternalStore(subscribePlugins, () => pluginsSnapshot);
  useEffect(() => {
    ensurePluginsForText(text);
  }, [text]);
  return plugins;
}

const shikiTheme: [string, string] = ['github-light', 'github-light'];
const controls = { code: true, table: true } as const;
const linkSafety = { enabled: false } as const;

/** 禁用 GFM 单波浪线删除线（singleTilde: false），避免中文数值区间如 4.5~4.8、2.3万~2.7万 被误判为删除线；标准 ~~删除线~~ 仍正常生效。 */
const remarkPlugins: NonNullable<StreamdownProps['remarkPlugins']> = Object.entries(
  defaultRemarkPlugins,
).map(([key, plugin]) => {
  if (key !== 'gfm') return plugin;
  if (Array.isArray(plugin)) {
    const [fn, opts, ...rest] = plugin;
    const mergedOpts =
      opts && typeof opts === 'object' ? { ...opts, singleTilde: false } : { singleTilde: false };
    return [fn, mergedOpts, ...rest];
  }
  return typeof plugin === 'function' ? [plugin, { singleTilde: false }] : plugin;
});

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

function preprocessMarkdown(text: string): string {
  if (!text.includes('$') && !text.includes('\\')) return text;
  return escapeCurrencyDollars(normalizeMathDelimiters(text));
}

function extractCodeText(children: ReactNode): string {
  if (typeof children === 'string') return children;
  if (Array.isArray(children)) return children.map(extractCodeText).join('');
  if (isValidElement<{ children?: ReactNode }>(children)) {
    return extractCodeText(children.props.children);
  }
  return '';
}

function CodeWithMermaid({ className, children, node, ...props }: CodeProps) {
  const isIncomplete = useIsCodeFenceIncomplete();
  const { lineNumbers: contextLineNumbers } = useContext(StreamdownContext);
  const isBlock = 'data-block' in props;

  if (!isBlock) {
    return (
      <DefaultCode className={className} node={node} {...props}>
        {children}
      </DefaultCode>
    );
  }

  const language = className?.match(/language-([^\s]+)/)?.[1] ?? '';
  const rawCode = extractCodeText(children);

  if (language === 'mermaid') {
    if (isIncomplete) {
      return <Skeleton className="my-3 h-40 w-full rounded-lg" />;
    }
    return (
      <Suspense fallback={<Skeleton className="my-3 h-40 w-full rounded-lg" />}>
        <MermaidBlock source={rawCode.replace(/\n$/, '')} />
      </Suspense>
    );
  }

  const metastring =
    typeof node?.properties?.metastring === 'string' ? node.properties.metastring : undefined;
  const startMatch = metastring?.match(/\{(\d+)\}/);
  const startLine = startMatch ? Number.parseInt(startMatch[1], 10) : undefined;
  const showLineNumbers =
    !(metastring && /\bnoLineNumbers\b/.test(metastring)) && contextLineNumbers;

  return (
    <CodeBlock
      code={rawCode}
      language={language}
      isIncomplete={isIncomplete}
      lineNumbers={showLineNumbers}
      startLine={startLine !== undefined && startLine >= 1 ? startLine : undefined}
    >
      <CodeBlockDownloadButton code={rawCode} language={language} />
      <CopyActionButton text={rawCode} label="复制代码" className="size-6" />
    </CodeBlock>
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
  table: MarkdownTable as StreamdownTextComponents['table'],
};

interface Props {
  content: string;
  streaming: boolean;
}

/** 独立 Markdown 渲染器，供工作区等脱离 MessagePrimitive 上下文的区域复用。 */
export function Markdown({ content, streaming }: Props) {
  const plugins = useDynamicMarkdownPlugins(content);
  return (
    <div className="nw-markdown">
      <Streamdown
        plugins={plugins}
        remarkPlugins={remarkPlugins}
        shikiTheme={shikiTheme}
        controls={controls}
        linkSafety={linkSafety}
        translations={streamdownTranslations}
        codeBlockMaxHeight={480}
        isAnimating={streaming}
        components={components}
      >
        {preprocessMarkdown(content)}
      </Streamdown>
    </div>
  );
}

/** 对话气泡内绑定 assistant-ui 消息文本分片的流式 Markdown 渲染器。 */
export function ChatMarkdownText() {
  const rawText = useAuiState((s) => (s.part.type === 'text' ? s.part.text : ''));
  const plugins = useDynamicMarkdownPlugins(rawText);
  return (
    <StreamdownTextPrimitive
      containerClassName="nw-markdown"
      preprocess={preprocessMarkdown}
      plugins={plugins}
      remarkPlugins={remarkPlugins}
      shikiTheme={shikiTheme}
      controls={controls}
      linkSafety={linkSafety}
      translations={streamdownTranslations}
      codeBlockMaxHeight={480}
      components={components}
      defer
    />
  );
}
