import { CodeHighlighter } from '@ant-design/x';
import XMarkdown, { type ComponentProps } from '@ant-design/x-markdown';
import '@ant-design/x-markdown/themes/light.css';
import { MermaidBlock } from './MermaidBlock';
import styles from './Markdown.module.css';

function Code({ block, lang, streamStatus, children, className }: ComponentProps) {
  const source = String(children ?? '').replace(/\n$/, '');
  if (!block) return <code className={className}>{children}</code>;
  // 非流式渲染时 streamStatus 为空，只有流式进行中（loading）才先显示源码
  if (lang === 'mermaid' && streamStatus !== 'loading') return <MermaidBlock source={source} />;
  // 默认的按语言动态加载使用了变量路径，Vite 预构建后无法解析；改用整体懒加载的完整 Prism
  return (
    <CodeHighlighter
      lang={lang}
      prismLightMode={false}
      className={styles.code}
      // 正在输出、尚未闭合的代码块先不着色（每次增长都重新分词代价高），闭合后立即高亮
      highlightProps={streamStatus === 'loading' ? plainCodeStyle : codeStyle}
    >
      {source}
    </CodeHighlighter>
  );
}

/** 长代码行横向滚动而不是被裁切。 */
const codeStyle = { customStyle: { overflowX: 'auto' as const } };
/** 同样的外框，按纯文本渲染。 */
const plainCodeStyle = { ...codeStyle, language: 'text' };

/**
 * 流式输出：打字机按字放出（速度随积压自适应，网络分块不均也能匀速呈现），
 * 按句淡入，未闭合的 Markdown 先补全再渲染，避免表格、代码块闪动。
 */
const streamingOption = {
  hasNextChunk: true,
  incremental: true,
  incompleteMarkdown: 'complete' as const,
  typewriter: { unit: 'char' as const, minCps: 30, maxCps: 160 },
  enableAnimation: true,
  animationConfig: { splitBy: 'sentence' as const },
  tail: true,
};

/**
 * 行内元素经组件映射渲染，以获得 XMarkdown 的稳定 key。
 * 否则段落以加粗开头时，解析器只在出现兄弟节点后才给元素加 key，
 * 下一句开始输出的瞬间上一句被重新挂载，淡入动画重播，看起来像闪烁。
 */
const inline =
  (Tag: 'strong' | 'em' | 'del') =>
  ({ children }: ComponentProps) => <Tag>{children}</Tag>;

/** 链接属性取自解析后的节点（已经过 DOMPurify，含 openLinksInNewTab 添加的 target/rel）。 */
function Link({ domNode, children }: ComponentProps) {
  const { href, title, target, rel } = 'attribs' in domNode ? domNode.attribs : {};
  return (
    <a href={href} title={title} target={target} rel={rel}>
      {children}
    </a>
  );
}

/** 组件映射需保持引用稳定，否则流式输出时会反复重建。 */
const components = {
  code: Code,
  strong: inline('strong'),
  em: inline('em'),
  del: inline('del'),
  a: Link,
};

/** 中途接入（切回对话、刷新页面）时已有的内容直接显示，不再从头逐字打出。 */
const resumedOption = { ...streamingOption, typewriter: undefined, enableAnimation: false };

interface Props {
  content: string;
  streaming: boolean;
  /** 是否逐字打出：只有从空白开始观看的回答才需要。 */
  typewriter?: boolean;
}

export function Markdown({ content, streaming, typewriter = true }: Props) {
  return (
    <XMarkdown
      className={`x-markdown-light ${styles.markdown}`}
      content={content}
      components={components}
      streaming={streaming ? (typewriter ? streamingOption : resumedOption) : false}
      openLinksInNewTab
    />
  );
}
