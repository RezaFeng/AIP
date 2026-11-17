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
      highlightProps={codeStyle}
    >
      {source}
    </CodeHighlighter>
  );
}

/** 长代码行横向滚动而不是被裁切。 */
const codeStyle = { customStyle: { overflowX: 'auto' as const } };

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

/** 组件映射需保持引用稳定，否则流式输出时会反复重建。 */
const components = { code: Code };

interface Props {
  content: string;
  streaming: boolean;
}

export function Markdown({ content, streaming }: Props) {
  return (
    <XMarkdown
      className={`x-markdown-light ${styles.markdown}`}
      content={content}
      components={components}
      streaming={streaming ? streamingOption : false}
      openLinksInNewTab
    />
  );
}
