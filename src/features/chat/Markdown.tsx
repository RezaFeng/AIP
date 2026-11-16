import { CodeHighlighter } from '@ant-design/x';
import XMarkdown, { type ComponentProps } from '@ant-design/x-markdown';
import '@ant-design/x-markdown/themes/light.css';
import { Spin } from 'antd';
import { lazy, Suspense } from 'react';
import styles from './Markdown.module.css';

/** Mermaid 体积较大，只在出现图表时加载。 */
const Mermaid = lazy(() => import('@ant-design/x/es/mermaid'));

function Code({ block, lang, streamStatus, children, className }: ComponentProps) {
  const source = String(children ?? '').replace(/\n$/, '');
  if (!block) return <code className={className}>{children}</code>;
  if (lang === 'mermaid' && streamStatus === 'done') {
    return (
      <Suspense fallback={<Spin size="small" />}>
        <Mermaid>{source}</Mermaid>
      </Suspense>
    );
  }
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
      streaming={{ hasNextChunk: streaming, tail: streaming }}
      openLinksInNewTab
    />
  );
}
