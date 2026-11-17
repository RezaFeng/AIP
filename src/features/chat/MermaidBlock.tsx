import { CodeHighlighter } from '@ant-design/x';
import { Spin } from 'antd';
import { lazy, Suspense, useEffect, useState } from 'react';
import styles from './Markdown.module.css';

/** Mermaid 体积较大，只在出现图表时加载。 */
const Mermaid = lazy(() => import('@ant-design/x/es/mermaid'));

/**
 * suppressErrorRendering：渲染失败时不在页面插入 mermaid 自带的错误图。
 * fontFamily 必须是真实字体名：mermaid 按它测量文字，写 inherit 会导致节点极小、连线极长。
 */
const config = {
  suppressErrorRendering: true,
  fontFamily: '"Noto Sans SC Variable", "PingFang SC", "Microsoft YaHei", sans-serif',
  themeVariables: { fontSize: '14px' },
};

/**
 * 先校验语法再渲染：模型生成的图表常有语法错误，
 * 校验失败时退回源码展示，避免空白图或页面底部出现错误信息。
 */
export function MermaidBlock({ source }: { source: string }) {
  const [valid, setValid] = useState<boolean>();

  useEffect(() => {
    let active = true;
    import('mermaid')
      .then(({ default: mermaid }) => mermaid.parse(source, { suppressErrors: true }))
      .then((result) => active && setValid(Boolean(result)))
      .catch(() => active && setValid(false));
    return () => {
      active = false;
    };
  }, [source]);

  if (valid === undefined) return <Spin size="small" className={styles.pending} />;
  if (!valid) {
    return (
      <div className={styles.fallback}>
        <span className={styles.fallbackHint}>流程图语法有误，已显示源码</span>
        <CodeHighlighter lang="mermaid" className={styles.code}>
          {source}
        </CodeHighlighter>
      </div>
    );
  }
  return (
    <Suspense fallback={<Spin size="small" className={styles.pending} />}>
      <Mermaid config={config} className={styles.diagram} classNames={{ graph: styles.graph }}>
        {source}
      </Mermaid>
    </Suspense>
  );
}
