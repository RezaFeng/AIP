import { Actions, CodeHighlighter } from '@ant-design/x';
import { Button, Segmented, Skeleton, Tooltip } from 'antd';
import { Download, RotateCcw, ZoomIn, ZoomOut } from 'lucide-react';
import { useEffect, useState } from 'react';
import { renderMermaid } from './mermaidRender';
import styles from './MermaidBlock.module.css';

type View = 'diagram' | 'source';

const ZOOM_STEP = 0.2;
const ZOOM_MIN = 0.4;
const ZOOM_MAX = 2.4;

/** Mermaid 图表：按原始尺寸展示，可缩放、切换源码、下载 SVG；语法错误时退回源码。 */
export function MermaidBlock({ source }: { source: string }) {
  const [rendered, setRendered] = useState<{ source: string; svg: string | null }>();
  const [view, setView] = useState<View>('diagram');
  const [zoom, setZoom] = useState(1);

  useEffect(() => {
    let active = true;
    renderMermaid(source).then((svg) => active && setRendered({ source, svg }));
    return () => {
      active = false;
    };
  }, [source]);

  if (rendered?.source !== source) {
    return (
      <Skeleton.Node active className={styles.placeholder} style={{ width: '100%', height: 220 }} />
    );
  }

  if (rendered.svg === null) {
    return (
      <div className={styles.block}>
        <p className={styles.hint}>流程图语法有误，已显示源码</p>
        <CodeHighlighter lang="mermaid">{source}</CodeHighlighter>
      </div>
    );
  }

  const download = () => {
    const url = URL.createObjectURL(new Blob([rendered.svg!], { type: 'image/svg+xml' }));
    Object.assign(document.createElement('a'), { href: url, download: '流程图.svg' }).click();
    URL.revokeObjectURL(url);
  };
  const zoomBy = (delta: number) =>
    setZoom((z) => Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, +(z + delta).toFixed(1))));

  return (
    <div className={styles.block}>
      <header className={styles.toolbar}>
        <Segmented<View>
          size="small"
          value={view}
          onChange={setView}
          options={[
            { value: 'diagram', label: '图表' },
            { value: 'source', label: '源码' },
          ]}
        />
        <span className={styles.spacer} />
        {view === 'diagram' ? (
          <>
            <Tooltip title="缩小">
              <Button
                type="text"
                size="small"
                icon={<ZoomOut size={15} />}
                onClick={() => zoomBy(-ZOOM_STEP)}
              />
            </Tooltip>
            <span className={styles.zoom}>{Math.round(zoom * 100)}%</span>
            <Tooltip title="放大">
              <Button
                type="text"
                size="small"
                icon={<ZoomIn size={15} />}
                onClick={() => zoomBy(ZOOM_STEP)}
              />
            </Tooltip>
            <Tooltip title="重置">
              <Button
                type="text"
                size="small"
                icon={<RotateCcw size={14} />}
                onClick={() => setZoom(1)}
              />
            </Tooltip>
            <Tooltip title="下载 SVG">
              <Button type="text" size="small" icon={<Download size={15} />} onClick={download} />
            </Tooltip>
          </>
        ) : (
          <Actions items={[{ key: 'copy', actionRender: <Actions.Copy text={source} /> }]} />
        )}
      </header>
      {view === 'diagram' ? (
        <div className={styles.canvas}>
          {/* mermaid 以 strict 安全级别渲染，输出已做净化 */}
          <div
            className={styles.svg}
            style={{ zoom }}
            dangerouslySetInnerHTML={{ __html: rendered.svg }}
          />
        </div>
      ) : (
        <CodeHighlighter lang="mermaid" header={false} className={styles.source}>
          {source}
        </CodeHighlighter>
      )}
    </div>
  );
}
