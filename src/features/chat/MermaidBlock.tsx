import { code } from '@streamdown/code';
import { AlertTriangle, Download, RotateCcw, ZoomIn, ZoomOut } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Streamdown } from 'streamdown';
import { CopyActionButton } from '@/components/CopyActionButton';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { saveBlob } from './download';
import { renderMermaid } from './mermaidRender';

type View = 'diagram' | 'source';

const ZOOM_STEP = 0.2;
const ZOOM_MIN = 0.4;
const ZOOM_MAX = 2.4;

const codePlugins = { code };
const shikiTheme: [string, string] = ['github-light', 'github-light'];

/** Mermaid 图表：按原始尺寸展示，可缩放、切换源码、下载 SVG；语法错误时退回源码。 */
export function MermaidBlock({ source }: { source: string }) {
  const [rendered, setRendered] = useState<{ source: string; svg: string | null }>();
  const [view, setView] = useState<View>('diagram');
  const [zoom, setZoom] = useState(1);

  useEffect(() => {
    let active = true;
    void renderMermaid(source).then((svg) => {
      if (active) setRendered({ source, svg });
    });
    return () => {
      active = false;
    };
  }, [source]);

  if (rendered?.source !== source) {
    return <Skeleton className="my-3 h-[220px] w-full rounded-lg" />;
  }

  if (rendered.svg === null) {
    return (
      <div className="my-3 overflow-hidden rounded-lg border border-border bg-card">
        <Alert className="rounded-none border-0 border-b border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle>流程图语法有误，已显示源码</AlertTitle>
        </Alert>
        <div className="p-3">
          <Streamdown plugins={codePlugins} shikiTheme={shikiTheme} controls={{ code: false }}>
            {`\`\`\`mermaid\n${source}\n\`\`\``}
          </Streamdown>
        </div>
      </div>
    );
  }

  const download = () =>
    saveBlob(new Blob([rendered.svg!], { type: 'image/svg+xml' }), '流程图.svg');
  const zoomBy = (delta: number) =>
    setZoom((z) => Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, +(z + delta).toFixed(1))));

  return (
    <div className="my-3 overflow-hidden rounded-lg border border-border bg-card">
      <header className="flex items-center gap-1 border-b border-border bg-muted/60 px-3 py-1.5">
        <SegmentedControl<View>
          size="sm"
          value={view}
          onChange={setView}
          aria-label="流程图视图"
          options={[
            { value: 'diagram', label: '图表' },
            { value: 'source', label: '源码' },
          ]}
        />
        <span className="flex-1" />
        {view === 'diagram' ? (
          <>
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label="缩小"
                    onClick={() => zoomBy(-ZOOM_STEP)}
                  />
                }
              >
                <ZoomOut className="size-3.5" />
              </TooltipTrigger>
              <TooltipContent>缩小</TooltipContent>
            </Tooltip>
            <span className="min-w-10 text-center text-xs text-muted-foreground tabular-nums">
              {Math.round(zoom * 100)}%
            </span>
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label="放大"
                    onClick={() => zoomBy(ZOOM_STEP)}
                  />
                }
              >
                <ZoomIn className="size-3.5" />
              </TooltipTrigger>
              <TooltipContent>放大</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label="重置"
                    onClick={() => setZoom(1)}
                  />
                }
              >
                <RotateCcw className="size-3.5" />
              </TooltipTrigger>
              <TooltipContent>重置</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label="下载 SVG"
                    onClick={download}
                  />
                }
              >
                <Download className="size-3.5" />
              </TooltipTrigger>
              <TooltipContent>下载 SVG</TooltipContent>
            </Tooltip>
          </>
        ) : (
          <CopyActionButton text={source} />
        )}
      </header>
      {view === 'diagram' ? (
        <div className="overflow-auto bg-background p-4">
          {/* mermaid 以 strict 安全级别渲染，输出已做净化 */}
          <div
            className="mx-auto flex w-fit justify-center [&_svg]:max-w-none"
            style={{ zoom }}
            dangerouslySetInnerHTML={{ __html: rendered.svg }}
          />
        </div>
      ) : (
        <div className="p-3">
          <Streamdown plugins={codePlugins} shikiTheme={shikiTheme} controls={{ code: false }}>
            {`\`\`\`mermaid\n${source}\n\`\`\``}
          </Streamdown>
        </div>
      )}
    </div>
  );
}
