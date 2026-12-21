import { CopyButton, CopyButtonIcon } from '@animate-ui/react/primitives/buttons/copy';
import { Check, Copy, Maximize2, X } from 'lucide-react';
import { useContext, useRef, useState, type ComponentPropsWithoutRef, type RefObject } from 'react';
import { toast } from 'sonner';
import {
  extractTableDataFromElement,
  StreamdownContext,
  tableDataToCSV,
  tableDataToMarkdown,
  tableDataToTSV,
  TableDownloadDropdown,
  type CSVSeparator,
  type ExtraProps,
  type StreamdownContextType,
} from 'streamdown';
import { Button, buttonVariants } from '@/components/ui/button';
import { Dialog, DialogClose, DialogContent, DialogTitle } from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useCopyState } from '@/hooks/useCopyState';
import { cn } from '@/lib/utils';
import { copyTableContent } from '@/utils/clipboard';

type TableProps = ComponentPropsWithoutRef<'table'> & ExtraProps;
type TableFormat = 'md' | 'csv' | 'tsv';

/** 过滤 hast 传入的 `node` 元数据，避免作为 DOM 属性透传到原生元素上。 */
export function withoutNode<T extends Record<string, unknown>>(props: T): Omit<T, 'node'> {
  const copy = { ...props };
  delete copy.node;
  return copy;
}

function resolveTableConfig(controls: StreamdownContextType['controls']) {
  const tableControl = typeof controls === 'object' ? controls.table : controls;
  const enabled = Boolean(tableControl);
  if (typeof tableControl === 'object') {
    return {
      showCopy: tableControl.copy ?? true,
      showDownload: tableControl.download !== false,
      showFullscreen: tableControl.fullscreen ?? true,
      csvSeparator: tableControl.csvSeparator ?? (',' as CSVSeparator),
    };
  }
  return {
    showCopy: enabled,
    showDownload: enabled,
    showFullscreen: enabled,
    csvSeparator: ',' as CSVSeparator,
  };
}

function TableCopyMenu({
  tableRef,
  csvSeparator,
  disabled,
}: {
  tableRef: RefObject<HTMLTableElement | null>;
  csvSeparator: CSVSeparator;
  disabled: boolean;
}) {
  const { copied, runCopy } = useCopyState(2000);

  const handleCopy = (format: TableFormat) => {
    const tableEl = tableRef.current;
    if (!tableEl) return;
    const data = extractTableDataFromElement(tableEl);
    const formatted =
      format === 'csv'
        ? tableDataToCSV(data, csvSeparator)
        : format === 'tsv'
          ? tableDataToTSV(data)
          : tableDataToMarkdown(data);

    void runCopy(
      () => copyTableContent(formatted, tableEl.outerHTML),
      () => toast.success('已复制'),
    );
  };

  return (
    <DropdownMenu>
      <Tooltip>
        <TooltipTrigger
          render={
            <DropdownMenuTrigger
              disabled={disabled}
              render={
                <CopyButton
                  type="button"
                  content=""
                  copied={copied}
                  disabled={disabled}
                  hoverScale={1}
                  tapScale={0.97}
                  aria-label={copied ? '已复制' : '复制表格'}
                  className={cn(
                    buttonVariants({ variant: 'ghost', size: 'icon-xs' }),
                    'text-muted-foreground hover:text-foreground',
                  )}
                />
              }
            />
          }
        >
          <CopyButtonIcon
            icon={<Copy className="size-3.5" />}
            copiedIcon={<Check className="size-3.5 text-[var(--nw-success)]" />}
          />
        </TooltipTrigger>
        <TooltipContent>{copied ? '已复制' : '复制表格'}</TooltipContent>
      </Tooltip>
      <DropdownMenuContent align="end" className="min-w-28">
        <DropdownMenuItem onClick={() => handleCopy('md')}>Markdown</DropdownMenuItem>
        <DropdownMenuItem onClick={() => handleCopy('csv')}>CSV</DropdownMenuItem>
        <DropdownMenuItem onClick={() => handleCopy('tsv')}>TSV</DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** 支持非安全上下文（局域网 HTTP）的 Markdown 表格包装器，保持与 Streamdown 导出一致的外观与下载能力。 */
export function MarkdownTable({ className, children, ...rest }: TableProps) {
  const { isAnimating, tableMaxHeight, controls } = useContext(StreamdownContext);
  const tableRef = useRef<HTMLTableElement>(null);
  const fullscreenTableRef = useRef<HTMLTableElement>(null);
  const [fullscreen, setFullscreen] = useState(false);

  const tableProps = withoutNode(rest);
  const { showCopy, showDownload, showFullscreen, csvSeparator } = resolveTableConfig(controls);
  const showToolbar = showCopy || showDownload || showFullscreen;
  const maxHeightStyle =
    tableMaxHeight && tableMaxHeight !== Infinity && tableMaxHeight !== 0
      ? { maxHeight: tableMaxHeight }
      : undefined;

  return (
    <>
      <div
        data-streamdown="table-wrapper"
        className="my-4 flex flex-col gap-2 rounded-lg border border-border bg-sidebar p-2"
      >
        {showToolbar && (
          <div className="flex items-center justify-end gap-1">
            {showCopy && (
              <TableCopyMenu
                tableRef={tableRef}
                csvSeparator={csvSeparator}
                disabled={isAnimating}
              />
            )}
            {showDownload && <TableDownloadDropdown />}
            {showFullscreen && (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      disabled={isAnimating}
                      onClick={() => setFullscreen(true)}
                      aria-label="全屏查看"
                      className="text-muted-foreground hover:text-foreground"
                    />
                  }
                >
                  <Maximize2 className="size-3.5" />
                </TooltipTrigger>
                <TooltipContent>全屏查看</TooltipContent>
              </Tooltip>
            )}
          </div>
        )}
        <div
          data-base-ui-swipe-ignore="x"
          data-swipe-ignore=""
          className="overflow-auto rounded-md border border-border bg-background"
          style={maxHeightStyle}
        >
          <table
            ref={tableRef}
            data-streamdown="table"
            className={cn('w-full divide-y divide-border', className)}
            {...tableProps}
          >
            {children}
          </table>
        </div>
      </div>

      {fullscreen && (
        <Dialog open={fullscreen} onOpenChange={setFullscreen}>
          <DialogContent
            showCloseButton={false}
            className="flex h-[90dvh] w-full max-w-[95vw] flex-col gap-2 p-4 sm:max-w-[95vw]"
          >
            <DialogTitle className="sr-only">全屏查看表格</DialogTitle>
            <div data-streamdown="table-wrapper" className="flex min-h-0 flex-1 flex-col gap-2">
              <div className="flex shrink-0 items-center justify-end gap-1">
                {showCopy && (
                  <TableCopyMenu
                    tableRef={fullscreenTableRef}
                    csvSeparator={csvSeparator}
                    disabled={false}
                  />
                )}
                {showDownload && <TableDownloadDropdown />}
                <DialogClose
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      aria-label="退出全屏"
                      className="text-muted-foreground hover:text-foreground"
                    />
                  }
                >
                  <X className="size-4" />
                </DialogClose>
              </div>
              <div
                data-base-ui-swipe-ignore="x"
                data-swipe-ignore=""
                className="min-h-0 flex-1 overflow-auto rounded-md border border-border bg-background [&_thead]:sticky [&_thead]:top-0 [&_thead]:z-10"
              >
                <table
                  ref={fullscreenTableRef}
                  data-streamdown="table"
                  className={cn('w-full border-collapse divide-y divide-border', className)}
                >
                  {children}
                </table>
              </div>
            </div>
          </DialogContent>
        </Dialog>
      )}
    </>
  );
}
