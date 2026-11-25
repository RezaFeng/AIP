import { Check, Copy, Maximize2, X } from 'lucide-react';
import {
  useContext,
  useEffect,
  useRef,
  useState,
  type ComponentPropsWithoutRef,
  type RefObject,
} from 'react';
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
import { Button } from '@/components/ui/button';
import { Dialog, DialogClose, DialogContent, DialogTitle } from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { copyTableContent } from '@/utils/clipboard';

type TableProps = ComponentPropsWithoutRef<'table'> & ExtraProps;
type TableFormat = 'md' | 'csv' | 'tsv';

const COPY_RESET_MS = 2000;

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
  const [copied, setCopied] = useState(false);
  const timerRef = useRef<number | undefined>(undefined);

  useEffect(() => () => window.clearTimeout(timerRef.current), []);

  const handleCopy = async (format: TableFormat) => {
    const tableEl = tableRef.current;
    if (!tableEl) return;
    const data = extractTableDataFromElement(tableEl);
    const formatted =
      format === 'csv'
        ? tableDataToCSV(data, csvSeparator)
        : format === 'tsv'
          ? tableDataToTSV(data)
          : tableDataToMarkdown(data);

    const ok = await copyTableContent(formatted, tableEl.outerHTML);
    if (!ok) {
      toast.error('复制失败，请手动选中复制');
      return;
    }
    setCopied(true);
    toast.success('已复制');
    window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(() => setCopied(false), COPY_RESET_MS);
  };

  return (
    <DropdownMenu>
      <Tooltip>
        <TooltipTrigger
          render={
            <DropdownMenuTrigger
              disabled={disabled}
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  disabled={disabled}
                  aria-label="复制表格"
                  className="text-muted-foreground hover:text-foreground"
                />
              }
            />
          }
        >
          {copied ? (
            <Check className="size-3.5 text-[var(--nw-success)]" />
          ) : (
            <Copy className="size-3.5" />
          )}
        </TooltipTrigger>
        <TooltipContent>{copied ? '已复制' : '复制表格'}</TooltipContent>
      </Tooltip>
      <DropdownMenuContent align="end" className="min-w-28">
        <DropdownMenuItem onClick={() => void handleCopy('md')}>Markdown</DropdownMenuItem>
        <DropdownMenuItem onClick={() => void handleCopy('csv')}>CSV</DropdownMenuItem>
        <DropdownMenuItem onClick={() => void handleCopy('tsv')}>TSV</DropdownMenuItem>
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

  const tableProps = { ...rest };
  delete tableProps.node;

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
            <div className="min-h-0 flex-1 overflow-auto rounded-md border border-border bg-background [&_thead]:sticky [&_thead]:top-0 [&_thead]:z-10">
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
    </>
  );
}
