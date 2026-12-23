import { flexRender, tableFeatures, useTable, type ColumnDef } from '@tanstack/react-table';
import { useMemo, type ReactNode } from 'react';
import { breakpoints } from '@/app/breakpoints';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel } from '@/components/InfoPanel';
import { PaginationBar } from '@/components/PaginationBar';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';

const CORE_FEATURES = tableFeatures({});

export interface ResponsiveColumn<T> {
  key: string;
  title: ReactNode;
  dataIndex?: keyof T & string;
  render?: (value: unknown, record: T, index: number) => ReactNode;
  className?: string;
  width?: number | string;
}

export interface ResponsiveTablePagination {
  current: number;
  pageSize: number;
  total: number;
  onChange: (page: number, pageSize: number) => void;
  showSizeChanger?: boolean;
}

interface Props<T> {
  columns: ResponsiveColumn<T>[];
  dataSource: T[];
  rowKey: keyof T & string;
  loading?: boolean;
  emptyText?: ReactNode;
  emptyState?: ReactNode;
  /** 分页左侧的汇总文案。 */
  summary?: ReactNode;
  /** 传入时启用受控服务端分页；省略时自动使用前端分页。 */
  pagination?: ResponsiveTablePagination;
}

const PAGE_SIZE = 10;
const ACTIONS_KEY = 'actions';

/** 桌面端为表格；移动端改为卡片：首列作标题，key 为 actions 的列置于卡片底部。 */
export function ResponsiveTable<T extends object>(props: Props<T>) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const local = usePagination(props.pagination ? [] : props.dataSource, PAGE_SIZE);
  const pageItems = props.pagination ? props.dataSource : local.pageItems;
  const activePagination: ResponsiveTablePagination = props.pagination ?? {
    ...local.pagination,
    showSizeChanger: true,
  };

  if (isTabletUp) {
    return <DesktopTable {...props} pageItems={pageItems} activePagination={activePagination} />;
  }

  return <MobileCards {...props} pageItems={pageItems} activePagination={activePagination} />;
}

interface ViewProps<T> extends Props<T> {
  pageItems: T[];
  activePagination: ResponsiveTablePagination;
}

function DesktopTable<T extends object>({
  columns,
  pageItems,
  rowKey,
  loading,
  emptyText,
  emptyState,
  summary,
  activePagination,
}: ViewProps<T>) {
  const columnDefs = useMemo<ColumnDef<typeof CORE_FEATURES, T, unknown>[]>(
    () =>
      columns.map((col) => ({
        id: col.key,
        header: () => col.title,
        cell: ({ row }) => renderCell(col, row.original, row.index),
      })),
    [columns],
  );

  const table = useTable({
    features: CORE_FEATURES,
    data: pageItems,
    columns: columnDefs,
    getRowId: (row) => String(row[rowKey]),
  });

  return (
    <div className="flex flex-col gap-3">
      <div className="overflow-hidden rounded-xl border border-border bg-card">
        <Table>
          <TableHeader className="bg-muted">
            {table.getHeaderGroups().map((headerGroup) => (
              <TableRow key={headerGroup.id} className="hover:bg-muted">
                {headerGroup.headers.map((header, idx) => (
                  <TableHead
                    key={header.id}
                    className={cn(
                      'h-11 px-4 text-xs font-normal text-muted-foreground',
                      columns[idx]?.className,
                    )}
                    style={columns[idx]?.width ? { width: columns[idx].width } : undefined}
                  >
                    {header.isPlaceholder
                      ? null
                      : flexRender(header.column.columnDef.header, header.getContext())}
                  </TableHead>
                ))}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {loading && pageItems.length === 0 ? (
              Array.from({ length: 4 }, (_, rowIdx) => (
                <TableRow key={`skeleton-${rowIdx}`} className="hover:bg-transparent">
                  {columns.map((col) => (
                    <TableCell key={col.key} className="px-4 py-4">
                      <Skeleton className="h-4 w-full max-w-[140px]" />
                    </TableCell>
                  ))}
                </TableRow>
              ))
            ) : table.getRowModel().rows.length === 0 ? (
              <TableRow className="hover:bg-transparent">
                <TableCell colSpan={columns.length} className="p-0">
                  {emptyState ?? <EmptyState compact description={emptyText ?? '暂无数据'} />}
                </TableCell>
              </TableRow>
            ) : (
              table.getRowModel().rows.map((row) => (
                <TableRow key={row.id} className="hover:bg-accent/60">
                  {row.getAllCells().map((cell, idx) => (
                    <TableCell
                      key={cell.id}
                      className={cn('px-4 py-4 whitespace-normal', columns[idx]?.className)}
                    >
                      {flexRender(cell.column.columnDef.cell, cell.getContext())}
                    </TableCell>
                  ))}
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </div>

      {(activePagination.total > 0 || summary) && (
        <PaginationBar
          current={activePagination.current}
          pageSize={activePagination.pageSize}
          total={activePagination.total}
          onChange={activePagination.onChange}
          showSizeChanger={activePagination.showSizeChanger ?? true}
          summary={summary}
        />
      )}
    </div>
  );
}

function MobileCards<T extends object>({
  columns,
  pageItems,
  rowKey,
  loading,
  emptyText,
  emptyState,
  activePagination,
}: ViewProps<T>) {
  const [head, ...rest] = columns;
  const fields = rest.filter((c) => c.key !== ACTIONS_KEY);
  const actions = rest.find((c) => c.key === ACTIONS_KEY);

  if (loading && pageItems.length === 0) {
    return (
      <div className="flex flex-col gap-3">
        {Array.from({ length: 3 }, (_, i) => (
          <div key={i} className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4">
            <Skeleton className="h-5 w-1/2" />
            <Skeleton className="h-16 w-full" />
          </div>
        ))}
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      {pageItems.length === 0 ? (
        (emptyState ?? <EmptyState compact description={emptyText ?? '暂无数据'} />)
      ) : (
        <ul className="flex flex-col gap-3">
          {pageItems.map((record, index) => (
            <li
              key={String(record[rowKey])}
              className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4"
            >
              <div>{renderCell(head, record, index)}</div>
              <InfoPanel
                items={fields.map((column) => ({
                  key: column.key,
                  label: column.title,
                  value: renderCell(column, record, index),
                }))}
              />
              {actions && (
                <div className="flex flex-wrap items-center justify-end gap-2 border-t border-border pt-2">
                  {renderCell(actions, record, index)}
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
      <PaginationBar
        align="center"
        current={activePagination.current}
        pageSize={activePagination.pageSize}
        total={activePagination.total}
        hideOnSinglePage
        onChange={activePagination.onChange}
      />
    </div>
  );
}

function renderCell<T>(column: ResponsiveColumn<T>, record: T, index: number): ReactNode {
  const value = column.dataIndex ? record[column.dataIndex] : undefined;
  return column.render ? column.render(value, record, index) : (value as ReactNode);
}
