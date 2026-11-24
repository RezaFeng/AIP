import { flexRender } from '@tanstack/react-table';
import {
  getCoreRowModel,
  useLegacyTable,
  type LegacyColumnDef,
} from '@tanstack/react-table/legacy';
import { useMemo, useState, type ReactNode } from 'react';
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
import { cn } from '@/lib/utils';

export interface ResponsiveColumn<T> {
  key: string;
  title: ReactNode;
  dataIndex?: keyof T & string;
  render?: (value: unknown, record: T, index: number) => ReactNode;
  className?: string;
  width?: number | string;
}

interface Props<T> {
  columns: ResponsiveColumn<T>[];
  dataSource: T[];
  rowKey: keyof T & string;
  loading?: boolean;
  emptyText?: ReactNode;
  /** 分页左侧的汇总文案。 */
  summary?: ReactNode;
}

const PAGE_SIZE = 10;
const ACTIONS_KEY = 'actions';

/** 桌面端为表格；移动端改为卡片：首列作标题，key 为 actions 的列置于卡片底部。 */
export function ResponsiveTable<T extends object>(props: Props<T>) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(PAGE_SIZE);
  const current = Math.min(page, Math.max(1, Math.ceil(props.dataSource.length / pageSize)));
  const pageItems = props.dataSource.slice((current - 1) * pageSize, current * pageSize);

  const onPageChange = (nextPage: number, nextSize: number) => {
    setPage(nextPage);
    setPageSize(nextSize);
  };

  if (isTabletUp) {
    return (
      <DesktopTable
        {...props}
        pageItems={pageItems}
        current={current}
        pageSize={pageSize}
        onPageChange={onPageChange}
      />
    );
  }

  return (
    <MobileCards
      {...props}
      pageItems={pageItems}
      current={current}
      pageSize={pageSize}
      onPageChange={onPageChange}
    />
  );
}

interface ViewProps<T> extends Props<T> {
  pageItems: T[];
  current: number;
  pageSize: number;
  onPageChange: (page: number, pageSize: number) => void;
}

function DesktopTable<T extends object>({
  columns,
  dataSource,
  pageItems,
  rowKey,
  loading,
  emptyText,
  summary,
  current,
  pageSize,
  onPageChange,
}: ViewProps<T>) {
  const columnDefs = useMemo<LegacyColumnDef<T>[]>(
    () =>
      columns.map((col) => ({
        id: col.key,
        header: () => col.title,
        cell: ({ row }) => renderCell(col, row.original, row.index),
      })),
    [columns],
  );

  const table = useLegacyTable({
    data: pageItems,
    columns: columnDefs,
    getCoreRowModel: getCoreRowModel(),
    getRowId: (row) => String(row[rowKey]),
  });

  return (
    <div className="flex flex-col gap-3">
      <div className="overflow-hidden rounded-lg border border-border bg-card">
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
                  <EmptyState compact description={emptyText ?? '暂无数据'} />
                </TableCell>
              </TableRow>
            ) : (
              table.getRowModel().rows.map((row) => (
                <TableRow key={row.id} className="hover:bg-accent/60">
                  {row.getVisibleCells().map((cell, idx) => (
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

      {(dataSource.length > 0 || summary) && (
        <PaginationBar
          current={current}
          pageSize={pageSize}
          total={dataSource.length}
          onChange={onPageChange}
          showSizeChanger
          summary={summary}
        />
      )}
    </div>
  );
}

function MobileCards<T extends object>({
  columns,
  dataSource,
  pageItems,
  rowKey,
  loading,
  emptyText,
  current,
  pageSize,
  onPageChange,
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
      {dataSource.length === 0 ? (
        <EmptyState compact description={emptyText ?? '暂无数据'} />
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
        current={current}
        pageSize={pageSize}
        total={dataSource.length}
        hideOnSinglePage
        onChange={onPageChange}
      />
    </div>
  );
}

function renderCell<T>(column: ResponsiveColumn<T>, record: T, index: number): ReactNode {
  const value = column.dataIndex ? record[column.dataIndex] : undefined;
  return column.render ? column.render(value, record, index) : (value as ReactNode);
}
