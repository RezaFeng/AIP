import type { ReactNode } from 'react';
import {
  Pagination,
  PaginationContent,
  PaginationEllipsis,
  PaginationItem,
  PaginationLink,
  PaginationNext,
  PaginationPrevious,
} from '@/components/ui/pagination';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { cn } from '@/lib/utils';

export interface PaginationBarProps {
  current: number;
  pageSize: number;
  total: number;
  onChange: (page: number, pageSize: number) => void;
  pageSizeOptions?: number[];
  showSizeChanger?: boolean;
  hideOnSinglePage?: boolean;
  summary?: ReactNode;
  align?: 'start' | 'center' | 'end';
  size?: 'default' | 'sm';
  className?: string;
}

const DEFAULT_PAGE_SIZES = [10, 20, 50];

/** 生成带省略号的页码序列。 */
function pageSequence(
  current: number,
  totalPages: number,
): (number | 'ellipsis-left' | 'ellipsis-right')[] {
  if (totalPages <= 7) {
    return Array.from({ length: totalPages }, (_, i) => i + 1);
  }
  const pages: (number | 'ellipsis-left' | 'ellipsis-right')[] = [1];
  const left = Math.max(2, current - 1);
  const right = Math.min(totalPages - 1, current + 1);
  if (left > 2) pages.push('ellipsis-left');
  for (let p = left; p <= right; p++) pages.push(p);
  if (right < totalPages - 1) pages.push('ellipsis-right');
  pages.push(totalPages);
  return pages;
}

export function PaginationBar({
  current,
  pageSize,
  total,
  onChange,
  pageSizeOptions = DEFAULT_PAGE_SIZES,
  showSizeChanger = false,
  hideOnSinglePage = false,
  summary,
  align = 'end',
  size = 'default',
  className,
}: PaginationBarProps) {
  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  if (hideOnSinglePage && total <= pageSize && !summary) return null;

  const buttonSize = size === 'sm' ? 'icon-xs' : 'icon-sm';
  const pages = pageSequence(current, totalPages);

  return (
    <div
      className={cn(
        'flex flex-wrap items-center gap-3',
        summary
          ? 'justify-between'
          : align === 'center'
            ? 'justify-center'
            : align === 'start'
              ? 'justify-start'
              : 'justify-end',
        className,
      )}
    >
      {summary && <span className="text-sm text-muted-foreground">{summary}</span>}
      {total > 0 && (
        <div className="flex flex-wrap items-center gap-2">
          <Pagination className="mx-0 w-auto">
            <PaginationContent>
              <PaginationItem>
                <PaginationPrevious
                  size={buttonSize}
                  disabled={current <= 1}
                  onClick={() => current > 1 && onChange(current - 1, pageSize)}
                />
              </PaginationItem>
              {pages.map((item) =>
                typeof item === 'number' ? (
                  <PaginationItem key={item}>
                    <PaginationLink
                      size={buttonSize}
                      isActive={item === current}
                      onClick={() => item !== current && onChange(item, pageSize)}
                    >
                      {item}
                    </PaginationLink>
                  </PaginationItem>
                ) : (
                  <PaginationItem key={item}>
                    <PaginationEllipsis />
                  </PaginationItem>
                ),
              )}
              <PaginationItem>
                <PaginationNext
                  size={buttonSize}
                  disabled={current >= totalPages}
                  onClick={() => current < totalPages && onChange(current + 1, pageSize)}
                />
              </PaginationItem>
            </PaginationContent>
          </Pagination>
          {showSizeChanger && (
            <Select
              value={String(pageSize)}
              items={pageSizeOptions.map((option) => ({
                value: String(option),
                label: `${option} 条/页`,
              }))}
              onValueChange={(val) => val && onChange(1, Number(val))}
            >
              <SelectTrigger
                size="sm"
                aria-label="每页条数"
                className="h-8 w-auto min-w-[92px] text-xs"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent align="end">
                {pageSizeOptions.map((option) => (
                  <SelectItem key={option} value={String(option)}>
                    {option} 条/页
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        </div>
      )}
    </div>
  );
}
