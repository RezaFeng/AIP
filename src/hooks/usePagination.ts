import { useState } from 'react';

/**
 * 前端分页：返回当前页的数据与 antd Pagination 的受控属性。
 * 数据变少（筛选、删除）时页码不超过最后一页。
 */
export function usePagination<T>(items: T[], initialPageSize: number) {
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(initialPageSize);
  const current = Math.min(page, Math.max(1, Math.ceil(items.length / pageSize)));
  return {
    pageItems: items.slice((current - 1) * pageSize, current * pageSize),
    pagination: {
      current,
      pageSize,
      total: items.length,
      onChange: (next: number, size: number) => {
        setPage(next);
        setPageSize(size);
      },
    },
  };
}
