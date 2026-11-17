import { Descriptions, Empty, Pagination, Spin, Table } from 'antd';
import type { ColumnType } from 'antd/es/table';
import { useState, type ReactNode } from 'react';
import { breakpoints } from '@/app/breakpoints';
import { useMinWidth } from '@/hooks/useMediaQuery';
import styles from './ResponsiveTable.module.css';

export type ResponsiveColumn<T> = ColumnType<T> & { key: string };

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
const headerCellStyle = { fontSize: 'var(--ant-font-size-sm)', fontWeight: 400 };

/** 桌面端为表格；移动端改为卡片：首列作标题，key 为 actions 的列置于卡片底部。 */
export function ResponsiveTable<T extends object>(props: Props<T>) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  return isTabletUp ? <DesktopTable {...props} /> : <MobileCards {...props} />;
}

function DesktopTable<T extends object>({
  columns,
  dataSource,
  rowKey,
  loading,
  emptyText,
  summary,
}: Props<T>) {
  return (
    <Table<T>
      className={styles.table}
      classNames={{
        section: styles.section,
        body: { row: styles.row },
      }}
      // 表头规则带 .ant-table-wrapper 与元素选择器，类名难以覆盖，用语义内联样式
      styles={{ header: { cell: headerCellStyle } }}
      columns={columns}
      dataSource={dataSource}
      rowKey={rowKey}
      loading={loading}
      locale={{ emptyText }}
      pagination={
        dataSource.length > 0 && {
          defaultPageSize: PAGE_SIZE,
          showSizeChanger: true,
          showTotal: () => summary,
        }
      }
    />
  );
}

/** 卡片里的字段：标签在左，值靠右对齐。 */
const fieldStyles = {
  label: { color: 'var(--ant-color-text-secondary)' },
  content: { justifyContent: 'flex-end', textAlign: 'end' as const },
};

function MobileCards<T extends object>({
  columns,
  dataSource,
  rowKey,
  loading,
  emptyText,
}: Props<T>) {
  const [page, setPage] = useState(1);
  // 筛选后数据变少时，页码不超过最后一页
  const current = Math.min(page, Math.max(1, Math.ceil(dataSource.length / PAGE_SIZE)));
  const [head, ...rest] = columns;
  const fields = rest.filter((c) => c.key !== ACTIONS_KEY);
  const actions = rest.find((c) => c.key === ACTIONS_KEY);
  const pageItems = dataSource.slice((current - 1) * PAGE_SIZE, current * PAGE_SIZE);

  return (
    <Spin spinning={Boolean(loading)}>
      {dataSource.length === 0 && (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={emptyText} />
      )}
      <ul className={styles.cards}>
        {pageItems.map((record, index) => (
          <li key={String(record[rowKey])} className={styles.card}>
            <div>{renderCell(head, record, index)}</div>
            <Descriptions
              size="small"
              column={1}
              colon={false}
              styles={fieldStyles}
              items={fields.map((column) => ({
                key: column.key,
                label: column.title as ReactNode,
                children: renderCell(column, record, index),
              }))}
            />
            {actions && <div className={styles.actions}>{renderCell(actions, record, index)}</div>}
          </li>
        ))}
      </ul>
      <Pagination
        align="center"
        current={current}
        pageSize={PAGE_SIZE}
        total={dataSource.length}
        hideOnSinglePage
        onChange={setPage}
      />
    </Spin>
  );
}

function renderCell<T>(column: ResponsiveColumn<T>, record: T, index: number): ReactNode {
  const value = column.dataIndex ? record[column.dataIndex as keyof T] : undefined;
  return column.render ? (column.render(value, record, index) as ReactNode) : (value as ReactNode);
}
