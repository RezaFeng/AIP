import { Button, Input, Pagination, Segmented, Select, Tabs, Tag } from 'antd';
import { Search } from 'lucide-react';
import type { ReactNode } from 'react';
import { useNavigate } from 'react-router';
import type { Visibility } from '@/api/extensions';
import { usePagination } from '@/hooks/usePagination';
import page from '@/styles/page.module.css';
import styles from './Extensions.module.css';

export const extensionTabs = [
  { key: 'templates', label: '工作台模板', description: '按业务场景预置的工作台，一键创建。' },
  { key: 'agents', label: 'AI员工', description: '配置 AI员工的职责、模型与可调用的能力。' },
  { key: 'skills', label: '技能', description: '沉淀可复用的业务处理方法，供 AI员工调用。' },
  {
    key: 'connectors',
    label: '连接器',
    description: '接入业务系统的 MCP 服务，让 AI员工调用其中的工具。',
  },
] as const;

export type ExtensionTab = (typeof extensionTabs)[number]['key'];

/** 拓展·技能各页共用的页头（标题、当前类型说明、操作）与资源类型标签。 */
export function ExtensionsHeader({ tab, actions }: { tab: ExtensionTab; actions?: ReactNode }) {
  const navigate = useNavigate();
  const current = extensionTabs.find((t) => t.key === tab)!;
  return (
    <>
      <header className={page.header}>
        <div>
          <h1 className={page.title}>拓展·技能</h1>
          <p className={page.description}>{current.description}</p>
        </div>
        {actions && <div className={page.actions}>{actions}</div>}
      </header>
      <Tabs
        activeKey={tab}
        onChange={(key) => navigate(`/extensions/${key}`)}
        items={extensionTabs.map(({ key, label }) => ({ key, label }))}
      />
    </>
  );
}

/** 表单项标签：后端尚不支持的项在名称后标注“暂未开放”。 */
export const PendingLabel = ({ label }: { label: string }) => (
  <>
    {label}
    <span className={styles.hint}>暂未开放</span>
  </>
);

export const visibilityOptions: { value: Visibility; label: string }[] = [
  { value: 'private', label: '仅自己' },
  { value: 'public', label: '公开' },
];

/** 资源卡片上的可见范围标签。 */
export const VisibilityTag = ({ visibility }: { visibility: Visibility }) => (
  <Tag color={visibility === 'public' ? 'blue' : undefined} variant="filled">
    {visibilityOptions.find((o) => o.value === visibility)!.label}
  </Tag>
);

export type Scope = 'mine' | 'shared';

interface FiltersProps {
  scope: Scope;
  onScopeChange: (scope: Scope) => void;
  keyword: string;
  onKeywordChange: (keyword: string) => void;
  placeholder: string;
}

/** 个人 / 共享资源切换 + 名称搜索 + 业务域筛选（后端暂无业务域，静态占位）。 */
export function ResourceFilters({
  scope,
  onScopeChange,
  keyword,
  onKeywordChange,
  placeholder,
}: FiltersProps) {
  return (
    <div className={page.filters}>
      <Segmented<Scope>
        value={scope}
        onChange={onScopeChange}
        options={[
          { value: 'mine', label: '个人' },
          { value: 'shared', label: '共享资源' },
        ]}
      />
      <Input
        className={page.search}
        prefix={<Search size={16} />}
        placeholder={placeholder}
        allowClear
        value={keyword}
        onChange={(e) => onKeywordChange(e.target.value)}
      />
      <Select className={page.filter} disabled placeholder="业务域 · 暂未开放" />
      <Button onClick={() => onKeywordChange('')}>重置</Button>
    </div>
  );
}

interface CardProps {
  icon: ReactNode;
  title: string;
  /** 标题行右侧：操作菜单或添加状态。 */
  extra?: ReactNode;
  description: ReactNode;
  meta: ReactNode;
  tag?: ReactNode;
  onOpen?: () => void;
}

/** 资源卡片：图标与名称、一行介绍、创建者与标签。 */
export function ResourceCard({ icon, title, extra, description, meta, tag, onOpen }: CardProps) {
  return (
    <article
      className={styles.card}
      data-clickable={Boolean(onOpen)}
      role={onOpen ? 'button' : undefined}
      tabIndex={onOpen ? 0 : undefined}
      onClick={onOpen}
      onKeyDown={(e) => e.key === 'Enter' && e.target === e.currentTarget && onOpen?.()}
    >
      <div className={styles.cardHead}>
        <span className={styles.cardIcon}>{icon}</span>
        <h3 className={styles.cardTitle} title={title}>
          {title}
        </h3>
        {extra && (
          <span className={styles.cardExtra} onClick={(e) => e.stopPropagation()}>
            {extra}
          </span>
        )}
      </div>
      <p className={styles.cardDescription}>{description}</p>
      <div className={styles.cardFoot}>
        <span className={styles.cardMeta}>{meta}</span>
        {tag}
      </div>
    </article>
  );
}

const PAGE_SIZES = [12, 24, 48];

/** 卡片网格，超过一页时在底部分页。 */
export function ResourceGrid<T>({ items, render }: { items: T[]; render: (item: T) => ReactNode }) {
  const { pageItems, pagination } = usePagination(items, PAGE_SIZES[0]);
  return (
    <>
      <div className={styles.grid}>{pageItems.map(render)}</div>
      <Pagination
        align="end"
        pageSizeOptions={PAGE_SIZES}
        showSizeChanger
        hideOnSinglePage
        {...pagination}
      />
    </>
  );
}
