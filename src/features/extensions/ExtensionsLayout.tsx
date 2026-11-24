import { ReducedMotionConfig, useShouldReduceMotion } from '@animate-ui/react/utils/motion';
import { CircleHelp } from 'lucide-react';
import { motion } from 'motion/react';
import type { KeyboardEvent, ReactNode } from 'react';
import { useNavigate } from 'react-router';
import type { Visibility } from '@/api/extensions';
import { PageFilters, PageHeader } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Label } from '@/components/ui/label';
import { Select, SelectTrigger, SelectValue } from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';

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
      <PageHeader title="拓展·技能" description={current.description} actions={actions} />
      <Tabs value={tab} onValueChange={(key) => navigate(`/extensions/${key}`)}>
        <TabsList
          variant="line"
          className="h-auto w-full justify-start gap-6 overflow-x-auto border-b border-border p-0"
        >
          {extensionTabs.map(({ key, label }) => (
            <TabsTrigger
              key={key}
              value={key}
              className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary after:bg-primary group-data-[orientation=horizontal]/tabs:after:bottom-0"
            >
              {label}
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>
    </>
  );
}

/** 表单项标签：后端尚不支持的项在名称后标注“暂未开放”。 */
export const PendingLabel = ({ label }: { label: string }) => (
  <span className="inline-flex items-center gap-1.5">
    <span>{label}</span>
    <span className="text-xs font-normal text-[var(--nw-text-tertiary)]">暂未开放</span>
  </span>
);

/** 表单字段标签，可选问号悬停说明或“暂未开放”标记。 */
export function FieldHint({
  label,
  hint,
  pending,
  htmlFor,
}: {
  label: string;
  hint?: string;
  pending?: boolean;
  htmlFor?: string;
}) {
  return (
    <div className="flex items-center gap-1.5">
      <Label htmlFor={htmlFor}>{pending ? <PendingLabel label={label} /> : label}</Label>
      {hint && (
        <Tooltip>
          <TooltipTrigger asChild>
            <button
              type="button"
              className="inline-flex cursor-help items-center text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground"
              aria-label={`${label}说明`}
            >
              <CircleHelp className="size-3.5" />
            </button>
          </TooltipTrigger>
          <TooltipContent className="max-w-xs">{hint}</TooltipContent>
        </Tooltip>
      )}
    </div>
  );
}

export const visibilityOptions: { value: Visibility; label: string }[] = [
  { value: 'private', label: '仅自己' },
  { value: 'public', label: '公开' },
];

/** 资源卡片上的可见范围标签。 */
export const VisibilityTag = ({ visibility }: { visibility: Visibility }) => (
  <Badge
    variant="outline"
    className={cn(
      'font-normal',
      visibility === 'public'
        ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
        : 'border-border bg-muted text-muted-foreground',
    )}
  >
    {visibilityOptions.find((o) => o.value === visibility)!.label}
  </Badge>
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
    <PageFilters>
      <SegmentedControl<Scope>
        value={scope}
        onChange={onScopeChange}
        aria-label="资源范围"
        options={[
          { value: 'mine', label: '个人' },
          { value: 'shared', label: '共享资源' },
        ]}
      />
      <SearchInput
        value={keyword}
        onChange={onKeywordChange}
        placeholder={placeholder}
        className="w-full md:w-[260px]"
      />
      <Select disabled>
        <SelectTrigger className="w-full sm:w-[160px]" aria-label="业务域筛选（暂未开放）">
          <SelectValue placeholder="业务域 · 暂未开放" />
        </SelectTrigger>
      </Select>
      <Button type="button" variant="outline" onClick={() => onKeywordChange('')}>
        重置
      </Button>
    </PageFilters>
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
  const cardBody = (
    <>
      <div className="flex items-center gap-3">
        <span className="inline-flex size-9 shrink-0 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-primary">
          {icon}
        </span>
        <h3
          className="min-w-0 flex-1 truncate text-base font-semibold text-foreground"
          title={title}
        >
          {title}
        </h3>
        {extra && (
          <span
            className="inline-flex shrink-0 items-center"
            onClick={(e) => e.stopPropagation()}
            onKeyDown={(e) => e.stopPropagation()}
          >
            {extra}
          </span>
        )}
      </div>
      <p className="truncate text-sm text-muted-foreground">{description}</p>
      <div className="flex items-center justify-between gap-2">
        <span className="min-w-0 truncate text-xs text-[var(--nw-text-tertiary)]">{meta}</span>
        {tag}
      </div>
    </>
  );

  if (!onOpen) {
    return (
      <article className="flex min-w-0 flex-col gap-3 rounded-lg border border-border bg-card p-4">
        {cardBody}
      </article>
    );
  }

  return (
    <ReducedMotionConfig>
      <ClickableCard onOpen={onOpen}>{cardBody}</ClickableCard>
    </ReducedMotionConfig>
  );
}

function ClickableCard({ onOpen, children }: { onOpen: () => void; children: ReactNode }) {
  const reduce = useShouldReduceMotion();

  const onKeyDown = (e: KeyboardEvent<HTMLElement>) => {
    if (e.target !== e.currentTarget) return;
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      onOpen();
    }
  };

  return (
    <motion.article
      role="button"
      tabIndex={0}
      onClick={onOpen}
      onKeyDown={onKeyDown}
      whileTap={reduce ? undefined : { scale: 0.99 }}
      className="flex min-w-0 cursor-pointer flex-col gap-3 rounded-lg border border-border bg-card p-4 transition-[transform,border-color,box-shadow] duration-150 outline-none hover:-translate-y-0.5 hover:border-[var(--nw-primary-border)] hover:shadow-sm focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50"
    >
      {children}
    </motion.article>
  );
}

const PAGE_SIZES = [12, 24, 48];

/** 卡片网格，超过一页时在底部分页。 */
export function ResourceGrid<T>({ items, render }: { items: T[]; render: (item: T) => ReactNode }) {
  const { pageItems, pagination } = usePagination(items, PAGE_SIZES[0]);

  return (
    <div className="flex flex-col gap-4">
      <div className="grid grid-cols-[repeat(auto-fill,minmax(min(300px,100%),1fr))] gap-4">
        {pageItems.map(render)}
      </div>
      <PaginationBar
        align="end"
        pageSizeOptions={PAGE_SIZES}
        showSizeChanger
        hideOnSinglePage
        {...pagination}
      />
    </div>
  );
}

/** 列表加载中的卡片骨架网格。 */
export function CardGridSkeleton() {
  return (
    <div className="grid grid-cols-[repeat(auto-fill,minmax(min(300px,100%),1fr))] gap-4">
      {Array.from({ length: 6 }, (_, i) => (
        <div key={i} className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4">
          <div className="flex items-center gap-3">
            <Skeleton className="size-9 rounded-lg" />
            <Skeleton className="h-5 flex-1" />
          </div>
          <Skeleton className="h-4 w-4/5" />
          <div className="flex items-center justify-between">
            <Skeleton className="h-3.5 w-24" />
            <Skeleton className="h-5 w-12 rounded-full" />
          </div>
        </div>
      ))}
    </div>
  );
}
