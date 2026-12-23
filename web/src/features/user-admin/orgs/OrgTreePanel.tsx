import { ChevronRight, Ellipsis, FolderTree, Lock, Network, Plus } from 'lucide-react';
import { useMemo, useState } from 'react';
import type { OrgUnit } from '@/api/tenants';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { ORG_UNIT_KIND_LABELS, type OrgTree, type OrgTreeNode } from '../constants';

export type OrgAction =
  | { type: 'create'; parent: OrgUnit }
  | { type: 'edit'; org: OrgUnit }
  | { type: 'move'; org: OrgUnit }
  | { type: 'delete'; org: OrgUnit };

interface Props {
  tree: OrgTree;
  loading: boolean;
  /** 当前筛选的组织；null 表示全部组织。 */
  selectedId: number | null;
  onSelect: (id: number | null) => void;
  /** 当前账号是否拥有组织管理权限。 */
  editable: boolean;
  /** 组织架构由外部目录只读同步，禁止本地手工修改。 */
  externalReadonly: boolean;
  onAction: (action: OrgAction) => void;
}

interface NodeContext {
  selectedId: number | null;
  collapsed: Set<number>;
  visibleIds: Set<number> | null;
  menuEnabled: boolean;
  onToggle: (id: number) => void;
  onSelect: (id: number | null) => void;
  onAction: (action: OrgAction) => void;
}

function collectVisibleIds(roots: OrgTreeNode[], keyword: string): Set<number> {
  const visible = new Set<number>();
  const needle = keyword.trim().toLowerCase();
  const walk = (node: OrgTreeNode): boolean => {
    const childMatched = node.children.map(walk).some(Boolean);
    const selfMatched =
      node.org.name.toLowerCase().includes(needle) || node.org.code.toLowerCase().includes(needle);
    if (selfMatched || childMatched) visible.add(node.org.id);
    return selfMatched || childMatched;
  };
  roots.forEach(walk);
  return visible;
}

/** 组织架构树：选中节点筛选成员，节点菜单维护组织。 */
export function OrgTreePanel({
  tree,
  loading,
  selectedId,
  onSelect,
  editable,
  externalReadonly,
  onAction,
}: Props) {
  const [keyword, setKeyword] = useState('');
  const [collapsed, setCollapsed] = useState<Set<number>>(new Set());
  const searching = keyword.trim() !== '';
  const visibleIds = useMemo(
    () => (searching ? collectVisibleIds(tree.roots, keyword) : null),
    [searching, tree.roots, keyword],
  );

  const toggle = (id: number) =>
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (!next.delete(id)) next.add(id);
      return next;
    });

  const context: NodeContext = {
    selectedId,
    collapsed,
    visibleIds,
    menuEnabled: editable && !externalReadonly,
    onToggle: toggle,
    onSelect,
    onAction,
  };

  const createParent =
    (selectedId !== null ? tree.byId.get(selectedId) : undefined) ?? tree.roots[0]?.org;

  return (
    <section
      aria-label="组织架构"
      className="flex w-full shrink-0 flex-col gap-3 rounded-xl border border-border bg-card p-3 lg:w-[264px]"
    >
      <div className="flex items-center justify-between gap-2 px-1">
        <h2 className="text-sm font-medium text-foreground">组织架构</h2>
        {externalReadonly ? (
          <Tooltip>
            <TooltipTrigger
              render={
                <Badge variant="outline" className="gap-1 font-normal text-muted-foreground" />
              }
            >
              <Lock />
              外部目录只读
            </TooltipTrigger>
            <TooltipContent>组织架构由外部目录同步，不能在此手工修改</TooltipContent>
          </Tooltip>
        ) : (
          editable &&
          createParent && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              className="text-primary hover:text-primary"
              onClick={() => onAction({ type: 'create', parent: createParent })}
            >
              <Plus />
              新建
            </Button>
          )
        )}
      </div>

      <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索组织名称或编码" />

      <div className="flex max-h-[320px] flex-col gap-1 overflow-y-auto lg:max-h-[calc(100dvh-20rem)]">
        <button
          type="button"
          aria-pressed={selectedId === null}
          onClick={() => onSelect(null)}
          className={cn(
            'flex cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
            selectedId === null
              ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
              : 'text-foreground hover:bg-accent/60',
          )}
        >
          <Network className="size-4 shrink-0" />
          全部组织
        </button>

        {loading ? (
          <div className="flex flex-col gap-2 p-2">
            {Array.from({ length: 4 }, (_, i) => (
              <Skeleton key={i} className="h-6 w-full" />
            ))}
          </div>
        ) : tree.roots.length === 0 ? (
          <EmptyState compact icon={<FolderTree className="size-6" />} title="暂无组织" />
        ) : visibleIds && visibleIds.size === 0 ? (
          <EmptyState compact title="没有匹配的组织" />
        ) : (
          <ul role="tree" aria-label="组织架构树" className="flex flex-col gap-0.5">
            {tree.roots.map((node) => (
              <OrgNode key={node.org.id} node={node} level={0} context={context} />
            ))}
          </ul>
        )}
      </div>
    </section>
  );
}

function OrgNode({
  node,
  level,
  context,
}: {
  node: OrgTreeNode;
  level: number;
  context: NodeContext;
}) {
  const { org, children } = node;
  const { selectedId, collapsed, visibleIds, menuEnabled, onToggle, onSelect, onAction } = context;
  if (visibleIds && !visibleIds.has(org.id)) return null;

  const hasChildren = children.length > 0;
  const expanded = visibleIds !== null || !collapsed.has(org.id);
  const selected = selectedId === org.id;
  const isRoot = org.parent_id === null;

  return (
    <li
      role="treeitem"
      aria-selected={selected}
      aria-expanded={hasChildren ? expanded : undefined}
      aria-level={level + 1}
    >
      <div
        className={cn(
          'group flex items-center gap-1 rounded-md pr-1 transition-colors',
          selected ? 'bg-[var(--nw-primary-subtle)]' : 'hover:bg-accent/60',
        )}
        style={{ paddingLeft: level * 16 }}
      >
        {hasChildren ? (
          <button
            type="button"
            aria-label={expanded ? `收起 ${org.name}` : `展开 ${org.name}`}
            onClick={() => onToggle(org.id)}
            className="flex size-6 shrink-0 cursor-pointer items-center justify-center rounded-md text-muted-foreground outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
          >
            <ChevronRight
              className={cn(
                'size-3.5 transition-transform motion-reduce:transition-none',
                expanded && 'rotate-90',
              )}
            />
          </button>
        ) : (
          <span className="size-6 shrink-0" aria-hidden="true" />
        )}

        <button
          type="button"
          onClick={() => onSelect(org.id)}
          className={cn(
            'flex min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-md py-1.5 text-left text-sm outline-none focus-visible:ring-2 focus-visible:ring-ring',
            selected ? 'font-medium text-[var(--nw-type-accent)]' : 'text-foreground',
          )}
        >
          <span className="truncate">{org.name}</span>
          <span className="shrink-0 text-xs font-normal text-muted-foreground">
            {ORG_UNIT_KIND_LABELS[org.unit_kind]}
          </span>
        </button>

        {menuEnabled && (
          <DropdownMenu>
            <DropdownMenuTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`组织操作：${org.name}`}
                  className="lg:opacity-0 lg:group-hover:opacity-100 lg:focus-visible:opacity-100 lg:data-popup-open:opacity-100"
                />
              }
            >
              <Ellipsis />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onClick={() => onAction({ type: 'create', parent: org })}>
                新建下级组织
              </DropdownMenuItem>
              <DropdownMenuItem onClick={() => onAction({ type: 'edit', org })}>
                编辑组织
              </DropdownMenuItem>
              {!isRoot && (
                <>
                  <DropdownMenuItem onClick={() => onAction({ type: 'move', org })}>
                    移动组织
                  </DropdownMenuItem>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem
                    variant="destructive"
                    onClick={() => onAction({ type: 'delete', org })}
                  >
                    删除组织
                  </DropdownMenuItem>
                </>
              )}
            </DropdownMenuContent>
          </DropdownMenu>
        )}
      </div>

      {hasChildren && expanded && (
        <ul role="group" className="flex flex-col gap-0.5">
          {children.map((child) => (
            <OrgNode key={child.org.id} node={child} level={level + 1} context={context} />
          ))}
        </ul>
      )}
    </li>
  );
}
