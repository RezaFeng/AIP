import type { OrgUnit } from '@/api/tenants';

/** 后端组织架构最大层级（根为 1）。 */
export const MAX_ORG_DEPTH = 12;

export interface OrgTreeNode {
  org: OrgUnit;
  children: OrgTreeNode[];
}

export interface OrgTree {
  roots: OrgTreeNode[];
  byId: Map<number, OrgUnit>;
}

const byOrder = (a: OrgUnit, b: OrgUnit) => a.sort_order - b.sort_order || a.id - b.id;

/** 解析物化路径（如 `/1/14/89/`）中的全部组织单元 ID。 */
export function parseOrgPathIds(path: string): number[] {
  return path
    .split('/')
    .filter((part) => /^\d+$/.test(part))
    .map(Number);
}

export function buildOrgTree(orgs: OrgUnit[]): OrgTree {
  const byId = new Map(orgs.map((org) => [org.id, org]));
  const nodes = new Map(orgs.map((org) => [org.id, { org, children: [] as OrgTreeNode[] }]));
  const roots: OrgTreeNode[] = [];
  for (const org of [...orgs].sort(byOrder)) {
    const node = nodes.get(org.id)!;
    const parent = org.parent_id === null ? undefined : nodes.get(org.parent_id);
    if (parent) parent.children.push(node);
    else roots.push(node);
  }
  return { roots, byId };
}

/** 按树的先序展开为扁平列表（父在前，同级按排序号）。 */
export function flattenOrgTree(roots: OrgTreeNode[]): OrgUnit[] {
  return roots.flatMap((node) => [node.org, ...flattenOrgTree(node.children)]);
}

/** 将组织列表按层级先序展开并附带缩进深度（孤儿节点兜底追加在末尾，深度为 0）。 */
export function flattenOrgTreeWithDepth(orgs: OrgUnit[]): { org: OrgUnit; depth: number }[] {
  const { roots } = buildOrgTree(orgs);
  const result: { org: OrgUnit; depth: number }[] = [];
  const visit = (nodes: OrgTreeNode[], depth: number) => {
    for (const node of nodes) {
      result.push({ org: node.org, depth });
      visit(node.children, depth + 1);
    }
  };
  visit(roots, 0);
  if (result.length < orgs.length) {
    const seen = new Set(result.map((item) => item.org.id));
    for (const org of orgs) {
      if (!seen.has(org.id)) result.push({ org, depth: 0 });
    }
  }
  return result;
}

/** 以 ` / ` 连接的组织全路径名称。 */
export function formatOrgPath(org: OrgUnit, byId: Map<number, OrgUnit>): string {
  return parseOrgPathIds(org.path)
    .map((id) => byId.get(id)?.name)
    .filter(Boolean)
    .join(' / ');
}

/** 目标组织自身及全部下级的 ID。 */
export function collectSubtreeIds(target: OrgUnit, orgs: OrgUnit[]): Set<number> {
  return new Set(orgs.filter((org) => org.path.startsWith(target.path)).map((org) => org.id));
}

/** 目标组织子树相对目标自身的最大深度（无下级为 0）。 */
export function getMaxRelativeDepth(target: OrgUnit, orgs: OrgUnit[]): number {
  return orgs
    .filter((org) => org.path.startsWith(target.path))
    .reduce((max, org) => Math.max(max, org.depth - target.depth), 0);
}

/** 移动组织时可选的新上级：排除自身与全部下级，且移动后子树不超过最大层级。 */
export function movableParentOptions(target: OrgUnit, orgs: OrgUnit[]): OrgUnit[] {
  const excluded = collectSubtreeIds(target, orgs);
  const subtreeDepth = getMaxRelativeDepth(target, orgs);
  return orgs
    .filter((org) => !excluded.has(org.id) && org.id !== target.parent_id)
    .filter((org) => org.depth + 1 + subtreeDepth <= MAX_ORG_DEPTH)
    .sort(byOrder);
}
