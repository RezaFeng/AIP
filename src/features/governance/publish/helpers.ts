import type { ApprovalMode, McpConnectionTool } from '@/api/extensions';
import type { GranteeType, ResourceType } from '@/api/governance';
import type { OrgUnit } from '@/api/tenants';
import {
  APPROVAL_MODE_LABELS,
  toolEffectOf,
  USER_BINDING_MODE_LABELS,
} from '@/features/extensions/connectors/connector';
import { GRANTEE_TYPE_LABELS } from '../labels';
import type { McpGrantPolicyState, PublishableAsset, PublishLayer, StagedGrant } from './types';

export const PLATFORM_GRANTEE_TYPES: readonly GranteeType[] = ['platform_all', 'tenant'];

export const TENANT_GRANTEE_TYPES: readonly GranteeType[] = [
  'tenant',
  'org_subtree',
  'org_unit',
  'role',
  'collab_space',
  'user',
];

export const MCP_ACCESS_TIERS: readonly ApprovalMode[] = [
  'inherit',
  'read_only',
  'controlled_write',
  'auto_approve',
];

export const DEPENDENCY_RESOURCE_TYPE_LABELS: Record<string, string> = {
  agent: 'AI员工',
  skill: '技能',
  mcp_connection: '连接器',
  model: '模型',
};

const BROAD_GRANTEE_TYPES: ReadonlySet<GranteeType> = new Set([
  'platform_all',
  'tenant',
  'org_subtree',
  'org_unit',
  'role',
]);

export function isBroadShareTarget(granteeType: GranteeType): boolean {
  return BROAD_GRANTEE_TYPES.has(granteeType);
}

export function hasBroadCredentialShare(
  stagedGrants: readonly StagedGrant[],
  draft?: { granteeType: GranteeType; allowCredentials: boolean },
): boolean {
  if (draft && draft.allowCredentials && isBroadShareTarget(draft.granteeType)) {
    return true;
  }
  return stagedGrants.some(
    (grant) =>
      grant.policy_payload?.allow_credentials === true && isBroadShareTarget(grant.grantee_type),
  );
}

export function granteeTypeOptionLabel(type: GranteeType, publishLayer: PublishLayer): string {
  if (type === 'tenant' && publishLayer === 'tenant') {
    return '当前单位全员';
  }
  return GRANTEE_TYPE_LABELS[type];
}

export function buildMcpPolicyPayload(
  asset: PublishableAsset,
  policy: McpGrantPolicyState,
): Record<string, unknown> {
  if (asset.resourceType !== 'mcp_connection') return {};
  const payload: Record<string, unknown> = {
    selection_mode: policy.selectionMode,
    access_tier: policy.accessTier,
  };
  if (policy.selectionMode === 'selected') {
    payload.allowed_tool_names = policy.allowedTools;
  }
  if (asset.mcpHasStaticCredentials && !asset.mcpPerUserMode) {
    payload.allow_credentials = policy.allowCredentials;
  }
  return payload;
}

/** 将连接器授权策略提取为独立标签文案（不使用中点拼接）。 */
export function extractPolicyTags(
  resourceType: ResourceType,
  payload?: Record<string, unknown>,
): string[] {
  if (resourceType !== 'mcp_connection' || !payload) return [];
  const tags: string[] = [];
  if (payload.selection_mode === 'selected') {
    const names = Array.isArray(payload.allowed_tool_names) ? payload.allowed_tool_names : [];
    tags.push(`指定 ${names.length} 项工具`);
  }
  const tier = payload.access_tier;
  if (typeof tier === 'string' && tier in APPROVAL_MODE_LABELS) {
    tags.push(`执行权限：${APPROVAL_MODE_LABELS[tier as keyof typeof APPROVAL_MODE_LABELS]}`);
  }
  if (payload.allow_credentials === true) {
    tags.push('权限来源：共享我的凭据');
  }
  return tags;
}

export function resolveCredentialSourceLabel(asset: PublishableAsset): string {
  if (asset.mcpUserBindingMode && asset.mcpUserBindingMode !== 'none') {
    return `调用者个人凭据（${USER_BINDING_MODE_LABELS[asset.mcpUserBindingMode]}）`;
  }
  if (asset.mcpPropagateUserIdentity || asset.mcpPerUserMode) {
    return '调用者身份透传';
  }
  if (asset.mcpHasStaticCredentials) {
    return '连接器静态凭据';
  }
  return '无需凭据';
}

export function partitionMcpTools(tools: readonly McpConnectionTool[] = []): {
  enabledTools: McpConnectionTool[];
  readTools: McpConnectionTool[];
  writeTools: McpConnectionTool[];
} {
  const enabledTools = tools.filter((t) => t.enabled !== false);
  const readTools: McpConnectionTool[] = [];
  const writeTools: McpConnectionTool[] = [];
  for (const tool of enabledTools) {
    if (toolEffectOf(tool) === 'read') {
      readTools.push(tool);
    } else {
      writeTools.push(tool);
    }
  }
  return { enabledTools, readTools, writeTools };
}

export function flattenOrgTree(orgs: OrgUnit[]): { org: OrgUnit; depth: number }[] {
  const byParent = new Map<number | null, OrgUnit[]>();
  for (const org of orgs) {
    const key = org.parent_id ?? null;
    const list = byParent.get(key) ?? [];
    list.push(org);
    byParent.set(key, list);
  }
  for (const list of byParent.values()) {
    list.sort((a, b) => a.sort_order - b.sort_order || a.id - b.id);
  }
  const result: { org: OrgUnit; depth: number }[] = [];
  const visit = (parentId: number | null, depth: number) => {
    const children = byParent.get(parentId) ?? [];
    for (const child of children) {
      result.push({ org: child, depth });
      visit(child.id, depth + 1);
    }
  };
  visit(null, 0);
  if (result.length < orgs.length) {
    const seen = new Set(result.map((r) => r.org.id));
    for (const org of orgs) {
      if (!seen.has(org.id)) result.push({ org, depth: 0 });
    }
  }
  return result;
}
