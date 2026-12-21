import type {
  ApprovalTicketKind,
  ApprovalTicketState,
  GrantAccessLevel,
  GranteeType,
  ResourceType,
} from '@/api/governance';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

export {
  OWNER_SCOPE_LABELS,
  PUBLISH_STATUS_LABELS,
  SHARE_SCOPE_LABELS,
  shareScopeLabel,
  OwnerScopeBadge,
  PublishStatusBadge,
} from '@/components/ResourceBadges';

export const RESOURCE_TYPE_LABELS: Record<ResourceType, string> = {
  model: '模型',
  agent: 'AI员工',
  skill: '技能',
  mcp_connection: '连接器',
};

export const GRANTEE_TYPE_LABELS: Record<GranteeType, string> = {
  platform_all: '平台全员',
  tenant: '单位',
  org_subtree: '组织及子部门',
  org_unit: '指定组织',
  role: '角色',
  collab_space: '协作群',
  user: '成员',
};

export const ACCESS_LEVEL_LABELS: Record<GrantAccessLevel, string> = {
  use: '使用',
  manage: '管理',
};

export const TICKET_KIND_LABELS: Record<ApprovalTicketKind, string> = {
  model_publish: '模型发布',
  agent_publish: 'AI员工发布',
  skill_publish: '技能发布',
  mcp_publish: '连接器发布',
  mcp_access_request: '连接器使用申请',
};

export const TICKET_STATE_LABELS: Record<ApprovalTicketState, string> = {
  pending: '待审批',
  approved: '已通过',
  rejected: '已驳回',
  cancelled: '已撤回',
};

export const CHAIN_STEP_STATUS_LABELS: Record<string, string> = {
  pending: '待审批',
  waiting: '排队中',
  approved: '已通过',
  rejected: '已驳回',
  skipped: '已跳过',
  skipped_self: '已跳过',
  escalated: '已转上级',
  cancelled: '已撤回',
};

export function TicketStateBadge({
  state,
  className,
}: {
  state: ApprovalTicketState;
  className?: string;
}) {
  const tone =
    state === 'approved'
      ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
      : state === 'pending'
        ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
        : state === 'rejected'
          ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]'
          : 'border-border bg-muted text-muted-foreground';

  return (
    <Badge variant="outline" className={cn('font-normal', tone, className)}>
      {TICKET_STATE_LABELS[state]}
    </Badge>
  );
}
