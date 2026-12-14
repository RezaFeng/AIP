import { useQuery } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowLeft,
  BookOpen,
  ChevronDown,
  Plug,
  RefreshCw,
  Trash2,
} from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { agentApi } from '@/api/agents';
import {
  spaceApi,
  type Space,
  type SpaceAccessTier,
  type SpaceAgent,
  type SpaceApprovalPolicy,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { MemberAvatar } from '@/components/EntityAvatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useConnectors } from '@/features/extensions/connectors/queries';
import { useSkills } from '@/features/extensions/skills/queries';
import { cn } from '@/lib/utils';
import { useSessionModels } from '../queries';
import { ACCESS_TIER_OPTIONS, accessTierLabel } from './accessTier';
import { useSpaceCache } from './queries';

const APPROVAL_POLICY_LABELS: Record<SpaceApprovalPolicy, string> = {
  trigger_user: '发起人或管理员',
  space_admin: '仅群主与管理员',
  agent_owner: '仅 AI员工所有者',
};

interface Props {
  space: Space;
  agent: SpaceAgent;
  canManage: boolean;
  onBack: () => void;
  onRemoved: () => void;
}

/** AI员工能力详情直达页（点击成员矩阵中 AI员工头像直接进入，无中间弹窗）。 */
export function SpaceAgentDetailView({ space, agent, canManage, onBack, onRemoved }: Props) {
  const cache = useSpaceCache();
  const { data: models = [] } = useSessionModels();
  const { data: allSkills = [] } = useSkills();
  const { data: allConnectors = [] } = useConnectors();
  const [skillsOpen, setSkillsOpen] = useState(true);
  const [connectorsOpen, setConnectorsOpen] = useState(true);
  const [updating, setUpdating] = useState(false);

  const agentId = agent.agent_id ?? null;
  const detailQuery = useQuery({
    queryKey: ['space-agent-detail', agentId],
    queryFn: () => agentApi.get(agentId!),
    enabled: agentId !== null,
    retry: false,
  });

  const detail = detailQuery.data;
  const modelName =
    detail?.default_model_id != null
      ? (models.find((m) => m.id === detail.default_model_id)?.display_name ?? '平台默认模型')
      : '平台默认模型';

  const boundSkills = (detail?.skill_ids ?? []).map((id) => {
    const found = allSkills.find((s) => s.id === id);
    return {
      id,
      name: found?.name || `技能 #${id}`,
      description: found?.description || '',
    };
  });

  const boundConnectors = (detail?.mcp_connections ?? []).map((conn) => {
    const found = allConnectors.find((c) => c.id === conn.connection_id);
    return {
      id: conn.connection_id,
      name: found?.name || `连接器 #${conn.connection_id}`,
      toolCount: conn.allowed_tool_names?.length ?? found?.tools?.length ?? 0,
      approval:
        conn.approval_mode === 'always' || conn.approval_mode === 'writes' ? '手动授权' : '只读',
    };
  });

  const handleTierChange = async (next: SpaceAccessTier) => {
    if (!canManage || agentId === null || agent.access_tier === next) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { access_tier: next });
      await cache.refreshMembers(space.id);
      toast.success(`已将「${agent.name}」调整为${accessTierLabel(next)}`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改执行权限失败');
    } finally {
      setUpdating(false);
    }
  };

  const handleApprovalChange = async (next: SpaceApprovalPolicy) => {
    if (!canManage || agentId === null || agent.approval_policy === next) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { approval_policy: next });
      await cache.refreshMembers(space.id);
      toast.success('已更新写操作审批归属');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新审批归属失败');
    } finally {
      setUpdating(false);
    }
  };

  const handleReauthorize = async () => {
    if (!canManage || agentId === null) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { enabled: true });
      await cache.refreshMembers(space.id);
      toast.success(`已重新授权并启用「${agent.name}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '重新授权失败');
    } finally {
      setUpdating(false);
    }
  };

  const handleRemove = async () => {
    if (!canManage || agentId === null) return;
    const ok = await confirmDialog({
      title: `移出「${agent.name}」？`,
      description: '移出后将终止该 AI员工在当前协作群的在途任务。',
      confirmText: '移出',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.removeAgent(space.id, agentId);
      await cache.refreshMembers(space.id);
      toast.success(`已移出「${agent.name}」`);
      onRemoved();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '移出 AI员工失败');
    }
  };

  return (
    <div className="flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 items-center justify-between border-b border-border px-4 py-2.5">
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={onBack}
          className="-ml-2 gap-1.5 px-2 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeft className="size-4" />
          <span>返回群详情</span>
        </Button>
      </div>

      <div className="flex min-h-0 flex-1 flex-col gap-5 overflow-y-auto overscroll-contain p-5">
        <div className="flex flex-col items-center gap-2.5 text-center">
          <MemberAvatar
            name={agent.name}
            kind="agent"
            size="lg"
            showAgentCornerBadge
            warningDot={!agent.credential_healthy}
          />
          <div className="flex flex-wrap items-center justify-center gap-1.5">
            <h3 className="text-base font-semibold text-foreground">{agent.name}</h3>
            <Badge
              variant="outline"
              className={cn(
                'text-[11px] font-medium',
                agent.credential_healthy
                  ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
                  : 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
              )}
            >
              {agent.credential_healthy ? '凭据健康' : '凭据异常'}
            </Badge>
          </div>
          {agent.description && (
            <p className="max-w-xs text-xs leading-relaxed text-muted-foreground">
              {agent.description}
            </p>
          )}
        </div>

        {!agent.credential_healthy && (
          <div className="flex flex-col gap-2 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] p-3 text-xs text-[var(--nw-warning-strong)]">
            <div className="flex items-start gap-2">
              <AlertTriangle className="mt-0.5 size-4 shrink-0 text-[var(--nw-warning)]" />
              <span>{agent.credential_notice || '当前权限来源凭据已失效，请重新授权后使用。'}</span>
            </div>
            {canManage && (
              <Button
                type="button"
                variant="outline"
                size="xs"
                loading={updating}
                onClick={() => void handleReauthorize()}
                className="self-end border-[var(--nw-warning-border)] bg-card text-[var(--nw-warning-strong)]"
              >
                <RefreshCw className="size-3" />
                重新授权启用
              </Button>
            )}
          </div>
        )}

        <div className="divide-y divide-[var(--nw-border-subtle)] rounded-xl border border-border bg-card">
          <div className="flex items-center justify-between gap-3 px-3.5 py-2.5 text-xs">
            <span className="text-muted-foreground">默认模型</span>
            <span className="truncate font-medium text-foreground">{modelName}</span>
          </div>
          <div className="flex items-center justify-between gap-3 px-3.5 py-2.5 text-xs">
            <span className="text-muted-foreground">权限来源</span>
            <span className="truncate font-medium text-foreground">
              {agent.delegated_by_name ? `${agent.delegated_by_name} 委托共用` : '群内共用'}
            </span>
          </div>
        </div>

        <Collapsible open={skillsOpen} onOpenChange={setSkillsOpen} className="flex flex-col gap-2">
          <CollapsibleTrigger className="flex w-full cursor-pointer items-center justify-between rounded-lg px-1 py-1 text-xs font-semibold text-foreground hover:bg-muted/60">
            <span className="flex items-center gap-1.5">
              <BookOpen className="size-3.5 text-primary" />
              <span>已挂载技能</span>
              <Badge variant="secondary" className="h-4.5 px-1.5 text-[11px] font-medium">
                {boundSkills.length || agent.skill_count}
              </Badge>
            </span>
            <ChevronDown
              className={cn(
                'size-3.5 text-muted-foreground transition-transform',
                skillsOpen && 'rotate-180',
              )}
            />
          </CollapsibleTrigger>
          <CollapsibleContent>
            {boundSkills.length > 0 ? (
              <div className="flex max-h-44 flex-col gap-1.5 overflow-y-auto rounded-xl border border-border bg-[var(--nw-surface-muted)] p-2">
                {boundSkills.map((skill) => (
                  <div
                    key={skill.id}
                    className="flex flex-col gap-0.5 rounded-lg bg-card px-3 py-2"
                  >
                    <span className="truncate text-xs font-medium text-foreground">
                      {skill.name}
                    </span>
                    {skill.description && (
                      <span className="truncate text-[11px] text-muted-foreground">
                        {skill.description}
                      </span>
                    )}
                  </div>
                ))}
              </div>
            ) : (
              <p className="rounded-xl border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5 text-xs text-muted-foreground">
                {agent.skill_count > 0 ? `已挂载 ${agent.skill_count} 项技能` : '暂未挂载技能'}
              </p>
            )}
          </CollapsibleContent>
        </Collapsible>

        <Collapsible
          open={connectorsOpen}
          onOpenChange={setConnectorsOpen}
          className="flex flex-col gap-2"
        >
          <CollapsibleTrigger className="flex w-full cursor-pointer items-center justify-between rounded-lg px-1 py-1 text-xs font-semibold text-foreground hover:bg-muted/60">
            <span className="flex items-center gap-1.5">
              <Plug className="size-3.5 text-primary" />
              <span>已接入连接器</span>
              <Badge variant="secondary" className="h-4.5 px-1.5 text-[11px] font-medium">
                {boundConnectors.length}
              </Badge>
            </span>
            <ChevronDown
              className={cn(
                'size-3.5 text-muted-foreground transition-transform',
                connectorsOpen && 'rotate-180',
              )}
            />
          </CollapsibleTrigger>
          <CollapsibleContent>
            {boundConnectors.length > 0 ? (
              <div className="flex max-h-44 flex-col gap-1.5 overflow-y-auto rounded-xl border border-border bg-[var(--nw-surface-muted)] p-2">
                {boundConnectors.map((conn) => (
                  <div
                    key={conn.id}
                    className="flex items-center justify-between gap-2 rounded-lg bg-card px-3 py-2"
                  >
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-xs font-medium text-foreground">
                        {conn.name}
                      </div>
                      <div className="text-[11px] text-muted-foreground">
                        {conn.toolCount} 项工具
                      </div>
                    </div>
                    <Badge
                      variant="outline"
                      className={cn(
                        'shrink-0 text-[11px] font-normal',
                        conn.approval === '手动授权'
                          ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                          : 'border-border bg-muted text-muted-foreground',
                      )}
                    >
                      {conn.approval}
                    </Badge>
                  </div>
                ))}
              </div>
            ) : (
              <p className="rounded-xl border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5 text-xs text-muted-foreground">
                暂未接入连接器
              </p>
            )}
          </CollapsibleContent>
        </Collapsible>

        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between">
            <span className="text-xs font-semibold text-foreground">本群执行权限档位</span>
            {canManage && <span className="text-[11px] text-muted-foreground">管理员可调</span>}
          </div>
          <div className="grid grid-cols-3 gap-1.5 rounded-lg bg-muted p-1">
            {ACCESS_TIER_OPTIONS.map((opt) => {
              const active = agent.access_tier === opt.value;
              const disabled = !canManage || updating || Boolean(opt.disabled);
              const btn = (
                <button
                  key={opt.value}
                  type="button"
                  disabled={disabled}
                  onClick={() => {
                    if (opt.value === 'read_only' || opt.value === 'controlled_write') {
                      void handleTierChange(opt.value);
                    }
                  }}
                  className={cn(
                    'h-8 rounded-md px-2 text-xs font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    active
                      ? 'bg-card text-primary shadow-xs'
                      : 'text-muted-foreground hover:text-foreground',
                    disabled && 'cursor-not-allowed opacity-55 hover:text-muted-foreground',
                  )}
                >
                  {opt.label}
                </button>
              );

              if (opt.pendingHint) {
                return (
                  <Tooltip key={opt.value}>
                    <TooltipTrigger render={<span className="inline-flex flex-1" />}>
                      <span className="w-full">{btn}</span>
                    </TooltipTrigger>
                    <TooltipContent>{opt.pendingHint}</TooltipContent>
                  </Tooltip>
                );
              }
              return btn;
            })}
          </div>
        </div>

        <div className="flex flex-col gap-1.5">
          <span className="text-xs font-semibold text-foreground">写操作审批归属</span>
          <Select
            value={agent.approval_policy}
            disabled={!canManage || updating}
            onValueChange={(val) => {
              if (val) void handleApprovalChange(val as SpaceApprovalPolicy);
            }}
          >
            <SelectTrigger className="w-full">
              <SelectValue>{APPROVAL_POLICY_LABELS[agent.approval_policy]}</SelectValue>
            </SelectTrigger>
            <SelectContent>
              {(Object.entries(APPROVAL_POLICY_LABELS) as [SpaceApprovalPolicy, string][]).map(
                ([val, label]) => (
                  <SelectItem key={val} value={val}>
                    {label}
                  </SelectItem>
                ),
              )}
            </SelectContent>
          </Select>
        </div>

        {canManage && agentId !== null && (
          <div className="border-t border-border pt-3">
            <Button
              type="button"
              variant="ghost"
              className="w-full justify-center gap-1.5 text-destructive hover:bg-[var(--nw-error-bg)] hover:text-destructive"
              onClick={() => void handleRemove()}
            >
              <Trash2 className="size-4" />
              移出协作群
            </Button>
          </div>
        )}
      </div>
    </div>
  );
}
