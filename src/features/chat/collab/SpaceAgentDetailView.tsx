import { useQuery } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowLeft,
  BookOpen,
  ChevronDown,
  CircleHelp,
  Info,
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
import {
  AGENT_APPROVAL_MODE_LABELS,
  APPROVAL_MODE_LABELS,
  approvalModeOf,
  connectionApprovalModeOf,
  resolveBindingApprovalMode,
} from '@/features/extensions/connectors/connector';
import { useConnectors } from '@/features/extensions/connectors/queries';
import { useSkills } from '@/features/extensions/skills/queries';
import { cn } from '@/lib/utils';
import { useSessionModels } from '../queries';
import {
  ACCESS_TIER_OPTIONS,
  SPACE_ACCESS_TIER_BOUNDARY_HINT,
  SPACE_ACCESS_TIER_SHORT_NOTE,
  SPACE_DEFAULT_TIER_LABELS,
  SPACE_WORKSPACE_MODE_HINT,
  SPACE_WORKSPACE_MODE_LABELS,
  SPACE_WORKSPACE_MODE_OPTIONS,
  accessTierLabel,
  concreteSpaceTierOf,
  formatEffectiveTierSummary,
  resolveEffectiveSpaceTier,
  spaceAccessTierOf,
  spaceWorkspaceModeOf,
  type SpaceWorkspaceMode,
} from './accessTier';
import {
  SPACE_APPROVAL_POLICY_HINT,
  SPACE_APPROVAL_POLICY_OPTIONS,
  SPACE_DEFAULT_APPROVAL_LABELS,
  concreteSpaceApprovalPolicyOf,
  formatEffectiveApprovalSummary,
  resolveEffectiveSpaceApprovalPolicy,
  spaceApprovalPolicyOf,
} from './approvalPolicy';
import { useSpaceCache } from './queries';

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
      ? (models.find((m) => m.id === detail.default_model_id)?.display_name ?? '跟随对话模型')
      : '跟随对话模型';

  const boundSkills = (detail?.skill_ids ?? []).map((id) => {
    const found = allSkills.find((s) => s.id === id);
    return {
      id,
      name: found?.name || `技能 #${id}`,
      description: found?.description || '',
    };
  });

  const spaceDefaultTier = concreteSpaceTierOf(space.default_access_tier);
  const configuredTier = spaceAccessTierOf(agent.access_tier);
  const effectiveTier = agent.effective_access_tier
    ? concreteSpaceTierOf(agent.effective_access_tier)
    : resolveEffectiveSpaceTier(configuredTier, spaceDefaultTier);
  const effectiveSummary = formatEffectiveTierSummary(
    configuredTier,
    effectiveTier,
    spaceDefaultTier,
  );

  const spaceDefaultPolicy = concreteSpaceApprovalPolicyOf(space.default_approval_policy);
  const configuredPolicy = spaceApprovalPolicyOf(agent.approval_policy);
  const effectivePolicy =
    agent.effective_approval_policy && agent.effective_approval_policy !== 'inherit'
      ? concreteSpaceApprovalPolicyOf(agent.effective_approval_policy)
      : resolveEffectiveSpaceApprovalPolicy(configuredPolicy, spaceDefaultPolicy);
  const effectiveApprovalSummary = formatEffectiveApprovalSummary(
    configuredPolicy,
    effectivePolicy,
    spaceDefaultPolicy,
  );
  const workspaceMode = spaceWorkspaceModeOf(agent.workspace_mode);

  const boundConnectors = (detail?.mcp_connections ?? []).map((conn) => {
    const found = allConnectors.find((c) => c.id === conn.connection_id);
    const toolCount =
      conn.selection_mode === 'selected'
        ? (conn.allowed_tool_names?.length ?? 0)
        : (found?.tools?.length ?? 0);
    const bindingMode = approvalModeOf(conn.approval_mode);
    const connCeiling = found ? connectionApprovalModeOf(found.approval_mode) : undefined;
    const effective = resolveBindingApprovalMode(bindingMode, connCeiling);
    const approval =
      bindingMode === 'inherit'
        ? connCeiling
          ? `继承连接器（${APPROVAL_MODE_LABELS[connCeiling]}）`
          : '继承连接器'
        : effective
          ? APPROVAL_MODE_LABELS[effective]
          : AGENT_APPROVAL_MODE_LABELS[bindingMode];
    return {
      id: conn.connection_id,
      name: found?.name || `连接器 #${conn.connection_id}`,
      toolCount,
      effectiveMode: effective ?? 'controlled_write',
      approval,
    };
  });

  const handleTierChange = async (next: SpaceAccessTier) => {
    if (!canManage || agentId === null || configuredTier === next) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { access_tier: next });
      await cache.refreshMembers(space.id);
      toast.success(
        next === 'inherit'
          ? `已将「${agent.name}」设为跟随群默认（${SPACE_DEFAULT_TIER_LABELS[spaceDefaultTier]}）`
          : `已将「${agent.name}」调整为${accessTierLabel(next)}`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改执行权限失败');
    } finally {
      setUpdating(false);
    }
  };

  const handleApprovalChange = async (next: SpaceApprovalPolicy) => {
    if (!canManage || agentId === null || configuredPolicy === next) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { approval_policy: next });
      await cache.refreshMembers(space.id);
      toast.success(
        next === 'inherit'
          ? `已将「${agent.name}」的工具审批设为跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[spaceDefaultPolicy]}）`
          : `已将「${agent.name}」的工具审批调整为${SPACE_DEFAULT_APPROVAL_LABELS[next]}`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新工具审批失败');
    } finally {
      setUpdating(false);
    }
  };

  const handleWorkspaceModeChange = async (next: SpaceWorkspaceMode) => {
    if (!canManage || agentId === null || workspaceMode === next) return;
    setUpdating(true);
    try {
      await spaceApi.updateAgent(space.id, agentId, { workspace_mode: next });
      await cache.refreshMembers(space.id);
      toast.success(`已将「${agent.name}」沙箱工作区切换为${SPACE_WORKSPACE_MODE_LABELS[next]}`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新沙箱工作区模式失败');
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

      <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain">
        <div className="flex flex-col gap-5 p-5">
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
                <span>
                  {agent.credential_notice || '当前权限来源凭据已失效，请重新授权后使用。'}
                </span>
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
            <div className="flex items-center justify-between gap-3 px-3.5 py-2.5 text-xs">
              <span className="text-muted-foreground">生效权限</span>
              <span className="truncate font-medium text-foreground">{effectiveSummary}</span>
            </div>
            <div className="flex items-center justify-between gap-3 px-3.5 py-2.5 text-xs">
              <span className="text-muted-foreground">生效审批</span>
              <span className="truncate font-medium text-foreground">
                {effectiveApprovalSummary}
              </span>
            </div>
            <div className="flex items-center justify-between gap-3 px-3.5 py-2.5 text-xs">
              <span className="text-muted-foreground">沙箱工作区</span>
              <span className="truncate font-medium text-foreground">
                {SPACE_WORKSPACE_MODE_LABELS[workspaceMode]}
              </span>
            </div>
          </div>

          <Collapsible
            open={skillsOpen}
            onOpenChange={setSkillsOpen}
            className="flex flex-col gap-2"
          >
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
                          conn.effectiveMode === 'controlled_write'
                            ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                            : conn.effectiveMode === 'auto_approve'
                              ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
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
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-1">
                <span className="text-xs font-semibold text-foreground">本群执行权限档位</span>
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <button
                        type="button"
                        aria-label="本群执行权限档位说明"
                        className="inline-flex cursor-help items-center text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      />
                    }
                  >
                    <CircleHelp className="size-3.5" />
                  </TooltipTrigger>
                  <TooltipContent className="max-w-xs">
                    {SPACE_ACCESS_TIER_BOUNDARY_HINT}
                  </TooltipContent>
                </Tooltip>
              </div>
              <Badge
                variant="outline"
                className="h-5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-normal text-[var(--nw-type-accent)]"
              >
                实际生效：{SPACE_DEFAULT_TIER_LABELS[effectiveTier]}
              </Badge>
            </div>
            <div className="grid grid-cols-2 gap-1.5 rounded-lg bg-muted p-1">
              {ACCESS_TIER_OPTIONS.map((opt) => {
                const active = configuredTier === opt.value;
                const disabled = !canManage || updating;
                const label =
                  opt.value === 'inherit'
                    ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[spaceDefaultTier]}）`
                    : opt.label;
                return (
                  <button
                    key={opt.value}
                    type="button"
                    disabled={disabled}
                    onClick={() => void handleTierChange(opt.value)}
                    className={cn(
                      'h-8 truncate rounded-md px-2 text-xs font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                      active
                        ? 'bg-card text-primary shadow-xs'
                        : 'text-muted-foreground hover:text-foreground',
                      disabled && 'cursor-not-allowed opacity-55 hover:text-muted-foreground',
                    )}
                    title={label}
                  >
                    {label}
                  </button>
                );
              })}
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-1">
                <span className="text-xs font-semibold text-foreground">工具审批</span>
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <button
                        type="button"
                        aria-label="工具审批说明"
                        className="inline-flex cursor-help items-center text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      />
                    }
                  >
                    <CircleHelp className="size-3.5" />
                  </TooltipTrigger>
                  <TooltipContent className="max-w-xs">{SPACE_APPROVAL_POLICY_HINT}</TooltipContent>
                </Tooltip>
              </div>
              <Badge
                variant="outline"
                className="h-5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-normal text-[var(--nw-type-accent)]"
              >
                实际生效：{SPACE_DEFAULT_APPROVAL_LABELS[effectivePolicy]}
              </Badge>
            </div>
            <Select
              value={configuredPolicy}
              disabled={!canManage || updating}
              onValueChange={(val) => {
                if (val) void handleApprovalChange(val as SpaceApprovalPolicy);
              }}
            >
              <SelectTrigger className="w-full" aria-label="工具审批">
                <SelectValue>{effectiveApprovalSummary}</SelectValue>
              </SelectTrigger>
              <SelectContent>
                {SPACE_APPROVAL_POLICY_OPTIONS.map((opt) => (
                  <SelectItem key={opt.value} value={opt.value}>
                    {opt.value === 'inherit'
                      ? `跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[spaceDefaultPolicy]}）`
                      : opt.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="flex flex-col gap-2">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-1">
                <span className="text-xs font-semibold text-foreground">沙箱工作区模式</span>
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <button
                        type="button"
                        aria-label="沙箱工作区模式说明"
                        className="inline-flex cursor-help items-center text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                      />
                    }
                  >
                    <CircleHelp className="size-3.5" />
                  </TooltipTrigger>
                  <TooltipContent className="max-w-xs">{SPACE_WORKSPACE_MODE_HINT}</TooltipContent>
                </Tooltip>
              </div>
              <Badge variant="outline" className="h-5 px-1.5 text-[11px] font-normal">
                {SPACE_WORKSPACE_MODE_LABELS[workspaceMode]}
              </Badge>
            </div>
            <div className="grid grid-cols-2 gap-1.5 rounded-lg bg-muted p-1">
              {SPACE_WORKSPACE_MODE_OPTIONS.map((opt) => {
                const active = workspaceMode === opt.value;
                const disabled = !canManage || updating;
                return (
                  <button
                    key={opt.value}
                    type="button"
                    disabled={disabled}
                    onClick={() => void handleWorkspaceModeChange(opt.value)}
                    className={cn(
                      'h-8 truncate rounded-md px-2 text-xs font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                      active
                        ? 'bg-card text-primary shadow-xs'
                        : 'text-muted-foreground hover:text-foreground',
                      disabled && 'cursor-not-allowed opacity-55 hover:text-muted-foreground',
                    )}
                    title={opt.description}
                  >
                    {opt.label}
                  </button>
                );
              })}
            </div>
            <p className="flex items-start gap-1.5 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-2.5 py-2 text-xs leading-relaxed text-muted-foreground">
              <Info className="mt-0.5 size-3.5 shrink-0" />
              <span>{SPACE_ACCESS_TIER_SHORT_NOTE}</span>
            </p>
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
    </div>
  );
}
