import {
  AlertTriangle,
  Bot,
  Check,
  ChevronDown,
  PencilLine,
  Plus,
  Sparkles,
  Trash2,
  UserPlus,
  Users,
  X,
} from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type Space,
  type SpaceAccessTier,
  type SpaceAgent,
  type SpaceApprovalPolicy,
  type SpaceAutoRespondMode,
  type SpaceAutomationManagePolicy,
  type SpaceMember,
  type SpaceRole,
  type UserDirectoryItem,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { InfoPanel } from '@/components/InfoPanel';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useSessionModels } from '../queries';
import { workspaceModeLabel } from '../subagentStatus';
import { useSpaceCache, useUsableAgents, useUserDirectory } from './queries';

const ROLE_LABELS: Record<SpaceRole, string> = {
  owner: '群主',
  admin: '管理员',
  member: '成员',
};

const APPROVAL_LABELS: Record<SpaceApprovalPolicy, string> = {
  trigger_user: '仅任务发起人或具权限管理员可确认',
  space_admin: '仅群主与管理员可确认',
  agent_owner: '仅 AI员工所有者可确认',
};

const AUTO_RESPOND_LABELS: Record<SpaceAutoRespondMode, string> = {
  smart_assist: '智能感知自动响应',
  mention_only: '仅 @ 时响应',
};

export function memberDisplayName(member: Pick<SpaceMember, 'nickname' | 'username'>): string {
  return (member.nickname || member.username).trim();
}

interface Props {
  space: Space;
  agents: SpaceAgent[];
  members: SpaceMember[];
}

/** 协作群右侧「成员」根标签：群协作背景、单 AI员工细粒度权限切换、同事角色与群治理策略。 */
export function SpaceMembersPanel({ space, agents, members }: Props) {
  const cache = useSpaceCache();
  const { data: allEmployees = [] } = useUsableAgents();
  const { data: models = [] } = useSessionModels();
  const [editingContext, setEditingContext] = useState(false);
  const [contextDraft, setContextDraft] = useState(space.context_prompt);
  const [savingContext, setSavingContext] = useState(false);
  const [editingRouterPrompt, setEditingRouterPrompt] = useState(false);
  const [routerPromptDraft, setRouterPromptDraft] = useState(space.router_prompt ?? '');
  const [savingRouterPrompt, setSavingRouterPrompt] = useState(false);
  const [updatingPolicy, setUpdatingPolicy] = useState(false);
  const [inviteOpen, setInviteOpen] = useState(false);

  const isOwner = space.current_user_role === 'owner';
  const canManage = isOwner || space.current_user_role === 'admin';
  const availableToAdd = allEmployees.filter(
    (emp) => !emp.is_system_default && !agents.some((a) => a.agent_id === emp.id),
  );
  const selectableModels = models.filter((m) => m.selectable);
  const defaultModelName =
    models.find((m) => m.id === space.default_model_id)?.display_name ?? '沿用平台默认';
  const routerModelName =
    space.router_model_id != null
      ? (models.find((m) => m.id === space.router_model_id)?.display_name ??
        `模型 #${space.router_model_id}`)
      : '自动跟随轻量/群默认模型';

  const handleAutoRespondChange = async (mode: SpaceAutoRespondMode) => {
    if (space.auto_respond_mode === mode) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { auto_respond_mode: mode });
      await cache.refreshMembers(space.id);
      toast.success(mode === 'smart_assist' ? '已开启智能感知自动响应' : '已切换为仅 @ 时响应');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新响应模式失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleRouterModelChange = async (value: string) => {
    const nextModelId = value === 'auto' ? null : Number(value);
    if ((space.router_model_id ?? null) === nextModelId) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { router_model_id: nextModelId });
      await cache.refreshMembers(space.id);
      toast.success(nextModelId === null ? '路由模型已恢复自动选择' : '已更新路由专用模型');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新路由模型失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const saveRouterPrompt = async () => {
    setSavingRouterPrompt(true);
    try {
      await spaceApi.update(space, { router_prompt: routerPromptDraft.trim() });
      await cache.refreshMembers(space.id);
      setEditingRouterPrompt(false);
      toast.success('已更新话题路由与智能感知指令');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新路由指令失败');
    } finally {
      setSavingRouterPrompt(false);
    }
  };

  const handleAutomationPolicyToggle = async (adminsOnly: boolean) => {
    const nextPolicy: SpaceAutomationManagePolicy = adminsOnly ? 'admins_only' : 'all_members';
    if (space.automation_manage_policy === nextPolicy) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { automation_manage_policy: nextPolicy });
      await Promise.all([cache.refreshMembers(space.id), cache.refreshAutomations(space.id)]);
      toast.success(
        adminsOnly ? '已设为仅群主与管理员可管理群自动任务' : '已设为全体群成员可管理群自动任务',
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改自动任务权限失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const saveContext = async () => {
    setSavingContext(true);
    try {
      await spaceApi.update(space, { context_prompt: contextDraft.trim() });
      await cache.refreshMembers(space.id);
      setEditingContext(false);
      toast.success('已更新群协作背景');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新失败');
    } finally {
      setSavingContext(false);
    }
  };

  const handleAddAgent = async (agentId: number) => {
    try {
      await spaceApi.addAgent(space.id, {
        agent_id: agentId,
        access_tier: 'read_only',
        workspace_mode: 'isolated',
      });
      await cache.refreshMembers(space.id);
      toast.success('已添加 AI员工');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '添加 AI员工失败');
    }
  };

  const handleEnableAgent = async (agent: SpaceAgent) => {
    if (agent.agent_id === null || agent.agent_id === undefined) return;
    try {
      await spaceApi.updateAgent(space.id, agent.agent_id, { enabled: true });
      await cache.refreshMembers(space.id);
      toast.success(`已重新授权并启用「${agent.name}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '重新启用失败');
    }
  };

  const handleTierToggle = async (agent: SpaceAgent) => {
    if (agent.agent_id === null || agent.agent_id === undefined) return;
    const next: SpaceAccessTier =
      agent.access_tier === 'controlled_write' ? 'read_only' : 'controlled_write';
    try {
      await spaceApi.updateAgent(space.id, agent.agent_id, { access_tier: next });
      await cache.refreshMembers(space.id);
      toast.success(
        `已将「${agent.name}」调整为${next === 'controlled_write' ? '受控写操作' : '只读调研'}`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改读写档位失败');
    }
  };

  const handleRemoveAgent = async (agent: SpaceAgent) => {
    if (agent.agent_id === null || agent.agent_id === undefined) return;
    const targetAgentId = agent.agent_id;
    const ok = await confirmDialog({
      title: `移出「${agent.name}」？`,
      description: '移出后将终止该 AI员工在当前群的在途任务。',
      confirmText: '移出',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.removeAgent(space.id, targetAgentId);
      await cache.refreshMembers(space.id);
      toast.success(`已移出「${agent.name}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '移出 AI员工失败');
    }
  };

  const handleRoleChange = async (member: SpaceMember, nextRole: SpaceRole) => {
    if (member.role === nextRole) return;
    const displayName = memberDisplayName(member);
    if (nextRole === 'owner') {
      const ok = await confirmDialog({
        title: `将群主转让给「${displayName}」？`,
        description: '转让后你的角色将变为管理员，且对方将拥有解散协作群与成员角色管理权限。',
        confirmText: '确认转让',
      });
      if (!ok) return;
    }
    try {
      await spaceApi.updateMemberRole(space.id, member.user_id, nextRole);
      await Promise.all([cache.refreshMembers(space.id), cache.refreshList()]);
      toast.success(
        nextRole === 'owner'
          ? `已将群主转让给「${displayName}」`
          : `已将「${displayName}」设为${ROLE_LABELS[nextRole]}`,
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '调整成员角色失败');
    }
  };

  const handleRemoveMember = async (member: SpaceMember) => {
    const name = memberDisplayName(member);
    const ok = await confirmDialog({
      title: `移出成员「${name}」？`,
      description: '移出后该同事将无法访问此协作群，由其授权共用的 AI员工凭据也将失效。',
      confirmText: '移出',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.removeMember(space.id, member.user_id);
      await cache.refreshMembers(space.id);
      toast.success(`已移出「${name}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '移出成员失败');
    }
  };

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-y-auto p-3">
      <div className="flex flex-col gap-4">
        <section className="flex flex-col gap-2 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
          <div className="flex items-center justify-between gap-2">
            <h3 className="text-xs font-semibold text-foreground">群协作背景</h3>
            {canManage && !editingContext && (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => {
                  setContextDraft(space.context_prompt);
                  setEditingContext(true);
                }}
                className="h-6 gap-1 text-[var(--nw-type-accent)]"
              >
                <PencilLine className="size-3" />
                编辑
              </Button>
            )}
          </div>
          {editingContext ? (
            <div className="flex flex-col gap-2">
              <Textarea
                value={contextDraft}
                onChange={(e) => setContextDraft(e.target.value)}
                rows={3}
                className="bg-background text-xs"
              />
              <div className="flex justify-end gap-1.5">
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => setEditingContext(false)}
                >
                  <X className="size-3" />
                  取消
                </Button>
                <Button
                  type="button"
                  size="xs"
                  loading={savingContext}
                  onClick={() => void saveContext()}
                >
                  <Check className="size-3" />
                  保存
                </Button>
              </div>
            </div>
          ) : (
            <p className="text-xs leading-relaxed text-muted-foreground">
              {space.context_prompt || '暂未设置群协作背景'}
            </p>
          )}
        </section>

        <section className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <h3 className="text-xs font-semibold text-foreground">AI员工 · {agents.length}</h3>
            {canManage && (
              <DropdownMenu>
                <DropdownMenuTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      disabled={availableToAdd.length === 0}
                      className="h-6 gap-1 text-[var(--nw-type-accent)]"
                    />
                  }
                >
                  <Plus className="size-3" />
                  添加AI员工
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="max-h-60 w-52">
                  {availableToAdd.map((emp) => (
                    <DropdownMenuItem key={emp.id} onClick={() => void handleAddAgent(emp.id)}>
                      <Bot className="size-3.5 text-primary" />
                      <span className="truncate">{emp.name}</span>
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>

          <div className="flex flex-col gap-2">
            {agents.map((agent) => {
              const isAssistant = Boolean(agent.is_space_assistant);
              const sharedLabel = agent.delegated_by_name
                ? `${agent.delegated_by_name}委托共用`
                : '全群共享';
              const tierLabel = agent.access_tier === 'controlled_write' ? '受控写' : '只读调研';
              const unhealthy = !isAssistant && agent.credential_healthy === false;

              return (
                <div
                  key={isAssistant ? 'space-assistant' : agent.agent_id}
                  data-space-member-agent={
                    isAssistant ? 'space-assistant' : (agent.agent_id ?? undefined)
                  }
                  className={cn(
                    'flex flex-col gap-1.5 rounded-lg border bg-card px-2.5 py-2',
                    unhealthy ? 'border-[var(--nw-warning-border)]' : 'border-border',
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2">
                      <span
                        className={cn(
                          'inline-flex size-7 shrink-0 items-center justify-center rounded-lg',
                          isAssistant
                            ? 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                            : agent.access_tier === 'controlled_write'
                              ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
                              : 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
                        )}
                      >
                        {isAssistant ? (
                          <Sparkles className="size-3.5" />
                        ) : (
                          <Bot className="size-3.5" />
                        )}
                      </span>
                      <div className="flex min-w-0 flex-col">
                        <div className="flex items-center gap-1.5">
                          <span className="truncate text-xs font-semibold text-foreground">
                            {agent.name}
                          </span>
                          {unhealthy && (
                            <Tooltip>
                              <TooltipTrigger
                                render={<span className="inline-flex text-[var(--nw-warning)]" />}
                              >
                                <AlertTriangle className="size-3.5" />
                              </TooltipTrigger>
                              <TooltipContent>
                                {agent.credential_notice || '凭据状态异常，请重新授权'}
                              </TooltipContent>
                            </Tooltip>
                          )}
                        </div>
                        <span className="truncate text-[11px] text-muted-foreground">
                          {isAssistant ? (
                            '零个人凭据 · 多话题编排与智能感知'
                          ) : (
                            <>
                              {workspaceModeLabel(agent.workspace_mode)} ·{' '}
                              {canManage ? (
                                <button
                                  type="button"
                                  onClick={() => void handleTierToggle(agent)}
                                  className="cursor-pointer underline-offset-2 hover:text-foreground hover:underline"
                                >
                                  {tierLabel}
                                </button>
                              ) : (
                                tierLabel
                              )}
                            </>
                          )}
                        </span>
                      </div>
                    </div>

                    <div className="flex shrink-0 items-center gap-1">
                      {isAssistant ? (
                        <Badge
                          variant="outline"
                          className="h-6 shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 text-[11px] font-medium text-[var(--nw-type-accent)]"
                        >
                          内置群助手
                        </Badge>
                      ) : (
                        <>
                          {!agent.enabled && canManage ? (
                            <Button
                              type="button"
                              variant="outline"
                              size="xs"
                              onClick={() => void handleEnableAgent(agent)}
                              className="h-6 rounded-full border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-2 text-[11px] text-[var(--nw-warning-strong)]"
                            >
                              重新授权启用
                            </Button>
                          ) : (
                            <Badge
                              variant="outline"
                              className={cn(
                                'h-6 shrink-0 px-2 text-[11px] font-medium',
                                unhealthy
                                  ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                                  : 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
                              )}
                            >
                              {unhealthy ? '凭据异常' : sharedLabel}
                            </Badge>
                          )}

                          {canManage && (
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-xs"
                              aria-label={`移出 ${agent.name}`}
                              onClick={() => void handleRemoveAgent(agent)}
                              className="size-6 text-muted-foreground hover:text-[var(--nw-error)]"
                            >
                              <Trash2 className="size-3" />
                            </Button>
                          )}
                        </>
                      )}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        </section>

        <section className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <h3 className="text-xs font-semibold text-foreground">同事 · {members.length}</h3>
            {canManage && (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => setInviteOpen(true)}
                className="h-6 gap-1 text-[var(--nw-type-accent)]"
              >
                <UserPlus className="size-3" />
                邀请同事
              </Button>
            )}
          </div>

          <div className="grid grid-cols-2 gap-2">
            {members.map((member) => {
              const displayName = memberDisplayName(member);
              return (
                <div
                  key={member.user_id}
                  className="group flex items-center justify-between gap-2 rounded-lg border border-border bg-card px-2.5 py-2"
                >
                  <div className="flex min-w-0 items-center gap-2">
                    <Avatar size="sm">
                      <AvatarFallback className="bg-[var(--nw-avatar-bg)] text-[11px] font-semibold text-[var(--nw-type-accent)]">
                        {displayName.slice(0, 1)}
                      </AvatarFallback>
                    </Avatar>
                    <div className="flex min-w-0 flex-col">
                      <span className="truncate text-xs font-medium text-foreground">
                        {displayName}
                      </span>
                      <span className="truncate text-[11px] text-muted-foreground">
                        {member.username}
                      </span>
                    </div>
                  </div>

                  <div className="flex shrink-0 items-center gap-1">
                    {isOwner && member.role !== 'owner' ? (
                      <DropdownMenu>
                        <DropdownMenuTrigger
                          render={
                            <button
                              type="button"
                              aria-label={`调整 ${displayName} 角色`}
                              className={cn(
                                'inline-flex h-5 shrink-0 cursor-pointer items-center gap-0.5 rounded-full border px-1.5 text-[10px] font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                member.role === 'admin'
                                  ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)] hover:bg-[var(--nw-success-bg)]/80'
                                  : 'border-border bg-muted text-muted-foreground hover:text-foreground',
                              )}
                            />
                          }
                        >
                          <span>{ROLE_LABELS[member.role]}</span>
                          <ChevronDown className="size-2.5 opacity-70" />
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end" className="min-w-28">
                          <DropdownMenuItem
                            onClick={() => void handleRoleChange(member, 'admin')}
                            className="justify-between"
                          >
                            <span>管理员</span>
                            {member.role === 'admin' && <Check className="size-3.5 text-primary" />}
                          </DropdownMenuItem>
                          <DropdownMenuItem
                            onClick={() => void handleRoleChange(member, 'member')}
                            className="justify-between"
                          >
                            <span>成员</span>
                            {member.role === 'member' && (
                              <Check className="size-3.5 text-primary" />
                            )}
                          </DropdownMenuItem>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem
                            onClick={() => void handleRoleChange(member, 'owner')}
                            className="text-[var(--nw-type-accent)]"
                          >
                            转让群主
                          </DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    ) : (
                      <Badge
                        variant="outline"
                        className={cn(
                          'shrink-0 px-1.5 text-[10px]',
                          member.role === 'owner'
                            ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                            : member.role === 'admin'
                              ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
                              : 'bg-muted text-muted-foreground',
                        )}
                      >
                        {ROLE_LABELS[member.role]}
                      </Badge>
                    )}
                    {canManage && member.role !== 'owner' && (
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label={`移出 ${displayName}`}
                        onClick={() => void handleRemoveMember(member)}
                        className="size-5 opacity-0 transition-opacity group-hover:opacity-100 hover:text-[var(--nw-error)]"
                      >
                        <X className="size-3" />
                      </Button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </section>

        <section id="space-settings-section" className="flex flex-col gap-2">
          <h3 className="text-xs font-semibold text-foreground">智能感知与话题路由</h3>
          <div className="flex flex-col gap-2.5 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
            <InfoPanel
              className="border-0 bg-transparent p-0 text-xs shadow-none"
              items={[
                {
                  label: '智能感知模式',
                  value: canManage ? (
                    <Select
                      value={space.auto_respond_mode}
                      disabled={updatingPolicy}
                      onValueChange={(val) =>
                        val && void handleAutoRespondChange(val as SpaceAutoRespondMode)
                      }
                    >
                      <SelectTrigger
                        size="sm"
                        aria-label="智能感知响应模式"
                        className="h-7 min-w-36 bg-background text-xs"
                      >
                        <SelectValue>{AUTO_RESPOND_LABELS[space.auto_respond_mode]}</SelectValue>
                      </SelectTrigger>
                      <SelectContent align="end">
                        <SelectItem value="smart_assist">智能感知自动响应</SelectItem>
                        <SelectItem value="mention_only">仅 @ 时响应</SelectItem>
                      </SelectContent>
                    </Select>
                  ) : (
                    AUTO_RESPOND_LABELS[space.auto_respond_mode]
                  ),
                },
                {
                  label: '路由专用模型',
                  value: canManage ? (
                    <Select
                      value={space.router_model_id != null ? String(space.router_model_id) : 'auto'}
                      disabled={updatingPolicy}
                      onValueChange={(val) => val && void handleRouterModelChange(val)}
                    >
                      <SelectTrigger
                        size="sm"
                        aria-label="路由专用轻量模型"
                        className="h-7 min-w-36 bg-background text-xs"
                      >
                        <SelectValue>{routerModelName}</SelectValue>
                      </SelectTrigger>
                      <SelectContent align="end">
                        <SelectItem value="auto">自动跟随轻量/群默认模型</SelectItem>
                        {selectableModels.map((m) => (
                          <SelectItem key={m.id} value={String(m.id)}>
                            {m.display_name}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  ) : (
                    routerModelName
                  ),
                },
              ]}
            />

            <div className="flex flex-col gap-1.5 border-t border-border/70 pt-2">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs font-medium text-foreground">话题路由与智能感知指令</span>
                {canManage && !editingRouterPrompt && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    onClick={() => {
                      setRouterPromptDraft(space.router_prompt ?? '');
                      setEditingRouterPrompt(true);
                    }}
                    className="h-6 gap-1 text-[var(--nw-type-accent)]"
                  >
                    <PencilLine className="size-3" />
                    编辑
                  </Button>
                )}
              </div>

              {editingRouterPrompt ? (
                <div className="flex flex-col gap-2">
                  <Textarea
                    aria-label="话题路由与智能感知指令"
                    value={routerPromptDraft}
                    onChange={(e) => setRouterPromptDraft(e.target.value)}
                    placeholder="描述智能感知介入条件与专职员工路由规则（最多 4096 字）"
                    maxLength={4096}
                    rows={3}
                    className="bg-background text-xs"
                  />
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                      {routerPromptDraft.length}/4096
                    </span>
                    <div className="flex gap-1.5">
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        onClick={() => setEditingRouterPrompt(false)}
                      >
                        <X className="size-3" />
                        取消
                      </Button>
                      <Button
                        type="button"
                        size="xs"
                        loading={savingRouterPrompt}
                        onClick={() => void saveRouterPrompt()}
                      >
                        <Check className="size-3" />
                        保存
                      </Button>
                    </div>
                  </div>
                </div>
              ) : (
                <p className="text-xs leading-relaxed text-muted-foreground">
                  {space.router_prompt || '未设置自定义路由指令，由系统默认话题路由器决策'}
                </p>
              )}
            </div>
          </div>
        </section>

        <section className="flex flex-col gap-2">
          <h3 className="text-xs font-semibold text-foreground">群治理策略</h3>
          <InfoPanel
            className="text-xs"
            items={[
              { label: '默认模型', value: defaultModelName },
              { label: '工具审批归属', value: APPROVAL_LABELS[space.default_approval_policy] },
              {
                label: '自动任务管理',
                value: canManage ? (
                  <div className="flex items-center justify-between gap-2">
                    <span>
                      {space.automation_manage_policy === 'admins_only'
                        ? '仅群主与管理员'
                        : '全体群成员'}
                    </span>
                    <Switch
                      aria-label="仅群主与管理员可管理群自动任务"
                      checked={space.automation_manage_policy === 'admins_only'}
                      disabled={updatingPolicy}
                      onCheckedChange={(checked) => void handleAutomationPolicyToggle(checked)}
                    />
                  </div>
                ) : space.automation_manage_policy === 'admins_only' ? (
                  '仅群主与管理员'
                ) : (
                  '全体群成员'
                ),
              },
              { label: '新成员历史可见', value: '可见群历史消息、话题与文件' },
              { label: '自动任务播报', value: '全状态播报至群聊' },
            ]}
          />
        </section>
      </div>

      <InviteMembersDialog
        spaceId={space.id}
        existingUserIds={members.map((m) => m.user_id)}
        open={inviteOpen}
        onOpenChange={setInviteOpen}
      />
    </div>
  );
}

function InviteMembersDialog({
  spaceId,
  existingUserIds,
  open,
  onOpenChange,
}: {
  spaceId: string;
  existingUserIds: number[];
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const cache = useSpaceCache();
  const [query, setQuery] = useState('');
  const [selected, setSelected] = useState<UserDirectoryItem[]>([]);
  const [submitting, setSubmitting] = useState(false);

  const directory = useUserDirectory(query);
  const existingSet = new Set(existingUserIds);
  const candidates = (directory.data ?? []).filter(
    (u) => !existingSet.has(u.id) && !selected.some((s) => s.id === u.id),
  );

  const handleInvite = async () => {
    if (selected.length === 0) return;
    setSubmitting(true);
    try {
      await spaceApi.addMembers(
        spaceId,
        selected.map((u) => u.id),
      );
      await cache.refreshMembers(spaceId);
      setSelected([]);
      setQuery('');
      onOpenChange(false);
      toast.success('已邀请同事加入协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '邀请同事失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[440px]">
        <DialogHeader>
          <DialogTitle>邀请同事加入协作群</DialogTitle>
        </DialogHeader>

        <div className="flex flex-col gap-3 py-1">
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="输入同事账号或姓名搜索"
          />

          {query.trim().length > 0 && (
            <div className="max-h-44 overflow-y-auto rounded-lg border border-border bg-card p-1">
              {directory.isFetching ? (
                <div className="px-2.5 py-2 text-xs text-muted-foreground">搜索中…</div>
              ) : candidates.length === 0 ? (
                <div className="px-2.5 py-2 text-xs text-muted-foreground">未找到可邀请的同事</div>
              ) : (
                candidates.map((user) => (
                  <button
                    key={user.id}
                    type="button"
                    onClick={() => {
                      setSelected((prev) => [...prev, user]);
                      setQuery('');
                    }}
                    className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-left text-xs transition-colors hover:bg-accent"
                  >
                    <span className="flex items-center gap-1.5 font-medium text-foreground">
                      <Users className="size-3.5 text-muted-foreground" />
                      {user.nickname || user.username}
                    </span>
                    <span className="text-[11px] text-muted-foreground">{user.username}</span>
                  </button>
                ))
              )}
            </div>
          )}

          {selected.length > 0 && (
            <div className="flex flex-wrap gap-1.5">
              {selected.map((user) => {
                const name = user.nickname || user.username;
                return (
                  <Badge
                    key={user.id}
                    variant="outline"
                    className="gap-1 bg-muted font-normal text-foreground"
                  >
                    <span>{name}</span>
                    <button
                      type="button"
                      aria-label={`移除 ${name}`}
                      onClick={() =>
                        setSelected((prev) => prev.filter((item) => item.id !== user.id))
                      }
                      className="cursor-pointer text-muted-foreground hover:text-foreground"
                    >
                      <X className="size-3" />
                    </button>
                  </Badge>
                );
              })}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button
            type="button"
            disabled={selected.length === 0}
            loading={submitting}
            onClick={() => void handleInvite()}
          >
            邀请
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
