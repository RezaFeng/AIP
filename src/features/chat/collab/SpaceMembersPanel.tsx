import {
  AlertTriangle,
  Bot,
  Check,
  ChevronDown,
  ChevronRight,
  MoreHorizontal,
  Plus,
  RefreshCw,
  ShieldCheck,
  Sparkles,
  Trash2,
  Users,
  X,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type Space,
  type SpaceAccessTier,
  type SpaceAgent,
  type SpaceMember,
  type SpaceRole,
  type UserDirectoryItem,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import { workspaceModeLabel } from '../subagentStatus';
import { useSpaceCache, useUsableAgents, useUserDirectory } from './queries';
import { SpaceAssistantDrawer } from './SpaceAssistantDrawer';

const ROLE_LABELS: Record<SpaceRole, string> = {
  owner: '群主',
  admin: '管理员',
  member: '成员',
};

export function memberDisplayName(member: Pick<SpaceMember, 'nickname' | 'username'>): string {
  return (member.nickname || member.username).trim();
}

interface Props {
  space: Space;
  agents: SpaceAgent[];
  members: SpaceMember[];
}

/** 协作群右侧「群成员」抽屉：搜索、独立卡片化 AI员工（无分割线）与单列 IM 同事列表。 */
export function SpaceMembersPanel({ space, agents, members }: Props) {
  const cache = useSpaceCache();
  const { data: allEmployees = [] } = useUsableAgents();
  const [keyword, setKeyword] = useState('');
  const [inviteOpen, setInviteOpen] = useState(false);
  const [assistantDrawerOpen, setAssistantDrawerOpen] = useState(false);

  const openAssistantDrawer = () => {
    cache.clearAssistantConfig(space.id);
    setAssistantDrawerOpen(true);
  };

  const isOwner = space.current_user_role === 'owner';
  const canManage = isOwner || space.current_user_role === 'admin';
  const availableToAdd = allEmployees.filter(
    (emp) => !emp.is_system_default && !agents.some((a) => a.agent_id === emp.id),
  );

  const filteredAgents = useMemo(
    () =>
      agents.filter((a) =>
        matchesKeyword(keyword, `${a.name} ${a.description ?? ''} ${a.delegated_by_name ?? ''}`),
      ),
    [agents, keyword],
  );

  const filteredMembers = useMemo(
    () => members.filter((m) => matchesKeyword(keyword, `${memberDisplayName(m)} ${m.username}`)),
    [keyword, members],
  );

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

  const hasSearch = keyword.trim().length > 0;
  const noResults = hasSearch && filteredAgents.length === 0 && filteredMembers.length === 0;

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="shrink-0 px-3.5 pt-2.5 pb-1.5">
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索同事或 AI员工…"
          className="[&_input]:border-transparent [&_input]:bg-muted [&_input]:focus-visible:border-primary [&_input]:focus-visible:bg-background"
        />
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto">
        {noResults ? (
          <div className="p-4">
            <EmptyState
              compact
              title="未找到匹配成员"
              description="请尝试其他姓名、账号或 AI员工名称"
            />
          </div>
        ) : (
          <div className="flex flex-col pb-4">
            {(!hasSearch || filteredAgents.length > 0) && (
              <section className="flex flex-col px-3.5 pt-2 pb-2">
                <div className="mb-2 flex items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5">
                    <h3 className="text-xs font-semibold text-muted-foreground">AI员工</h3>
                    <Badge
                      variant="outline"
                      className="h-4.5 rounded-md border-transparent bg-muted px-1.5 text-[11px] font-medium text-muted-foreground tabular-nums"
                    >
                      {filteredAgents.length}
                    </Badge>
                  </div>
                  {canManage && (
                    <DropdownMenu>
                      <DropdownMenuTrigger
                        render={
                          <Button
                            type="button"
                            variant="ghost"
                            size="xs"
                            disabled={availableToAdd.length === 0}
                            className="h-6 gap-1 px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
                          />
                        }
                      >
                        <Plus className="size-3" />
                        <span>添加</span>
                      </DropdownMenuTrigger>
                      <DropdownMenuContent align="end" className="max-h-60 w-52">
                        {availableToAdd.map((emp) => (
                          <DropdownMenuItem
                            key={emp.id}
                            onClick={() => void handleAddAgent(emp.id)}
                          >
                            <Bot className="size-3.5 text-primary" />
                            <span className="truncate">{emp.name}</span>
                          </DropdownMenuItem>
                        ))}
                      </DropdownMenuContent>
                    </DropdownMenu>
                  )}
                </div>

                <div className="flex flex-col gap-2">
                  {filteredAgents.map((agent) => {
                    const isAssistant = Boolean(agent.is_space_assistant);
                    const sharedLabel = agent.delegated_by_name
                      ? `${agent.delegated_by_name}委托共用`
                      : '全群共享';
                    const tierLabel =
                      agent.access_tier === 'controlled_write' ? '受控写' : '只读调研';
                    const unhealthy = agent.credential_healthy === false;

                    if (isAssistant) {
                      return (
                        <div
                          key="space-assistant"
                          data-space-member-agent="space-assistant"
                          className={cn(
                            'flex flex-col gap-2 rounded-xl border px-3 py-2.5',
                            unhealthy
                              ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/40'
                              : 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/40',
                          )}
                        >
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex min-w-0 items-center gap-2">
                              <span className="inline-flex size-7 shrink-0 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]">
                                <Sparkles className="size-3.5" />
                              </span>
                              <span className="truncate text-sm font-semibold text-foreground">
                                {agent.name}
                              </span>
                              <Badge
                                variant="outline"
                                className="h-4.5 shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
                              >
                                内置
                              </Badge>
                              {unhealthy && (
                                <Badge
                                  variant="outline"
                                  className="h-4.5 shrink-0 rounded-md border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-[10px] font-medium text-[var(--nw-warning-strong)]"
                                >
                                  凭据降级
                                </Badge>
                              )}
                            </div>

                            <Button
                              type="button"
                              variant="ghost"
                              size="xs"
                              onClick={openAssistantDrawer}
                              className="h-6 shrink-0 gap-0.5 px-1.5 text-xs font-medium text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]"
                            >
                              <span>{canManage && !space.archived ? '配置' : '查看'}</span>
                              <ChevronRight className="size-3.5" />
                            </Button>
                          </div>

                          <div className="flex flex-wrap items-center gap-1.5">
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md border-[var(--nw-primary-border)]/70 bg-background px-1.5 text-[11px] font-normal text-muted-foreground tabular-nums"
                            >
                              {agent.skill_count} 技能
                            </Badge>
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md border-[var(--nw-primary-border)]/70 bg-background px-1.5 text-[11px] font-normal text-muted-foreground tabular-nums"
                            >
                              {agent.mcp_connection_count} 连接器
                            </Badge>
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md border-[var(--nw-primary-border)]/70 bg-background px-1.5 text-[11px] font-normal text-muted-foreground"
                            >
                              {tierLabel}
                            </Badge>
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md border-[var(--nw-primary-border)]/70 bg-background px-1.5 text-[11px] font-normal text-muted-foreground"
                            >
                              {agent.delegated_by_name
                                ? `${agent.delegated_by_name}授权`
                                : '零个人凭据'}
                            </Badge>
                          </div>

                          {unhealthy && (
                            <div
                              role="alert"
                              className="flex flex-col gap-1.5 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-2.5 py-2 text-xs text-[var(--nw-warning-strong)]"
                            >
                              <div className="flex items-start gap-1.5">
                                <AlertTriangle className="mt-0.5 size-3.5 shrink-0 text-[var(--nw-warning)]" />
                                <span className="leading-relaxed">
                                  {agent.credential_notice ||
                                    '凭据授权已失效或降级，受限私有技能与外部工具已自动跳过'}
                                </span>
                              </div>
                              {canManage && !space.archived && (
                                <div className="flex justify-end">
                                  <Button
                                    type="button"
                                    variant="outline"
                                    size="xs"
                                    onClick={openAssistantDrawer}
                                    className="h-6 border-[var(--nw-warning-border)] bg-background text-[11px] font-medium text-[var(--nw-warning-strong)] hover:bg-[var(--nw-warning-bg)]"
                                  >
                                    重新保存并接管授权
                                  </Button>
                                </div>
                              )}
                            </div>
                          )}
                        </div>
                      );
                    }

                    return (
                      <div
                        key={agent.agent_id}
                        data-space-member-agent={agent.agent_id ?? undefined}
                        className={cn(
                          'flex flex-col gap-2 rounded-xl border px-3 py-2.5',
                          unhealthy || !agent.enabled
                            ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/40'
                            : 'border-border bg-card',
                        )}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <div className="flex min-w-0 items-center gap-2">
                            <span
                              className={cn(
                                'inline-flex size-7 shrink-0 items-center justify-center rounded-lg',
                                unhealthy || !agent.enabled
                                  ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
                                  : 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
                              )}
                            >
                              <Bot className="size-3.5" />
                            </span>
                            <span className="truncate text-sm font-medium text-foreground">
                              {agent.name}
                            </span>
                            {unhealthy ? (
                              <Tooltip>
                                <TooltipTrigger
                                  render={
                                    <Badge
                                      variant="outline"
                                      className="h-4.5 shrink-0 cursor-default rounded-md border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-[10px] font-medium text-[var(--nw-warning-strong)]"
                                    />
                                  }
                                >
                                  凭据异常
                                </TooltipTrigger>
                                <TooltipContent>
                                  {agent.credential_notice || '凭据状态异常，请重新授权'}
                                </TooltipContent>
                              </Tooltip>
                            ) : (
                              <Badge
                                variant="outline"
                                className="h-4.5 shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
                              >
                                {sharedLabel}
                              </Badge>
                            )}
                          </div>

                          <div className="flex shrink-0 items-center gap-1">
                            {!agent.enabled && canManage ? (
                              <Button
                                type="button"
                                variant="outline"
                                size="xs"
                                onClick={() => void handleEnableAgent(agent)}
                                className="h-6 rounded-full border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-2 text-[11px] text-[var(--nw-warning-strong)] shadow-none"
                              >
                                重新授权
                              </Button>
                            ) : canManage ? (
                              <DropdownMenu>
                                <DropdownMenuTrigger
                                  render={
                                    <Button
                                      type="button"
                                      variant="ghost"
                                      size="icon-xs"
                                      aria-label={`管理 ${agent.name}`}
                                      className="size-6 text-muted-foreground hover:text-foreground"
                                    />
                                  }
                                >
                                  <MoreHorizontal className="size-4" />
                                </DropdownMenuTrigger>
                                <DropdownMenuContent align="end" className="min-w-36">
                                  <DropdownMenuItem onClick={() => void handleTierToggle(agent)}>
                                    <ShieldCheck className="size-3.5" />
                                    <span>
                                      切换为
                                      {agent.access_tier === 'controlled_write'
                                        ? '只读调研'
                                        : '受控写'}
                                    </span>
                                  </DropdownMenuItem>
                                  {unhealthy && (
                                    <DropdownMenuItem onClick={() => void handleEnableAgent(agent)}>
                                      <RefreshCw className="size-3.5" />
                                      <span>重新授权启用</span>
                                    </DropdownMenuItem>
                                  )}
                                  <DropdownMenuSeparator />
                                  <DropdownMenuItem
                                    onClick={() => void handleRemoveAgent(agent)}
                                    className="text-[var(--nw-error)] focus:text-[var(--nw-error)]"
                                  >
                                    <Trash2 className="size-3.5" />
                                    <span>移出协作群</span>
                                  </DropdownMenuItem>
                                </DropdownMenuContent>
                              </DropdownMenu>
                            ) : null}
                          </div>
                        </div>

                        <div className="flex flex-wrap items-center gap-1.5">
                          <Badge
                            variant="outline"
                            className="h-5 rounded-md bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground"
                          >
                            {workspaceModeLabel(agent.workspace_mode)}
                          </Badge>
                          {canManage ? (
                            <button
                              type="button"
                              onClick={() => void handleTierToggle(agent)}
                              className="inline-flex h-5 cursor-pointer items-center rounded-md border border-border bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground transition-colors hover:border-[var(--nw-primary-border)] hover:text-foreground"
                            >
                              {tierLabel}
                            </button>
                          ) : (
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground"
                            >
                              {tierLabel}
                            </Badge>
                          )}
                          {agent.skill_count > 0 && (
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground tabular-nums"
                            >
                              {agent.skill_count} 技能
                            </Badge>
                          )}
                          {agent.mcp_connection_count > 0 && (
                            <Badge
                              variant="outline"
                              className="h-5 rounded-md bg-[var(--nw-surface-muted)] px-1.5 text-[11px] font-normal text-muted-foreground tabular-nums"
                            >
                              {agent.mcp_connection_count} 连接器
                            </Badge>
                          )}
                        </div>
                      </div>
                    );
                  })}
                </div>
              </section>
            )}

            {(!hasSearch || filteredMembers.length > 0) && (
              <section className="flex flex-col pt-3">
                <div className="mb-1 flex items-center justify-between gap-2 px-3.5">
                  <div className="flex items-center gap-1.5">
                    <h3 className="text-xs font-semibold text-muted-foreground">同事</h3>
                    <Badge
                      variant="outline"
                      className="h-4.5 rounded-md border-transparent bg-muted px-1.5 text-[11px] font-medium text-muted-foreground tabular-nums"
                    >
                      {filteredMembers.length}
                    </Badge>
                  </div>
                  {canManage && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      onClick={() => setInviteOpen(true)}
                      className="h-6 gap-1 px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
                    >
                      <Plus className="size-3" />
                      <span>邀请</span>
                    </Button>
                  )}
                </div>

                <div className="divide-y divide-border/60">
                  {filteredMembers.map((member) => {
                    const displayName = memberDisplayName(member);
                    return (
                      <div
                        key={member.user_id}
                        className="group flex h-12 items-center justify-between gap-2.5 px-3.5 transition-colors hover:bg-muted/40"
                      >
                        <div className="flex min-w-0 items-center gap-2.5">
                          <Avatar size="sm">
                            <AvatarFallback className="bg-[var(--nw-avatar-bg)] text-xs font-semibold text-[var(--nw-type-accent)]">
                              {displayName.slice(0, 1)}
                            </AvatarFallback>
                          </Avatar>
                          <div className="flex min-w-0 flex-col">
                            <span className="truncate text-sm font-medium text-foreground">
                              {displayName}
                            </span>
                            <span className="truncate text-xs text-muted-foreground">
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
                                      'inline-flex h-6 shrink-0 cursor-pointer items-center gap-1 rounded-full border px-2 text-xs font-medium transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                      member.role === 'admin'
                                        ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)] hover:opacity-90'
                                        : 'border-border bg-muted text-muted-foreground hover:text-foreground',
                                    )}
                                  />
                                }
                              >
                                <span>{ROLE_LABELS[member.role]}</span>
                                <ChevronDown className="size-3 opacity-70" />
                              </DropdownMenuTrigger>
                              <DropdownMenuContent align="end" className="min-w-32">
                                <DropdownMenuItem
                                  onClick={() => void handleRoleChange(member, 'admin')}
                                  className="justify-between"
                                >
                                  <span>管理员</span>
                                  {member.role === 'admin' && (
                                    <Check className="size-3.5 text-primary" />
                                  )}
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
                                <DropdownMenuItem
                                  onClick={() => void handleRemoveMember(member)}
                                  className="text-[var(--nw-error)] focus:text-[var(--nw-error)]"
                                >
                                  移出群聊
                                </DropdownMenuItem>
                              </DropdownMenuContent>
                            </DropdownMenu>
                          ) : (
                            <>
                              <Badge
                                variant="outline"
                                className={cn(
                                  'h-6 shrink-0 px-2 text-xs font-medium',
                                  member.role === 'owner'
                                    ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                                    : member.role === 'admin'
                                      ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
                                      : 'bg-muted text-muted-foreground',
                                )}
                              >
                                {ROLE_LABELS[member.role]}
                              </Badge>
                              {canManage && member.role !== 'owner' && (
                                <Button
                                  type="button"
                                  variant="ghost"
                                  size="icon-xs"
                                  aria-label={`移出 ${displayName}`}
                                  onClick={() => void handleRemoveMember(member)}
                                  className="size-6 opacity-0 transition-opacity group-hover:opacity-100 hover:text-[var(--nw-error)]"
                                >
                                  <X className="size-3.5" />
                                </Button>
                              )}
                            </>
                          )}
                        </div>
                      </div>
                    );
                  })}
                </div>
              </section>
            )}
          </div>
        )}
      </div>

      <InviteMembersDialog
        spaceId={space.id}
        existingUserIds={members.map((m) => m.user_id)}
        open={inviteOpen}
        onOpenChange={setInviteOpen}
      />

      <SpaceAssistantDrawer
        space={space}
        open={assistantDrawerOpen}
        onOpenChange={setAssistantDrawerOpen}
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
