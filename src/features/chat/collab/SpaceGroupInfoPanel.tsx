import { AlertTriangle, Bot, Minus, Plus, Users, X } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type Space,
  type SpaceAccessTier,
  type SpaceAgent,
  type SpaceApprovalPolicy,
  type SpaceDefaultAccessTier,
  type SpaceDefaultApprovalPolicy,
  type SpaceMember,
  type SpaceRole,
  type UserDirectoryItem,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
import { SearchInput } from '@/components/SearchInput';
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
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import {
  ACCESS_TIER_OPTIONS,
  SPACE_DEFAULT_TIER_LABELS,
  concreteSpaceTierOf,
  formatEffectiveTierSummary,
} from './accessTier';
import {
  SPACE_APPROVAL_POLICY_OPTIONS,
  SPACE_DEFAULT_APPROVAL_LABELS,
  concreteSpaceApprovalPolicyOf,
  formatEffectiveApprovalSummary,
} from './approvalPolicy';
import { useSpaceCache, useUsableAgents, useUserDirectory } from './queries';
import { SpaceAgentDetailView } from './SpaceAgentDetailView';
import { SpaceAssistantDrawer } from './SpaceAssistantDrawer';
import { SpaceSettingsPanel } from './SpaceSettingsPanel';

export function memberDisplayName(member: Pick<SpaceMember, 'nickname' | 'username'>): string {
  return (member.nickname || member.username).trim();
}

const ROLE_LABELS: Record<SpaceRole, string> = {
  owner: '群主',
  admin: '管理员',
  member: '成员',
};

interface Props {
  space: Space;
  agents: SpaceAgent[];
  members: SpaceMember[];
  currentUserId?: number;
  onDeleted: () => void;
}

/** 统一协作群详情抽屉：4 列人机混排成员矩阵 + 点击 AI员工直达能力详情 + 矩阵移出态 + 群设置。 */
export function SpaceGroupInfoPanel({ space, agents, members, currentUserId, onDeleted }: Props) {
  const cache = useSpaceCache();
  const { data: allEmployees = [] } = useUsableAgents();
  const [keyword, setKeyword] = useState('');
  const [removeMode, setRemoveMode] = useState(false);
  const [selectedAgentId, setSelectedAgentId] = useState<number | null>(null);
  const [addDialogOpen, setAddDialogOpen] = useState(false);
  const [assistantDrawerOpen, setAssistantDrawerOpen] = useState(false);

  const isOwner = space.current_user_role === 'owner';
  const canManage = isOwner || space.current_user_role === 'admin';

  const specializedAgents = useMemo(
    () => agents.filter((a) => !a.is_space_assistant && a.agent_id != null),
    [agents],
  );
  const unhealthyAgents = useMemo(
    () => specializedAgents.filter((a) => !a.credential_healthy),
    [specializedAgents],
  );

  const selectedAgent = useMemo(
    () =>
      selectedAgentId != null
        ? (specializedAgents.find((a) => a.agent_id === selectedAgentId) ?? null)
        : null,
    [selectedAgentId, specializedAgents],
  );

  const filteredMembers = useMemo(
    () => members.filter((m) => matchesKeyword(keyword, `${memberDisplayName(m)} ${m.username}`)),
    [keyword, members],
  );
  const filteredAgents = useMemo(
    () =>
      specializedAgents.filter((a) =>
        matchesKeyword(keyword, `${a.name} ${a.description ?? ''} ${a.delegated_by_name ?? ''}`),
      ),
    [keyword, specializedAgents],
  );
  const showAssistant = !keyword.trim() || matchesKeyword(keyword, '群助手');

  const availableAgents = useMemo(
    () =>
      allEmployees.filter(
        (emp) => !emp.is_system_default && !agents.some((a) => a.agent_id === emp.id),
      ),
    [agents, allEmployees],
  );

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

  const handleRemoveAgent = async (agent: SpaceAgent) => {
    if (agent.agent_id == null) return;
    const ok = await confirmDialog({
      title: `移出「${agent.name}」？`,
      description: '移出后将终止该 AI员工在当前协作群的在途任务。',
      confirmText: '移出',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.removeAgent(space.id, agent.agent_id);
      await cache.refreshMembers(space.id);
      toast.success(`已移出「${agent.name}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '移出 AI员工失败');
    }
  };

  if (selectedAgent) {
    return (
      <SpaceAgentDetailView
        space={space}
        agent={selectedAgent}
        canManage={canManage}
        onBack={() => setSelectedAgentId(null)}
        onRemoved={() => setSelectedAgentId(null)}
      />
    );
  }

  const noSearchMatch =
    keyword.trim().length > 0 &&
    !showAssistant &&
    filteredMembers.length === 0 &&
    filteredAgents.length === 0;

  return (
    <div className="flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain">
        <div className="flex flex-col gap-4 border-b border-[var(--nw-border-subtle)] p-4">
          <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索群成员" />

          {unhealthyAgents.length > 0 && (
            <div className="flex items-start gap-2 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-3 py-2 text-xs text-[var(--nw-warning-strong)]">
              <AlertTriangle className="mt-0.5 size-3.5 shrink-0 text-[var(--nw-warning)]" />
              <span>{unhealthyAgents.length} 位 AI员工存在凭据异常，点击对应头像可重新授权。</span>
            </div>
          )}

          {removeMode && (
            <div className="flex items-center justify-between gap-2 rounded-xl border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] px-3 py-2 text-xs text-[var(--nw-error)]">
              <span>点击头像右上角红色按钮可移出成员</span>
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={() => setRemoveMode(false)}
                className="border-[var(--nw-error-border)] bg-card text-foreground"
              >
                完成
              </Button>
            </div>
          )}

          {noSearchMatch ? (
            <EmptyState compact title="未找到匹配成员" description="请尝试其他姓名或 AI员工名称" />
          ) : (
            <div className="grid grid-cols-4 gap-x-2 gap-y-3.5">
              {filteredMembers.map((member) => {
                const name = memberDisplayName(member);
                const canRemoveThis =
                  removeMode &&
                  canManage &&
                  member.role !== 'owner' &&
                  member.user_id !== currentUserId;
                const canEditRole =
                  !removeMode &&
                  isOwner &&
                  member.role !== 'owner' &&
                  member.user_id !== currentUserId;

                const tile = (
                  <div className="flex flex-col items-center gap-1.5 text-center">
                    <MemberAvatar
                      name={name}
                      kind="human"
                      size="lg"
                      removable={canRemoveThis}
                      onRemoveClick={() => void handleRemoveMember(member)}
                    />
                    <span className="w-full truncate text-xs text-foreground" title={name}>
                      {name}
                    </span>
                  </div>
                );

                if (canEditRole) {
                  return (
                    <DropdownMenu key={`u-${member.user_id}`}>
                      <DropdownMenuTrigger
                        render={
                          <button
                            type="button"
                            className="cursor-pointer rounded-lg p-1 transition-colors hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                          />
                        }
                      >
                        {tile}
                      </DropdownMenuTrigger>
                      <DropdownMenuContent align="center">
                        <DropdownMenuItem
                          onClick={() =>
                            void handleRoleChange(
                              member,
                              member.role === 'admin' ? 'member' : 'admin',
                            )
                          }
                        >
                          {member.role === 'admin' ? '取消管理员' : '设为管理员'}
                        </DropdownMenuItem>
                        <DropdownMenuItem onClick={() => void handleRoleChange(member, 'owner')}>
                          转让群主
                        </DropdownMenuItem>
                        <DropdownMenuSeparator />
                        <DropdownMenuItem
                          variant="destructive"
                          onClick={() => void handleRemoveMember(member)}
                        >
                          移出协作群
                        </DropdownMenuItem>
                      </DropdownMenuContent>
                    </DropdownMenu>
                  );
                }

                return (
                  <div key={`u-${member.user_id}`} className="rounded-lg p-1">
                    {tile}
                  </div>
                );
              })}

              {showAssistant && (
                <button
                  type="button"
                  onClick={() => {
                    cache.clearAssistantConfig(space.id);
                    setAssistantDrawerOpen(true);
                  }}
                  className="flex cursor-pointer flex-col items-center gap-1.5 rounded-lg p-1 text-center transition-colors hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                >
                  <MemberAvatar name="群助手" kind="assistant" size="lg" showAgentCornerBadge />
                  <span className="w-full truncate text-xs text-foreground">群助手</span>
                </button>
              )}

              {filteredAgents.map((agent) => (
                <button
                  key={`a-${agent.agent_id}`}
                  type="button"
                  data-space-agent-tile={agent.agent_id}
                  aria-label={`查看 ${agent.name} 能力详情`}
                  onClick={() => {
                    if (removeMode) return;
                    if (agent.agent_id != null) setSelectedAgentId(agent.agent_id);
                  }}
                  className="flex cursor-pointer flex-col items-center gap-1.5 rounded-lg p-1 text-center transition-colors hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                >
                  <MemberAvatar
                    name={agent.name}
                    kind="agent"
                    size="lg"
                    showAgentCornerBadge
                    warningDot={!agent.credential_healthy}
                    removable={removeMode && canManage}
                    onRemoveClick={() => void handleRemoveAgent(agent)}
                  />
                  <span className="w-full truncate text-xs text-foreground" title={agent.name}>
                    {agent.name}
                  </span>
                </button>
              ))}

              {canManage && !keyword.trim() && (
                <>
                  <button
                    type="button"
                    onClick={() => setAddDialogOpen(true)}
                    className="flex cursor-pointer flex-col items-center gap-1.5 rounded-lg p-1 text-center transition-colors hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                  >
                    <span className="inline-flex size-11 items-center justify-center rounded-xl border border-dashed border-[var(--nw-border-strong)] bg-card text-muted-foreground transition-colors hover:border-primary hover:text-primary">
                      <Plus className="size-5" />
                    </span>
                    <span className="text-xs text-muted-foreground">添加</span>
                  </button>

                  <button
                    type="button"
                    onClick={() => setRemoveMode((prev) => !prev)}
                    className="flex cursor-pointer flex-col items-center gap-1.5 rounded-lg p-1 text-center transition-colors hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                  >
                    <span
                      className={cn(
                        'inline-flex size-11 items-center justify-center rounded-xl border border-dashed transition-colors',
                        removeMode
                          ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]'
                          : 'border-[var(--nw-border-strong)] bg-card text-muted-foreground hover:border-destructive hover:text-destructive',
                      )}
                    >
                      <Minus className="size-5" />
                    </span>
                    <span className="text-xs text-muted-foreground">
                      {removeMode ? '取消移除' : '移除'}
                    </span>
                  </button>
                </>
              )}
            </div>
          )}
        </div>

        <SpaceSettingsPanel space={space} onDeleted={onDeleted} />
      </div>

      <AddMemberOrAgentDialog
        spaceId={space.id}
        defaultAccessTier={concreteSpaceTierOf(space.default_access_tier)}
        defaultApprovalPolicy={concreteSpaceApprovalPolicyOf(space.default_approval_policy)}
        existingUserIds={members.map((m) => m.user_id)}
        availableAgents={availableAgents}
        open={addDialogOpen}
        onOpenChange={setAddDialogOpen}
      />

      <SpaceAssistantDrawer
        space={space}
        open={assistantDrawerOpen}
        onOpenChange={setAssistantDrawerOpen}
      />
    </div>
  );
}

function AddMemberOrAgentDialog({
  spaceId,
  defaultAccessTier,
  defaultApprovalPolicy,
  existingUserIds,
  availableAgents,
  open,
  onOpenChange,
}: {
  spaceId: string;
  defaultAccessTier: SpaceDefaultAccessTier;
  defaultApprovalPolicy: SpaceDefaultApprovalPolicy;
  existingUserIds: number[];
  availableAgents: { id: number; name: string; description?: string | null }[];
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const cache = useSpaceCache();
  const [tab, setTab] = useState<'human' | 'agent'>('human');
  const [query, setQuery] = useState('');
  const [selectedUsers, setSelectedUsers] = useState<UserDirectoryItem[]>([]);
  const [agentAccessTier, setAgentAccessTier] = useState<SpaceAccessTier>('inherit');
  const [agentApprovalPolicy, setAgentApprovalPolicy] = useState<SpaceApprovalPolicy>('inherit');
  const [submitting, setSubmitting] = useState(false);

  const handleDialogOpenChange = (next: boolean) => {
    if (!next) {
      setAgentAccessTier('inherit');
      setAgentApprovalPolicy('inherit');
    }
    onOpenChange(next);
  };

  const directory = useUserDirectory(query);
  const existingSet = new Set(existingUserIds);
  const candidates = (directory.data ?? []).filter(
    (u) => !existingSet.has(u.id) && !selectedUsers.some((s) => s.id === u.id),
  );

  const handleInviteUsers = async () => {
    if (selectedUsers.length === 0) return;
    setSubmitting(true);
    try {
      await spaceApi.addMembers(
        spaceId,
        selectedUsers.map((u) => u.id),
      );
      await cache.refreshMembers(spaceId);
      setSelectedUsers([]);
      setQuery('');
      onOpenChange(false);
      toast.success('已邀请同事加入协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '邀请同事失败');
    } finally {
      setSubmitting(false);
    }
  };

  const handleAddAgent = async (agentId: number) => {
    setSubmitting(true);
    try {
      await spaceApi.addAgent(spaceId, {
        agent_id: agentId,
        access_tier: agentAccessTier,
        approval_policy: agentApprovalPolicy,
        workspace_mode: 'isolated',
      });
      await cache.refreshMembers(spaceId);
      setAgentAccessTier('inherit');
      setAgentApprovalPolicy('inherit');
      toast.success('已添加 AI员工');
      onOpenChange(false);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '添加 AI员工失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={handleDialogOpenChange}>
      <DialogContent className="sm:max-w-[460px]">
        <DialogHeader>
          <DialogTitle>添加群成员</DialogTitle>
        </DialogHeader>

        <Tabs value={tab} onValueChange={(v) => setTab(v as 'human' | 'agent')}>
          <TabsList variant="line">
            <TabsTrigger value="human">邀请同事</TabsTrigger>
            <TabsTrigger value="agent">添加 AI员工</TabsTrigger>
          </TabsList>

          <TabsContent value="human" className="mt-3 flex flex-col gap-3">
            <Input
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="输入同事账号或姓名搜索"
            />

            {query.trim().length > 0 && (
              <div className="max-h-44 overflow-y-auto rounded-lg border border-border bg-card p-1">
                {directory.isFetching ? (
                  <div className="px-3 py-2 text-xs text-muted-foreground">搜索中…</div>
                ) : candidates.length === 0 ? (
                  <div className="px-3 py-2 text-xs text-muted-foreground">未找到可邀请的同事</div>
                ) : (
                  candidates.map((user) => (
                    <button
                      key={user.id}
                      type="button"
                      onClick={() => {
                        setSelectedUsers((prev) => [...prev, user]);
                        setQuery('');
                      }}
                      className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-md px-3 py-2 text-left text-xs transition-colors hover:bg-accent"
                    >
                      <span className="flex items-center gap-2 font-medium text-foreground">
                        <Users className="size-3.5 text-muted-foreground" />
                        {user.nickname || user.username}
                      </span>
                      <span className="text-xs text-muted-foreground">{user.username}</span>
                    </button>
                  ))
                )}
              </div>
            )}

            {selectedUsers.length > 0 && (
              <div className="flex flex-wrap gap-2">
                {selectedUsers.map((user) => {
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
                          setSelectedUsers((prev) => prev.filter((item) => item.id !== user.id))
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

            <DialogFooter className="pt-2">
              <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
                取消
              </Button>
              <Button
                type="button"
                disabled={selectedUsers.length === 0}
                loading={submitting}
                onClick={() => void handleInviteUsers()}
              >
                邀请
              </Button>
            </DialogFooter>
          </TabsContent>

          <TabsContent value="agent" className="mt-3 flex flex-col gap-2.5">
            {availableAgents.length === 0 ? (
              <EmptyState
                compact
                title="暂无可添加的 AI员工"
                description="所有可用 AI员工均已在群内"
              />
            ) : (
              <>
                <div className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5">
                  <div className="flex items-center justify-between gap-3">
                    <span className="text-xs font-medium text-foreground">拉入执行权限</span>
                    <Select
                      value={agentAccessTier}
                      disabled={submitting}
                      onValueChange={(val) => val && setAgentAccessTier(val as SpaceAccessTier)}
                    >
                      <SelectTrigger
                        size="sm"
                        aria-label="拉入执行权限"
                        className="h-7 min-w-44 bg-background text-xs"
                      >
                        <SelectValue>
                          {formatEffectiveTierSummary(agentAccessTier, null, defaultAccessTier)}
                        </SelectValue>
                      </SelectTrigger>
                      <SelectContent align="end">
                        {ACCESS_TIER_OPTIONS.map((opt) => (
                          <SelectItem key={opt.value} value={opt.value}>
                            {opt.value === 'inherit'
                              ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}）`
                              : opt.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>

                  <div className="flex items-center justify-between gap-3">
                    <span className="text-xs font-medium text-foreground">拉入审批策略</span>
                    <Select
                      value={agentApprovalPolicy}
                      disabled={submitting}
                      onValueChange={(val) =>
                        val && setAgentApprovalPolicy(val as SpaceApprovalPolicy)
                      }
                    >
                      <SelectTrigger
                        size="sm"
                        aria-label="拉入审批策略"
                        className="h-7 min-w-44 bg-background text-xs"
                      >
                        <SelectValue>
                          {formatEffectiveApprovalSummary(
                            agentApprovalPolicy,
                            null,
                            defaultApprovalPolicy,
                          )}
                        </SelectValue>
                      </SelectTrigger>
                      <SelectContent align="end">
                        {SPACE_APPROVAL_POLICY_OPTIONS.map((opt) => (
                          <SelectItem key={opt.value} value={opt.value}>
                            {opt.value === 'inherit'
                              ? `跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[defaultApprovalPolicy]}）`
                              : opt.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                </div>

                <div className="flex max-h-64 flex-col gap-2 overflow-y-auto">
                  {availableAgents.map((emp) => (
                    <div
                      key={emp.id}
                      className="flex items-center justify-between gap-3 rounded-xl border border-border bg-card px-3 py-2.5"
                    >
                      <div className="flex min-w-0 items-center gap-2.5">
                        <MemberAvatar name={emp.name} kind="agent" size="sm" />
                        <div className="min-w-0">
                          <div className="truncate text-sm font-medium text-foreground">
                            {emp.name}
                          </div>
                          {emp.description && (
                            <div className="truncate text-xs text-muted-foreground">
                              {emp.description}
                            </div>
                          )}
                        </div>
                      </div>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={submitting}
                        onClick={() => void handleAddAgent(emp.id)}
                      >
                        <Bot className="size-3.5" />
                        添加
                      </Button>
                    </div>
                  ))}
                </div>
              </>
            )}
          </TabsContent>
        </Tabs>
      </DialogContent>
    </Dialog>
  );
}
