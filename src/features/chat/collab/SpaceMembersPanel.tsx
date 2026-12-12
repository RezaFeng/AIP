import { Bot, Check, PencilLine, Plus, UserPlus, X } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type SpaceAgent,
  type SpaceApprovalPolicy,
  type SpaceCredentialMode,
  type SpaceDetail,
  type SpaceMember,
  type SpaceRole,
} from '@/api/spaces';
import { promptDialog } from '@/components/ConfirmDialog';
import { InfoPanel } from '@/components/InfoPanel';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { cn } from '@/lib/utils';
import { useChatAgents, useSessionModels } from '../queries';
import { workspaceModeLabel } from '../subagentStatus';
import { useSpaceCache } from './queries';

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

interface Props {
  space: SpaceDetail;
  agents: SpaceAgent[];
  members: SpaceMember[];
}

/** 协作群右侧「成员」根标签：群协作背景、单 AI员工细粒度权限切换、同事角色与群治理策略。 */
export function SpaceMembersPanel({ space, agents, members }: Props) {
  const cache = useSpaceCache();
  const { data: allEmployees = [] } = useChatAgents();
  const { data: models = [] } = useSessionModels();
  const [editingContext, setEditingContext] = useState(false);
  const [contextDraft, setContextDraft] = useState(space.context_prompt);
  const [savingContext, setSavingContext] = useState(false);

  const canManage = space.my_role === 'owner' || space.my_role === 'admin';
  const availableToAdd = allEmployees.filter((emp) => !agents.some((a) => a.agent_id === emp.id));
  const defaultModelName =
    models.find((m) => m.id === space.default_model_id)?.display_name ?? '沿用平台默认';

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
        credential_mode: 'trigger_user',
      });
      await cache.refreshMembers(space.id);
      toast.success('已添加 AI员工');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '添加 AI员工失败');
    }
  };

  const handleModeChange = async (agent: SpaceAgent, mode: SpaceCredentialMode) => {
    if (agent.credential_mode === mode) return;
    try {
      await spaceApi.updateAgent(space.id, agent.agent_id, { credential_mode: mode });
      await cache.refreshMembers(space.id);
      toast.success(`已调整「${agent.agent_name}」执行权限`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改执行权限失败');
    }
  };

  const handleInviteMember = async () => {
    const input = await promptDialog({
      title: '邀请同事加入协作群',
      placeholder: '输入同事账号（多人可用逗号分隔）',
      confirmText: '邀请',
    });
    if (!input) return;
    const usernames = input
      .split(/[,，\s]+/)
      .map((s) => s.trim())
      .filter(Boolean);
    if (usernames.length === 0) return;
    try {
      await spaceApi.addMembers(space.id, usernames);
      await cache.refreshMembers(space.id);
      toast.success('已发送邀请');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '邀请同事失败');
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
              const isShared = agent.credential_mode === 'shared_delegated';
              const modeLabel = isShared
                ? `${agent.delegated_by_name || '群主'}授权共用`
                : '按发起人权限';
              const meta = [
                workspaceModeLabel(agent.workspace_mode),
                agent.connector_names?.length
                  ? `连接器：${agent.connector_names.join(' / ')}`
                  : agent.access_tier === 'controlled_write'
                    ? '含写操作审批'
                    : '只读调研',
              ].join(' · ');

              return (
                <div
                  key={agent.agent_id}
                  className="flex items-center justify-between gap-2 rounded-lg border border-border bg-card px-2.5 py-2"
                >
                  <div className="flex min-w-0 items-center gap-2">
                    <span
                      className={cn(
                        'inline-flex size-7 shrink-0 items-center justify-center rounded-lg',
                        isShared
                          ? 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                          : agent.access_tier === 'controlled_write'
                            ? 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]'
                            : 'bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
                      )}
                    >
                      <Bot className="size-3.5" />
                    </span>
                    <div className="flex min-w-0 flex-col">
                      <span className="truncate text-xs font-semibold text-foreground">
                        {agent.agent_name}
                      </span>
                      <span className="truncate text-[11px] text-muted-foreground">{meta}</span>
                    </div>
                  </div>

                  <Select
                    value={agent.credential_mode}
                    disabled={!canManage}
                    onValueChange={(val) =>
                      val && void handleModeChange(agent, val as SpaceCredentialMode)
                    }
                  >
                    <SelectTrigger
                      size="sm"
                      aria-label={`${agent.agent_name} 权限模式`}
                      className={cn(
                        'h-6 shrink-0 gap-1 rounded-full border px-2 text-[11px] font-medium shadow-none',
                        isShared
                          ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                          : agent.access_tier === 'controlled_write'
                            ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                            : 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
                      )}
                    >
                      <SelectValue>{modeLabel}</SelectValue>
                    </SelectTrigger>
                    <SelectContent align="end">
                      <SelectItem value="shared_delegated">授权全群共用</SelectItem>
                      <SelectItem value="trigger_user">按发起人权限</SelectItem>
                    </SelectContent>
                  </Select>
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
                onClick={() => void handleInviteMember()}
                className="h-6 gap-1 text-[var(--nw-type-accent)]"
              >
                <UserPlus className="size-3" />
                邀请同事
              </Button>
            )}
          </div>

          <div className="grid grid-cols-2 gap-2">
            {members.map((member) => (
              <div
                key={member.user_id}
                className="flex items-center justify-between gap-2 rounded-lg border border-border bg-card px-2.5 py-2"
              >
                <div className="flex min-w-0 items-center gap-2">
                  <Avatar size="sm">
                    <AvatarFallback className="bg-[var(--nw-avatar-bg)] text-[11px] font-semibold text-[var(--nw-type-accent)]">
                      {member.display_name.slice(0, 1)}
                    </AvatarFallback>
                  </Avatar>
                  <div className="flex min-w-0 flex-col">
                    <span className="truncate text-xs font-medium text-foreground">
                      {member.display_name}
                    </span>
                    {member.department && (
                      <span className="truncate text-[11px] text-muted-foreground">
                        {member.department}
                      </span>
                    )}
                  </div>
                </div>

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
              </div>
            ))}
          </div>
        </section>

        <section className="flex flex-col gap-2">
          <h3 className="text-xs font-semibold text-foreground">群治理策略</h3>
          <InfoPanel
            className="text-xs"
            items={[
              { label: '默认模型', value: defaultModelName },
              { label: '工具审批归属', value: APPROVAL_LABELS[space.default_approval_policy] },
              { label: '新成员历史可见', value: '可见公开历史消息与群文件' },
              { label: '自动任务播报', value: '全状态播报至群聊' },
            ]}
          />
        </section>
      </div>
    </div>
  );
}
