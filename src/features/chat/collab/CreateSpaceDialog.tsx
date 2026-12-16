import { Bot, Plus, Sparkles, Users, X } from 'lucide-react';
import { useState } from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import {
  spaceApi,
  type SpaceAccessTier,
  type SpaceAmbientAccessTier,
  type SpaceApprovalPolicy,
  type SpaceAutoRespondMode,
  type SpaceDefaultAccessTier,
  type SpaceDefaultApprovalPolicy,
  type SpaceThinkingMode,
  type UserDirectoryItem,
} from '@/api/spaces';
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
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { useSessionModels } from '../queries';
import { normalizeThinkingMode, routerThinkingCapabilities } from '../reasoning';
import {
  ACCESS_TIER_OPTIONS,
  SPACE_ACCESS_TIER_BOUNDARY_HINT,
  SPACE_AMBIENT_TIER_LABELS,
  SPACE_AMBIENT_TIER_OPTIONS,
  SPACE_DEFAULT_TIER_LABELS,
  SPACE_DEFAULT_TIER_OPTIONS,
  formatEffectiveTierSummary,
} from './accessTier';
import {
  SPACE_APPROVAL_POLICY_HINT,
  SPACE_APPROVAL_POLICY_OPTIONS,
  SPACE_DEFAULT_APPROVAL_LABELS,
  SPACE_DEFAULT_APPROVAL_OPTIONS,
  formatEffectiveApprovalSummary,
} from './approvalPolicy';
import { useSpaceCache, useUsableAgents, useUserDirectory } from './queries';
import { RouterModelPicker } from './RouterModelPicker';

interface SelectedAgentConfig {
  agentId: number;
  name: string;
  accessTier: SpaceAccessTier;
  approvalPolicy: SpaceApprovalPolicy;
}

const AUTO_RESPOND_MODE_LABELS: Record<SpaceAutoRespondMode, string> = {
  smart_assist: '智能感知自动响应（默认）',
  mention_only: '仅 @ 时响应',
};

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** 新建协作群弹窗：支持群背景、单 AI员工细粒度执行权限、基于用户目录邀请同事与群治理策略。 */
export function CreateSpaceDialog({ open, onOpenChange }: Props) {
  const navigate = useNavigate();
  const cache = useSpaceCache();
  const { data: employees = [] } = useUsableAgents();
  const { data: models = [] } = useSessionModels();
  const selectableModels = models.filter((m) => m.selectable);

  const [title, setTitle] = useState('');
  const [contextPrompt, setContextPrompt] = useState('');
  const [selectedAgents, setSelectedAgents] = useState<SelectedAgentConfig[]>([]);
  const [memberQuery, setMemberQuery] = useState('');
  const [invitedMembers, setInvitedMembers] = useState<UserDirectoryItem[]>([]);
  const [modelId, setModelId] = useState<string>('default');
  const [approvalPolicy, setApprovalPolicy] = useState<SpaceDefaultApprovalPolicy>('trigger_user');
  const [defaultAccessTier, setDefaultAccessTier] =
    useState<SpaceDefaultAccessTier>('controlled_write');
  const [ambientAccessTier, setAmbientAccessTier] = useState<SpaceAmbientAccessTier>('inherit');
  const [autoRespondMode, setAutoRespondMode] = useState<SpaceAutoRespondMode>('smart_assist');
  const [routerModelId, setRouterModelId] = useState<number | null>(null);
  const [routerThinkingMode, setRouterThinkingMode] = useState<SpaceThinkingMode>('disabled');
  const [routerPrompt, setRouterPrompt] = useState('');
  const [adminsOnlyAutomation, setAdminsOnlyAutomation] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const directoryQuery = useUserDirectory(memberQuery);
  const directoryResults = (directoryQuery.data ?? []).filter(
    (u) => !invitedMembers.some((m) => m.id === u.id),
  );

  const availableAgents = employees.filter(
    (emp) => !emp.is_system_default && !selectedAgents.some((item) => item.agentId === emp.id),
  );

  const addAgent = (agentId: number, name: string) => {
    setSelectedAgents((prev) => [
      ...prev,
      { agentId, name, accessTier: 'inherit', approvalPolicy: 'inherit' },
    ]);
  };

  const updateAgentTier = (agentId: number, accessTier: SpaceAccessTier) => {
    setSelectedAgents((prev) =>
      prev.map((item) => (item.agentId === agentId ? { ...item, accessTier } : item)),
    );
  };

  const updateAgentApprovalPolicy = (agentId: number, nextPolicy: SpaceApprovalPolicy) => {
    setSelectedAgents((prev) =>
      prev.map((item) =>
        item.agentId === agentId ? { ...item, approvalPolicy: nextPolicy } : item,
      ),
    );
  };

  const removeAgent = (agentId: number) => {
    setSelectedAgents((prev) => prev.filter((item) => item.agentId !== agentId));
  };

  const selectMember = (user: UserDirectoryItem) => {
    setInvitedMembers((prev) => (prev.some((m) => m.id === user.id) ? prev : [...prev, user]));
    setMemberQuery('');
  };

  const handleRouterModelChange = (nextModelId: number | null) => {
    setRouterModelId(nextModelId);
    const nextCaps = routerThinkingCapabilities(models, nextModelId);
    if (nextCaps.supportsReasoning) {
      setRouterThinkingMode((prev) => normalizeThinkingMode(prev, nextCaps));
    }
  };

  const reset = () => {
    setTitle('');
    setContextPrompt('');
    setSelectedAgents([]);
    setMemberQuery('');
    setInvitedMembers([]);
    setModelId('default');
    setApprovalPolicy('trigger_user');
    setDefaultAccessTier('controlled_write');
    setAmbientAccessTier('inherit');
    setAutoRespondMode('smart_assist');
    setRouterModelId(null);
    setRouterThinkingMode('disabled');
    setRouterPrompt('');
    setAdminsOnlyAutomation(false);
  };

  const handleSubmit = async () => {
    const cleanTitle = title.trim();
    if (!cleanTitle) {
      toast.warning('请输入协作群名称');
      return;
    }
    setSubmitting(true);
    try {
      const created = await spaceApi.create({
        title: cleanTitle,
        context_prompt: contextPrompt.trim(),
        default_model_id: modelId === 'default' ? null : Number(modelId),
        default_approval_policy: approvalPolicy,
        default_access_tier: defaultAccessTier,
        ambient_access_tier: ambientAccessTier,
        automation_manage_policy: adminsOnlyAutomation ? 'admins_only' : 'all_members',
        auto_respond_mode: autoRespondMode,
        router_prompt: routerPrompt.trim(),
        router_model_id: routerModelId,
        router_thinking_mode: routerThinkingMode,
        member_user_ids: invitedMembers.map((m) => m.id),
        agents: selectedAgents.map((item) => ({
          agent_id: item.agentId,
          access_tier: item.accessTier,
          approval_policy: item.approvalPolicy,
          workspace_mode: 'isolated' as const,
        })),
      });
      await cache.refreshList();
      reset();
      onOpenChange(false);
      toast.success('已创建协作群');
      void navigate(`/chat/spaces/${created.id}`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '创建协作群失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[560px]">
        <DialogHeader>
          <DialogTitle>新建协作群</DialogTitle>
        </DialogHeader>

        <div className="flex max-h-[68vh] flex-col gap-4 overflow-y-auto py-1 pr-1">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="space-title">协作群名称</Label>
            <Input
              id="space-title"
              value={title}
              onChange={(e) => setTitle(e.target.value)}
              placeholder="例如：番禺片区春检协同群"
              maxLength={128}
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="space-context">协作背景与目标</Label>
            <Textarea
              id="space-context"
              value={contextPrompt}
              onChange={(e) => setContextPrompt(e.target.value)}
              placeholder="描述协作范围、关键关注指标与业务背景"
              rows={3}
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <div className="flex items-center justify-between">
              <Label>群内 AI员工</Label>
              <DropdownMenu>
                <DropdownMenuTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      disabled={availableAgents.length === 0}
                      className="gap-1 text-primary hover:text-primary"
                    />
                  }
                >
                  <Plus className="size-3.5" />
                  添加 AI员工
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="max-h-60 w-56">
                  {availableAgents.map((emp) => (
                    <DropdownMenuItem key={emp.id} onClick={() => addAgent(emp.id, emp.name)}>
                      <Bot className="size-4 text-primary" />
                      <span className="truncate">{emp.name}</span>
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
            </div>

            <div className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-2">
              <div className="flex items-center justify-between gap-2 rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 px-2.5 py-1.5">
                <div className="flex min-w-0 items-center gap-2">
                  <Sparkles className="size-3.5 shrink-0 text-primary" />
                  <span className="truncate text-xs font-medium text-foreground">群助手</span>
                </div>
                <Badge
                  variant="outline"
                  className="h-5 border-[var(--nw-primary-border)] bg-background px-2 text-[11px] font-normal text-[var(--nw-type-accent)]"
                >
                  内置默认 · 无个人凭据
                </Badge>
              </div>
              {selectedAgents.length === 0 ? (
                <div className="py-1.5 text-center text-xs text-muted-foreground">
                  可按需添加专职 AI员工（默认由创建人委托全群共享）
                </div>
              ) : (
                selectedAgents.map((item) => (
                  <div
                    key={item.agentId}
                    className="flex flex-col gap-2 rounded-md border border-border bg-card px-2.5 py-2"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <div className="flex min-w-0 items-center gap-2">
                        <Bot className="size-3.5 shrink-0 text-primary" />
                        <span className="truncate text-xs font-medium text-foreground">
                          {item.name}
                        </span>
                      </div>
                      <div className="flex shrink-0 items-center gap-1.5">
                        <Badge
                          variant="outline"
                          className="h-5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 text-[11px] font-normal text-[var(--nw-type-accent)]"
                        >
                          全群共享
                        </Badge>
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-xs"
                          aria-label={`移除 ${item.name}`}
                          onClick={() => removeAgent(item.agentId)}
                          className="size-6 text-muted-foreground hover:text-foreground"
                        >
                          <X className="size-3.5" />
                        </Button>
                      </div>
                    </div>
                    <div className="grid grid-cols-1 gap-1.5 sm:grid-cols-2">
                      <Select
                        value={item.accessTier}
                        onValueChange={(val) =>
                          val && updateAgentTier(item.agentId, val as SpaceAccessTier)
                        }
                      >
                        <SelectTrigger
                          size="sm"
                          aria-label={`${item.name} 权限档位`}
                          className="h-7 w-full gap-1 rounded-md border border-border bg-muted px-2 text-xs font-normal text-foreground shadow-none"
                        >
                          <SelectValue>
                            权限：
                            {formatEffectiveTierSummary(item.accessTier, null, defaultAccessTier)}
                          </SelectValue>
                        </SelectTrigger>
                        <SelectContent align="start">
                          {ACCESS_TIER_OPTIONS.map((opt) => (
                            <SelectItem key={opt.value} value={opt.value}>
                              {opt.value === 'inherit'
                                ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}）`
                                : opt.label}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>

                      <Select
                        value={item.approvalPolicy}
                        onValueChange={(val) =>
                          val && updateAgentApprovalPolicy(item.agentId, val as SpaceApprovalPolicy)
                        }
                      >
                        <SelectTrigger
                          size="sm"
                          aria-label={`${item.name} 工具审批`}
                          className="h-7 w-full gap-1 rounded-md border border-border bg-muted px-2 text-xs font-normal text-foreground shadow-none"
                        >
                          <SelectValue>
                            审批：
                            {formatEffectiveApprovalSummary(
                              item.approvalPolicy,
                              null,
                              approvalPolicy,
                            )}
                          </SelectValue>
                        </SelectTrigger>
                        <SelectContent align="end">
                          {SPACE_APPROVAL_POLICY_OPTIONS.map((opt) => (
                            <SelectItem key={opt.value} value={opt.value}>
                              {opt.value === 'inherit'
                                ? `跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[approvalPolicy]}）`
                                : opt.label}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="space-member-input">邀请同事</Label>
            <div className="relative">
              <Input
                id="space-member-input"
                value={memberQuery}
                onChange={(e) => setMemberQuery(e.target.value)}
                placeholder="输入同事账号或姓名搜索"
              />
              {memberQuery.trim().length > 0 && (
                <div className="mt-1 max-h-40 overflow-y-auto rounded-lg border border-border bg-popover p-1 shadow-md">
                  {directoryQuery.isFetching ? (
                    <div className="px-2.5 py-2 text-xs text-muted-foreground">搜索中…</div>
                  ) : directoryResults.length === 0 ? (
                    <div className="px-2.5 py-2 text-xs text-muted-foreground">未找到匹配同事</div>
                  ) : (
                    directoryResults.map((user) => (
                      <button
                        key={user.id}
                        type="button"
                        onClick={() => selectMember(user)}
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
            </div>
            {invitedMembers.length > 0 && (
              <div className="flex flex-wrap gap-1.5 pt-1">
                {invitedMembers.map((user) => {
                  const displayName = user.nickname || user.username;
                  return (
                    <Badge
                      key={user.id}
                      variant="outline"
                      className="gap-1 bg-muted font-normal text-foreground"
                    >
                      <span>{displayName}</span>
                      <button
                        type="button"
                        aria-label={`移除 ${displayName}`}
                        onClick={() =>
                          setInvitedMembers((prev) => prev.filter((item) => item.id !== user.id))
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

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1.5">
              <Label>默认模型</Label>
              <Select value={modelId} onValueChange={(v) => v && setModelId(v)}>
                <SelectTrigger className="w-full">
                  <SelectValue>
                    {modelId === 'default'
                      ? '沿用平台默认'
                      : (selectableModels.find((m) => String(m.id) === modelId)?.display_name ??
                        '沿用平台默认')}
                  </SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="default">沿用平台默认</SelectItem>
                  {selectableModels.map((m) => (
                    <SelectItem key={m.id} value={String(m.id)}>
                      {m.display_name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex flex-col gap-1.5">
              <FieldHint
                htmlFor="space-default-approval-policy"
                label="工具审批"
                hint={SPACE_APPROVAL_POLICY_HINT}
              />
              <Select
                value={approvalPolicy}
                onValueChange={(v) => v && setApprovalPolicy(v as SpaceDefaultApprovalPolicy)}
              >
                <SelectTrigger
                  id="space-default-approval-policy"
                  aria-label="工具审批"
                  className="w-full"
                >
                  <SelectValue>{SPACE_DEFAULT_APPROVAL_LABELS[approvalPolicy]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  {SPACE_DEFAULT_APPROVAL_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1.5">
              <FieldHint
                htmlFor="space-default-access-tier"
                label="群默认权限"
                hint={SPACE_ACCESS_TIER_BOUNDARY_HINT}
              />
              <Select
                value={defaultAccessTier}
                onValueChange={(v) => v && setDefaultAccessTier(v as SpaceDefaultAccessTier)}
              >
                <SelectTrigger id="space-default-access-tier" className="w-full">
                  <SelectValue>{SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  {SPACE_DEFAULT_TIER_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex flex-col gap-1.5">
              <FieldHint
                htmlFor="space-ambient-access-tier"
                label="智能感知权限"
                hint="智能感知主动介入时的权限上限（仅收紧、不提权）。"
              />
              <Select
                value={ambientAccessTier}
                onValueChange={(v) => v && setAmbientAccessTier(v as SpaceAmbientAccessTier)}
              >
                <SelectTrigger id="space-ambient-access-tier" className="w-full">
                  <SelectValue>{SPACE_AMBIENT_TIER_LABELS[ambientAccessTier]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  {SPACE_AMBIENT_TIER_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1.5">
              <Label>智能感知响应模式</Label>
              <Select
                value={autoRespondMode}
                onValueChange={(v) => v && setAutoRespondMode(v as SpaceAutoRespondMode)}
              >
                <SelectTrigger className="w-full" aria-label="智能感知响应模式">
                  <SelectValue>{AUTO_RESPOND_MODE_LABELS[autoRespondMode]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="smart_assist">智能感知自动响应（默认）</SelectItem>
                  <SelectItem value="mention_only">仅 @ 时响应</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="flex flex-col gap-1.5">
              <Label htmlFor="space-router-model">路由专用轻量模型</Label>
              <RouterModelPicker
                id="space-router-model"
                ariaLabel="路由专用轻量模型"
                models={models}
                modelId={routerModelId}
                thinkingMode={routerThinkingMode}
                onModelChange={handleRouterModelChange}
                onThinkingModeChange={setRouterThinkingMode}
                align="end"
                triggerClassName="w-full"
              />
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <div className="flex items-center justify-between gap-2">
              <Label htmlFor="space-router-prompt">话题路由与智能感知指令</Label>
              <span className="text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                {routerPrompt.length}/4096
              </span>
            </div>
            <Textarea
              id="space-router-prompt"
              value={routerPrompt}
              onChange={(e) => setRouterPrompt(e.target.value)}
              placeholder="可选，例如：涉及电网负荷预测或报表统计时优先由对应专职 AI员工响应"
              maxLength={4096}
              rows={2}
            />
          </div>

          <div className="flex items-center justify-between gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5">
            <Label htmlFor="space-auto-admin" className="cursor-pointer text-xs font-normal">
              仅群主与管理员可管理群自动任务
            </Label>
            <Switch
              id="space-auto-admin"
              checked={adminsOnlyAutomation}
              onCheckedChange={setAdminsOnlyAutomation}
            />
          </div>
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button type="button" loading={submitting} onClick={() => void handleSubmit()}>
            创建协作群
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
