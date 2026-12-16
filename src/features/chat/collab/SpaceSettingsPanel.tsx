import { Archive, Check, CircleHelp, Info, Pencil, Trash2, X } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type Space,
  type SpaceAmbientAccessTier,
  type SpaceAutoRespondMode,
  type SpaceAutomationManagePolicy,
  type SpaceDefaultAccessTier,
  type SpaceDefaultApprovalPolicy,
  type SpaceThinkingMode,
} from '@/api/spaces';
import { confirmDialog, promptDialog } from '@/components/ConfirmDialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import { ModelPicker, type ModelOption } from '../ModelPicker';
import { useSessionModels } from '../queries';
import { normalizeThinkingMode, reasoningLabels, routerThinkingCapabilities } from '../reasoning';
import {
  SPACE_ACCESS_TIER_BOUNDARY_HINT,
  SPACE_ACCESS_TIER_SHORT_NOTE,
  SPACE_AMBIENT_TIER_LABELS,
  SPACE_AMBIENT_TIER_OPTIONS,
  SPACE_DEFAULT_TIER_LABELS,
  SPACE_DEFAULT_TIER_OPTIONS,
  ambientAccessTierOf,
  concreteSpaceTierOf,
} from './accessTier';
import {
  SPACE_APPROVAL_POLICY_HINT,
  SPACE_DEFAULT_APPROVAL_LABELS,
  SPACE_DEFAULT_APPROVAL_OPTIONS,
  concreteSpaceApprovalPolicyOf,
} from './approvalPolicy';
import { useSpaceCache } from './queries';
import { ROUTER_AUTO_MODEL_LABEL, RouterModelPicker } from './RouterModelPicker';

const AUTO_RESPOND_LABELS: Record<SpaceAutoRespondMode, string> = {
  smart_assist: '智能感知自动响应',
  mention_only: '仅 @ 时响应',
};

interface Props {
  space: Space;
  onDeleted: () => void;
}

/** 协作群右侧独立「群设置」抽屉：分组白卡布局，承接群基本信息、智能感知与路由、群治理及归档解散。 */
export function SpaceSettingsPanel({ space, onDeleted }: Props) {
  const cache = useSpaceCache();
  const { data: models = [] } = useSessionModels();

  const [editingContext, setEditingContext] = useState(false);
  const [contextDraft, setContextDraft] = useState(space.context_prompt);
  const [savingContext, setSavingContext] = useState(false);

  const [editingRouterPrompt, setEditingRouterPrompt] = useState(false);
  const [routerPromptDraft, setRouterPromptDraft] = useState(space.router_prompt ?? '');
  const [savingRouterPrompt, setSavingRouterPrompt] = useState(false);

  const [updatingPolicy, setUpdatingPolicy] = useState(false);

  const isOwner = space.current_user_role === 'owner';
  const canManage = isOwner || space.current_user_role === 'admin';

  const modelOptions = useMemo<ModelOption[]>(
    () =>
      models.map((m) => ({
        id: m.id,
        label: m.display_name,
        provider: m.provider_name || undefined,
        disabled: !m.selectable,
      })),
    [models],
  );

  const defaultModelName =
    models.find((m) => m.id === space.default_model_id)?.display_name ?? '沿用平台默认';
  const routerModelName =
    space.router_model_id != null
      ? (models.find((m) => m.id === space.router_model_id)?.display_name ??
        `模型 #${space.router_model_id}`)
      : ROUTER_AUTO_MODEL_LABEL;
  const routerThinkingMode: SpaceThinkingMode = space.router_thinking_mode ?? 'disabled';
  const routerThinkingCaps = routerThinkingCapabilities(models, space.router_model_id);
  const resolvedRouterThinkingMode = normalizeThinkingMode(routerThinkingMode, routerThinkingCaps);
  const defaultAccessTier = concreteSpaceTierOf(space.default_access_tier);
  const ambientAccessTier = ambientAccessTierOf(space.ambient_access_tier);
  const defaultApprovalPolicy = concreteSpaceApprovalPolicyOf(space.default_approval_policy);

  const handleRename = async () => {
    const next = await promptDialog({
      title: '重命名协作群',
      defaultValue: space.title,
      placeholder: '输入新的协作群名称',
      confirmText: '保存',
    });
    if (!next || next.trim() === space.title) return;
    try {
      await spaceApi.update(space, { title: next.trim() });
      await Promise.all([cache.refreshMembers(space.id), cache.refreshList()]);
      toast.success('已重命名协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '重命名失败');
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
      toast.error(error instanceof Error ? error.message : '更新群协作背景失败');
    } finally {
      setSavingContext(false);
    }
  };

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

  const handleRouterModelChange = async (nextModelId: number | null) => {
    if ((space.router_model_id ?? null) === nextModelId) return;
    const nextCaps = routerThinkingCapabilities(models, nextModelId);
    const normalizedMode = normalizeThinkingMode(routerThinkingMode, nextCaps);
    const syncMode = nextCaps.supportsReasoning && normalizedMode !== routerThinkingMode;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, {
        router_model_id: nextModelId,
        ...(syncMode ? { router_thinking_mode: normalizedMode } : {}),
      });
      await cache.refreshMembers(space.id);
      toast.success(nextModelId === null ? '路由模型已恢复自动选择' : '已更新路由专用模型');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新路由模型失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleRouterThinkingModeChange = async (nextMode: SpaceThinkingMode) => {
    if (routerThinkingMode === nextMode) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { router_thinking_mode: nextMode });
      await cache.refreshMembers(space.id);
      toast.success(`已将路由模型推理等级设为「${reasoningLabels[nextMode]}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新路由推理等级失败');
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
      toast.success('已更新话题路由指令');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新路由指令失败');
    } finally {
      setSavingRouterPrompt(false);
    }
  };

  const handleDefaultModelChange = async (nextModelId: number | null) => {
    if ((space.default_model_id ?? null) === nextModelId) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { default_model_id: nextModelId });
      await cache.refreshMembers(space.id);
      toast.success(nextModelId === null ? '已恢复沿用平台默认模型' : '已切换默认对话模型');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '切换默认模型失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleApprovalPolicyChange = async (nextPolicy: SpaceDefaultApprovalPolicy) => {
    if (defaultApprovalPolicy === nextPolicy) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { default_approval_policy: nextPolicy });
      await cache.refreshMembers(space.id);
      toast.success(`已将工具审批设为「${SPACE_DEFAULT_APPROVAL_LABELS[nextPolicy]}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新工具审批失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleDefaultAccessTierChange = async (nextTier: SpaceDefaultAccessTier) => {
    if (defaultAccessTier === nextTier) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { default_access_tier: nextTier });
      await cache.refreshMembers(space.id);
      toast.success(`已将群默认权限设为「${SPACE_DEFAULT_TIER_LABELS[nextTier]}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新群默认权限失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleAmbientAccessTierChange = async (nextTier: SpaceAmbientAccessTier) => {
    if (ambientAccessTier === nextTier) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { ambient_access_tier: nextTier });
      await cache.refreshMembers(space.id);
      toast.success(`已将智能感知权限设为「${SPACE_AMBIENT_TIER_LABELS[nextTier]}」`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新智能感知权限失败');
    } finally {
      setUpdatingPolicy(false);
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
        adminsOnly ? '已设为仅群主与管理员可管理自动任务' : '已设为全体群成员可管理自动任务',
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '修改自动任务权限失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleToggleArchive = async () => {
    setUpdatingPolicy(true);
    try {
      await spaceApi.update(space, { archived: !space.archived });
      await Promise.all([cache.refreshMembers(space.id), cache.refreshList()]);
      toast.success(space.archived ? '已取消归档' : '已归档协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  const handleDeleteSpace = async () => {
    const ok = await confirmDialog({
      title: `解散「${space.title}」？`,
      description: '解散后所有成员将失去访问权限，且操作不可撤销。',
      confirmText: '解散',
      destructive: true,
    });
    if (!ok) return;
    setUpdatingPolicy(true);
    try {
      await spaceApi.delete(space);
      await cache.refreshList();
      toast.success('已解散协作群');
      onDeleted();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '解散失败');
    } finally {
      setUpdatingPolicy(false);
    }
  };

  return (
    <div className="flex flex-col bg-background">
      <div className="divide-y divide-[var(--nw-border-subtle)] px-4">
        <div className="flex min-h-12 items-center justify-between gap-3 py-2.5">
          <span className="shrink-0 text-xs font-medium text-muted-foreground">群名称</span>
          <div className="flex min-w-0 items-center justify-end gap-1.5">
            <span className="truncate text-ui font-medium text-foreground" title={space.title}>
              {space.title}
            </span>
            {canManage && !space.archived && (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="重命名协作群"
                onClick={() => void handleRename()}
                className="size-6 shrink-0 text-muted-foreground hover:text-foreground"
              >
                <Pencil className="size-3.5" />
              </Button>
            )}
          </div>
        </div>

        <div className="flex flex-col gap-1.5 py-3">
          <div className="flex items-center justify-between gap-2">
            <span className="text-xs font-medium text-muted-foreground">群协作背景</span>
            {canManage && !editingContext && (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => {
                  setContextDraft(space.context_prompt);
                  setEditingContext(true);
                }}
                className="h-6 px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
              >
                编辑
              </Button>
            )}
          </div>

          {editingContext ? (
            <div className="flex flex-col gap-2">
              <Textarea
                aria-label="群协作背景"
                value={contextDraft}
                onChange={(e) => setContextDraft(e.target.value)}
                rows={3}
                placeholder="描述本群的业务目标与协作背景…"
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
            <p className="text-xs leading-relaxed text-foreground">
              {space.context_prompt || '暂未设置群协作背景'}
            </p>
          )}
        </div>
      </div>

      <div className="border-t border-[var(--nw-border-subtle)] px-4 pt-3 pb-1">
        <h3 className="text-xs font-medium text-[var(--nw-text-tertiary)]">智能感知与话题路由</h3>
        <div className="mt-1 divide-y divide-[var(--nw-border-subtle)]">
          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <span className="shrink-0 text-ui text-foreground">智能感知模式</span>
            {canManage ? (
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
                  className="h-7 min-w-36 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
                >
                  <SelectValue>{AUTO_RESPOND_LABELS[space.auto_respond_mode]}</SelectValue>
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value="smart_assist">智能感知自动响应</SelectItem>
                  <SelectItem value="mention_only">仅 @ 时响应</SelectItem>
                </SelectContent>
              </Select>
            ) : (
              <span className="text-xs font-medium text-muted-foreground">
                {AUTO_RESPOND_LABELS[space.auto_respond_mode]}
              </span>
            )}
          </div>

          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <div className="flex items-center gap-1">
              <span className="shrink-0 text-ui text-foreground">智能感知权限</span>
              <Tooltip>
                <TooltipTrigger
                  render={
                    <button
                      type="button"
                      aria-label="智能感知权限说明"
                      className="inline-flex cursor-help items-center text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                    />
                  }
                >
                  <CircleHelp className="size-3.5" />
                </TooltipTrigger>
                <TooltipContent className="max-w-xs">
                  智能感知主动介入时的外部连接器与群持久化写操作权限上限（仅收紧、不提权），不影响隔离沙箱运行分析脚本与生成交付物。
                </TooltipContent>
              </Tooltip>
            </div>
            {canManage ? (
              <Select
                value={ambientAccessTier}
                disabled={updatingPolicy}
                onValueChange={(val) =>
                  val && void handleAmbientAccessTierChange(val as SpaceAmbientAccessTier)
                }
              >
                <SelectTrigger
                  size="sm"
                  aria-label="智能感知权限"
                  className="h-7 min-w-36 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
                >
                  <SelectValue>{SPACE_AMBIENT_TIER_LABELS[ambientAccessTier]}</SelectValue>
                </SelectTrigger>
                <SelectContent align="end">
                  {SPACE_AMBIENT_TIER_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            ) : (
              <span className="text-xs font-medium text-muted-foreground">
                {SPACE_AMBIENT_TIER_LABELS[ambientAccessTier]}
              </span>
            )}
          </div>

          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <span className="shrink-0 text-ui text-foreground">路由专用模型</span>
            {canManage ? (
              <RouterModelPicker
                ariaLabel="路由专用轻量模型"
                models={models}
                modelId={space.router_model_id ?? null}
                thinkingMode={routerThinkingMode}
                onModelChange={(nextId) => void handleRouterModelChange(nextId)}
                onThinkingModeChange={(mode) => void handleRouterThinkingModeChange(mode)}
                disabled={updatingPolicy}
                align="end"
                triggerClassName="h-7 max-w-52 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
              />
            ) : (
              <div className="flex min-w-0 items-center justify-end gap-1.5">
                <span className="truncate text-xs font-medium text-foreground">
                  {routerModelName}
                </span>
                {routerThinkingCaps.supportsReasoning && (
                  <Badge
                    variant="outline"
                    className="shrink-0 rounded-md bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground"
                  >
                    {reasoningLabels[resolvedRouterThinkingMode]}
                  </Badge>
                )}
              </div>
            )}
          </div>

          <div className="flex flex-col gap-1.5 py-2.5">
            <div className="flex items-center justify-between gap-2">
              <span className="text-xs font-medium text-muted-foreground">话题路由指令</span>
              {canManage && !editingRouterPrompt && (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => {
                    setRouterPromptDraft(space.router_prompt ?? '');
                    setEditingRouterPrompt(true);
                  }}
                  className="h-6 px-1.5 text-xs font-medium text-[var(--nw-type-accent)]"
                >
                  编辑
                </Button>
              )}
            </div>

            {editingRouterPrompt ? (
              <div className="flex flex-col gap-2">
                <Textarea
                  aria-label="话题路由指令"
                  value={routerPromptDraft}
                  onChange={(e) => setRouterPromptDraft(e.target.value)}
                  placeholder="描述智能感知介入条件与专职员工路由规则（最多 4096 字）"
                  maxLength={4096}
                  rows={3}
                  className="bg-background text-xs"
                />
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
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
      </div>

      <div className="border-t border-[var(--nw-border-subtle)] px-4 pt-3 pb-1">
        <h3 className="text-xs font-medium text-[var(--nw-text-tertiary)]">群治理与权限</h3>
        <div className="mt-1 divide-y divide-[var(--nw-border-subtle)]">
          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <span className="shrink-0 text-ui text-foreground">默认对话模型</span>
            {canManage ? (
              <ModelPicker
                ariaLabel="默认对话模型"
                variant="field"
                side="bottom"
                align="end"
                models={modelOptions}
                modelId={space.default_model_id ?? null}
                autoOption={{
                  label: '沿用平台默认',
                  onSelect: () => void handleDefaultModelChange(null),
                }}
                onModelChange={(id) => void handleDefaultModelChange(id)}
                disabled={updatingPolicy}
                triggerClassName="h-7 max-w-48 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
              />
            ) : (
              <span className="truncate text-xs font-medium text-muted-foreground">
                {defaultModelName}
              </span>
            )}
          </div>

          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <div className="flex items-center gap-1">
              <span className="shrink-0 text-ui text-foreground">群默认权限</span>
              <Tooltip>
                <TooltipTrigger
                  render={
                    <button
                      type="button"
                      aria-label="群默认权限说明"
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
            {canManage ? (
              <Select
                value={defaultAccessTier}
                disabled={updatingPolicy}
                onValueChange={(val) =>
                  val && void handleDefaultAccessTierChange(val as SpaceDefaultAccessTier)
                }
              >
                <SelectTrigger
                  size="sm"
                  aria-label="群默认权限"
                  className="h-7 min-w-28 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
                >
                  <SelectValue>{SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}</SelectValue>
                </SelectTrigger>
                <SelectContent align="end">
                  {SPACE_DEFAULT_TIER_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            ) : (
              <span className="text-xs font-medium text-muted-foreground">
                {SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}
              </span>
            )}
          </div>

          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <div className="flex items-center gap-1">
              <span className="shrink-0 text-ui text-foreground">工具审批</span>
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
            {canManage ? (
              <Select
                value={defaultApprovalPolicy}
                disabled={updatingPolicy}
                onValueChange={(val) =>
                  val && void handleApprovalPolicyChange(val as SpaceDefaultApprovalPolicy)
                }
              >
                <SelectTrigger
                  size="sm"
                  aria-label="工具审批"
                  className="h-7 min-w-36 border-transparent bg-transparent px-1.5 text-xs font-medium shadow-none hover:bg-muted"
                >
                  <SelectValue>{SPACE_DEFAULT_APPROVAL_LABELS[defaultApprovalPolicy]}</SelectValue>
                </SelectTrigger>
                <SelectContent align="end">
                  {SPACE_DEFAULT_APPROVAL_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            ) : (
              <span className="text-xs font-medium text-muted-foreground">
                {SPACE_DEFAULT_APPROVAL_LABELS[defaultApprovalPolicy]}
              </span>
            )}
          </div>

          <div className="flex min-h-11 items-center justify-between gap-3 py-2">
            <span className="text-ui text-foreground">仅管理员可管理自动任务</span>
            {canManage ? (
              <Switch
                aria-label="仅群主与管理员可管理群自动任务"
                checked={space.automation_manage_policy === 'admins_only'}
                disabled={updatingPolicy}
                onCheckedChange={(checked) => void handleAutomationPolicyToggle(checked)}
              />
            ) : (
              <span className="text-xs text-muted-foreground">
                {space.automation_manage_policy === 'admins_only' ? '仅群主与管理员' : '全体群成员'}
              </span>
            )}
          </div>

          <div className="flex min-h-10 items-center justify-between gap-3 py-2">
            <span className="text-ui text-foreground">新成员可见历史</span>
            <span className="text-xs text-muted-foreground">消息、话题与文件</span>
          </div>

          <div className="flex min-h-10 items-center justify-between gap-3 py-2">
            <span className="text-ui text-foreground">自动任务结果播报</span>
            <span className="text-xs text-muted-foreground">全状态播报至群聊</span>
          </div>

          <p className="flex items-start gap-1.5 py-2.5 text-xs leading-relaxed text-muted-foreground">
            <Info className="mt-0.5 size-3.5 shrink-0" />
            <span>{SPACE_ACCESS_TIER_SHORT_NOTE}</span>
          </p>
        </div>
      </div>

      {canManage && (
        <div className="divide-y divide-[var(--nw-border-subtle)] border-t border-[var(--nw-border-subtle)]">
          <button
            type="button"
            disabled={updatingPolicy}
            onClick={() => void handleToggleArchive()}
            className="flex h-11 w-full cursor-pointer items-center justify-center gap-1.5 text-ui font-medium text-muted-foreground transition-colors hover:bg-muted/60 hover:text-foreground disabled:opacity-50"
          >
            <Archive className="size-3.5" />
            <span>{space.archived ? '取消归档协作群' : '归档协作群'}</span>
          </button>

          {isOwner && (
            <button
              type="button"
              disabled={updatingPolicy}
              onClick={() => void handleDeleteSpace()}
              className="flex h-11 w-full cursor-pointer items-center justify-center gap-1.5 text-ui font-medium text-[var(--nw-error)] transition-colors hover:bg-[var(--nw-error-bg)] disabled:opacity-50"
            >
              <Trash2 className="size-3.5" />
              <span>解散协作群</span>
            </button>
          )}
        </div>
      )}
    </div>
  );
}
