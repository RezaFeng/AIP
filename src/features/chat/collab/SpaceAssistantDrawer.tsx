import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, Info, Lock, RefreshCw, Sparkles, Terminal, Workflow } from 'lucide-react';
import { useMemo, useState } from 'react';
import { Controller, useForm, useWatch, type FieldErrors } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import type { AgentConnection } from '@/api/agents';
import type { SessionModelOption } from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  spaceApi,
  type Space,
  type SpaceAccessTier,
  type SpaceAssistantConfigOut,
  type SpaceAssistantUpdateIn,
  type SpaceDefaultApprovalPolicy,
} from '@/api/spaces';
import type { MultiSelectOption } from '@/components/MultiSelect';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { ConnectorBindingsField, SkillSelectField } from '@/features/extensions/agents/AgentFields';
import { useSelectable, type Selectable } from '@/features/extensions/agents/queries';
import { approvalModeOf } from '@/features/extensions/connectors/connector';
import { ModelPicker, type ModelOption } from '../ModelPicker';
import { useSessionModels } from '../queries';
import { normalizeThinkingMode, routerThinkingCapabilities } from '../reasoning';
import {
  ACCESS_TIER_OPTIONS,
  SPACE_ACCESS_TIER_BOUNDARY_HINT,
  SPACE_DEFAULT_TIER_LABELS,
  ambientAccessTierOf,
  concreteSpaceTierOf,
  resolveEffectiveSpaceTier,
  spaceAccessTierOf,
} from './accessTier';
import { SPACE_DEFAULT_APPROVAL_LABELS, concreteSpaceApprovalPolicyOf } from './approvalPolicy';
import { useSpaceAssistantConfig, useSpaceCache } from './queries';

const FORM_ID = 'space-assistant-form';
const SPACE_DEFAULT_POLICY_VALUE = '__space_default__';

const APPROVAL_POLICY_LABELS: Record<SpaceDefaultApprovalPolicy, string> = {
  trigger_user: '仅任务发起人或具权限管理员可确认',
  space_admin: '仅群主与管理员可确认',
  agent_owner: '仅 AI员工所有者可确认',
};

const assistantSchema = z.object({
  description: z.string().max(1024, '职责简介最多 1024 个字'),
  system_prompt: z
    .string()
    .trim()
    .min(1, '请输入系统提示词')
    .max(32768, '系统提示词最多 32768 个字'),
  default_model_id: z.number().int().positive().nullable(),
  thinking_mode: z.enum(['auto', 'enabled', 'disabled', 'low', 'medium', 'high']),
  access_tier: z.enum(['inherit', 'read_only', 'controlled_write', 'auto_approve']),
  explicit_approval_policy: z.enum(['trigger_user', 'space_admin', 'agent_owner']).nullable(),
  skill_ids: z.array(z.number()),
  mcp_connections: z.array(
    z.object({
      connection_id: z.number(),
      selection_mode: z.enum(['all', 'selected']),
      allowed_tool_names: z.array(z.string()).optional(),
      approval_mode: z.enum(['inherit', 'read_only', 'controlled_write', 'auto_approve']),
    }),
  ),
});

type AssistantFormValues = z.infer<typeof assistantSchema>;

interface Props {
  space: Space;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** 协作空间内置「群助手」查看与配置抽屉：固定身份与底座能力，可编辑提示词、模型、技能、MCP 与读写审批策略。 */
export function SpaceAssistantDrawer({ space, open, onOpenChange }: Props) {
  const [sessionKey, setSessionKey] = useState(0);

  const handleOpenChange = (next: boolean) => {
    if (next) {
      setSessionKey((prev) => prev + 1);
    }
    onOpenChange(next);
  };

  return (
    <Sheet open={open} onOpenChange={handleOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        <SpaceAssistantDrawerBody
          key={`${space.id}-${sessionKey}`}
          space={space}
          open={open}
          onClose={() => handleOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

function SpaceAssistantDrawerBody({
  space,
  open,
  onClose,
}: {
  space: Space;
  open: boolean;
  onClose: () => void;
}) {
  const cache = useSpaceCache();
  const assistantQuery = useSpaceAssistantConfig(space.id, open);
  const modelsQuery = useSessionModels();
  const selectable = useSelectable();
  const [pending, setPending] = useState(false);
  const [conflictNotice, setConflictNotice] = useState<string | null>(null);
  const [formGeneration, setFormGeneration] = useState(0);

  const config = assistantQuery.data;
  const editable = Boolean(config?.can_edit && !space.archived);
  const ready = Boolean(config && selectable && !modelsQuery.isPending);
  const models = useMemo(() => modelsQuery.data ?? [], [modelsQuery.data]);

  const handleRefreshLatest = async () => {
    setConflictNotice(null);
    const result = await assistantQuery.refetch();
    await cache.refreshMembers(space.id);
    if (result.data) {
      setFormGeneration((prev) => prev + 1);
      toast.success('已刷新最新群助手配置');
    } else if (result.error) {
      toast.error(result.error instanceof Error ? result.error.message : '刷新群助手配置失败');
    }
  };

  const handleSave = async (values: AssistantFormValues, expectedVersion: number) => {
    if (!config || !editable) return;
    setPending(true);
    try {
      const mcpConnections: AgentConnection[] = values.mcp_connections.map((conn) => ({
        connection_id: conn.connection_id,
        selection_mode: conn.selection_mode,
        allowed_tool_names:
          conn.selection_mode === 'selected' ? (conn.allowed_tool_names ?? []) : [],
        approval_mode: approvalModeOf(conn.approval_mode),
      }));
      const payload: SpaceAssistantUpdateIn = {
        description: values.description.trim(),
        system_prompt: values.system_prompt.trim(),
        default_model_id: values.default_model_id,
        thinking_mode: values.thinking_mode,
        access_tier: values.access_tier,
        approval_policy: values.explicit_approval_policy,
        skill_ids: values.skill_ids,
        mcp_connections: mcpConnections,
      };
      const updated = await spaceApi.updateSpaceAssistantConfig(space.id, expectedVersion, payload);
      setConflictNotice(null);
      cache.putAssistantConfig(updated);
      await Promise.all([cache.refreshMembers(space.id), cache.refreshAssistantConfig(space.id)]);
      toast.success(
        config.credential_healthy === false ? '已保存群助手配置并接管授权' : '已保存群助手配置',
      );
      onClose();
    } catch (error) {
      if (error instanceof ApiError && (error.status === 412 || error.code === 'ETAG_MISMATCH')) {
        const message = error.message || '群助手配置版本已变化，请刷新后重试';
        setConflictNotice(message);
        void cache.refreshMembers(space.id);
        toast.error(message);
        return;
      }
      toast.error(error instanceof Error ? error.message : '保存群助手配置失败');
    } finally {
      setPending(false);
    }
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <span className="inline-flex size-7 shrink-0 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]">
            <Sparkles className="size-4" />
          </span>
          <SheetTitle>{config?.name ?? '群助手'}</SheetTitle>
          <Badge
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            内置群助手
          </Badge>
          {config && !editable && (
            <Badge
              variant="outline"
              className="border-border bg-muted font-normal text-muted-foreground"
            >
              只读查看
            </Badge>
          )}
        </div>
        <SheetDescription className="sr-only">
          查看或配置协作空间内置群助手的职责、提示词、模型、技能、连接器与工具权限策略
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        {assistantQuery.isError ? (
          <Alert variant="destructive">
            <AlertTriangle />
            <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-col gap-0.5">
                <AlertTitle>无法加载群助手配置</AlertTitle>
                <AlertDescription className="text-xs">
                  {assistantQuery.error instanceof Error
                    ? assistantQuery.error.message
                    : '请稍后重试'}
                </AlertDescription>
              </div>
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={() => void handleRefreshLatest()}
              >
                <RefreshCw className="size-3" />
                重试
              </Button>
            </div>
          </Alert>
        ) : ready && config && selectable ? (
          <SpaceAssistantForm
            key={`${config.space_id}-${formGeneration}`}
            space={space}
            config={config}
            models={models}
            selectable={selectable}
            editable={editable}
            pending={pending}
            conflictNotice={conflictNotice}
            onRefreshLatest={() => void handleRefreshLatest()}
            onSubmit={handleSave}
          />
        ) : (
          <div className="flex flex-col gap-4">
            <Skeleton className="h-20 w-full rounded-lg" />
            <Skeleton className="h-16 w-full" />
            <Skeleton className="h-32 w-full" />
            <Skeleton className="h-10 w-full" />
            <Skeleton className="h-10 w-full" />
          </div>
        )}
      </div>

      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        {editable ? (
          <>
            <Button type="button" variant="outline" onClick={onClose} disabled={pending}>
              取消
            </Button>
            <Button type="submit" form={FORM_ID} loading={pending} disabled={!ready}>
              {config?.credential_healthy === false ? '保存并接管授权' : '保存'}
            </Button>
          </>
        ) : (
          <Button type="button" variant="outline" onClick={onClose}>
            关闭
          </Button>
        )}
      </SheetFooter>
    </>
  );
}

function SpaceAssistantForm({
  space,
  config,
  models,
  selectable,
  editable,
  pending,
  conflictNotice,
  onRefreshLatest,
  onSubmit,
}: {
  space: Space;
  config: SpaceAssistantConfigOut;
  models: SessionModelOption[];
  selectable: Selectable;
  editable: boolean;
  pending: boolean;
  conflictNotice: string | null;
  onRefreshLatest: () => void;
  onSubmit: (values: AssistantFormValues, expectedVersion: number) => Promise<void>;
}) {
  const [baseVersion] = useState(config.version);
  const rawSkillIds = useMemo(() => config.skill_ids ?? [], [config.skill_ids]);
  const rawConnections = useMemo(() => config.mcp_connections ?? [], [config.mcp_connections]);
  const availableConnectorIds = useMemo(
    () => new Set(selectable.connectors.map((c) => c.id)),
    [selectable.connectors],
  );

  const initialSkillIds = useMemo(
    () => (editable ? rawSkillIds.filter((id) => selectable.skillIds.has(id)) : rawSkillIds),
    [editable, rawSkillIds, selectable.skillIds],
  );
  const initialConnections = useMemo<AgentConnection[]>(() => {
    const mapped = rawConnections.map((c) => ({
      connection_id: c.connection_id,
      selection_mode: c.selection_mode ?? ('all' as const),
      allowed_tool_names: c.selection_mode === 'selected' ? (c.allowed_tool_names ?? []) : [],
      approval_mode: approvalModeOf(c.approval_mode),
    }));
    return editable ? mapped.filter((c) => availableConnectorIds.has(c.connection_id)) : mapped;
  }, [availableConnectorIds, editable, rawConnections]);

  const lostCount = editable
    ? rawSkillIds.length -
      initialSkillIds.length +
      (rawConnections.length - initialConnections.length)
    : 0;

  const extraSkillOptions = useMemo<MultiSelectOption<number>[]>(() => {
    if (editable) return [];
    return rawSkillIds
      .filter((id) => !selectable.skillIds.has(id))
      .map((id) => ({ value: id, label: `管理员授权技能 #${id}` }));
  }, [editable, rawSkillIds, selectable.skillIds]);

  const extraConnectorOptions = useMemo<MultiSelectOption<number>[]>(() => {
    if (editable) return [];
    return rawConnections
      .filter((c) => !availableConnectorIds.has(c.connection_id))
      .map((c) => ({ value: c.connection_id, label: `管理员授权连接器 #${c.connection_id}` }));
  }, [availableConnectorIds, editable, rawConnections]);

  const form = useForm<AssistantFormValues>({
    resolver: zodResolver(assistantSchema),
    defaultValues: {
      description: config.description ?? '',
      system_prompt: config.system_prompt ?? '',
      default_model_id: config.default_model_id ?? null,
      thinking_mode: config.thinking_mode ?? 'auto',
      access_tier: spaceAccessTierOf(config.access_tier),
      explicit_approval_policy:
        config.explicit_approval_policy && config.explicit_approval_policy !== 'inherit'
          ? concreteSpaceApprovalPolicyOf(config.explicit_approval_policy)
          : null,
      skill_ids: initialSkillIds,
      mcp_connections: initialConnections,
    },
  });

  const {
    control,
    register,
    setValue,
    getValues,
    formState: { errors },
  } = form;

  const selectedModelId = useWatch({ control, name: 'default_model_id' });
  const thinkingMode = useWatch({ control, name: 'thinking_mode' });
  const watchedAccessTier = useWatch({ control, name: 'access_tier' });
  const spaceDefaultTier = concreteSpaceTierOf(space.default_access_tier);
  const spaceDefaultPolicy = concreteSpaceApprovalPolicyOf(space.default_approval_policy);
  const ambientTier = ambientAccessTierOf(space.ambient_access_tier);
  const effectiveAccessTier =
    watchedAccessTier === spaceAccessTierOf(config.access_tier) && config.effective_access_tier
      ? concreteSpaceTierOf(config.effective_access_tier)
      : resolveEffectiveSpaceTier(watchedAccessTier, spaceDefaultTier);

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

  const thinkingCapabilities = useMemo(
    () => routerThinkingCapabilities(models, selectedModelId),
    [models, selectedModelId],
  );

  const spaceDefaultModelName =
    models.find((m) => m.id === space.default_model_id)?.display_name ?? '沿用平台默认';

  const handleModelChange = (nextModelId: number | null) => {
    setValue('default_model_id', nextModelId, { shouldDirty: true });
    const nextCaps = routerThinkingCapabilities(models, nextModelId);
    const currentMode = getValues('thinking_mode');
    const normalized = normalizeThinkingMode(currentMode, nextCaps);
    if (normalized !== currentMode) {
      setValue('thinking_mode', normalized, { shouldDirty: true });
    }
  };

  const showError = (fieldErrors: FieldErrors<AssistantFormValues>) => {
    toast.error('请检查填写的内容');
    if (fieldErrors.system_prompt) {
      form.setFocus('system_prompt');
    } else if (fieldErrors.description) {
      form.setFocus('description');
    }
  };

  const disabled = !editable || pending;

  return (
    <form
      id={FORM_ID}
      onSubmit={form.handleSubmit((values) => onSubmit(values, baseVersion), showError)}
      className="flex flex-col gap-5"
    >
      {conflictNotice && (
        <Alert
          variant="destructive"
          className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-foreground"
        >
          <AlertTriangle className="text-[var(--nw-error)]" />
          <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-col gap-0.5">
              <AlertTitle className="line-clamp-none">配置版本冲突（412）</AlertTitle>
              <AlertDescription className="text-xs text-muted-foreground">
                {conflictNotice}
              </AlertDescription>
            </div>
            <Button type="button" size="xs" variant="outline" onClick={onRefreshLatest}>
              <RefreshCw className="size-3" />
              刷新最新配置
            </Button>
          </div>
        </Alert>
      )}

      {config.credential_healthy === false && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <div className="col-start-2 flex flex-col gap-1">
            <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
              {config.credential_notice || '凭据授权已失效或降级，受限私有技能与外部工具已自动跳过'}
            </AlertTitle>
            {editable && (
              <AlertDescription className="text-xs text-[var(--nw-warning-strong)]">
                点击下方「保存并接管授权」即以当前管理员身份接管授权并恢复健康态。
              </AlertDescription>
            )}
          </div>
        </Alert>
      )}

      {lostCount > 0 && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
            {lostCount} 个原挂载的技能或连接器已停用或对当前账号不可用，保存后将自动移除
          </AlertTitle>
        </Alert>
      )}

      <section className="flex flex-col gap-2.5 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <span className="text-xs font-semibold text-foreground">固定身份与内置底座能力</span>
            <Badge
              variant="outline"
              className="h-5 border-border bg-background px-1.5 text-[11px] font-normal text-muted-foreground"
            >
              <Lock className="mr-1 size-2.5" />
              名称固定「{config.name}」
            </Badge>
          </div>
          <span className="text-[11px] text-muted-foreground">
            {config.delegated_by_name
              ? `授权管理员：${config.delegated_by_name}`
              : '未绑定个人凭据授权'}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <Badge
            variant="outline"
            className="gap-1 border-[var(--nw-primary-border)] bg-background px-2 py-0.5 text-xs font-normal text-[var(--nw-type-accent)]"
          >
            <Terminal className="size-3" />
            代码沙箱
          </Badge>
          <Badge
            variant="outline"
            className="gap-1 border-[var(--nw-primary-border)] bg-background px-2 py-0.5 text-xs font-normal text-[var(--nw-type-accent)]"
          >
            <Workflow className="size-3" />
            群任务编排底座
          </Badge>
          <span className="text-xs text-muted-foreground">常驻启用 · 不可关闭</span>
        </div>
      </section>

      <div className="flex flex-col gap-2">
        <Label htmlFor="space-assistant-description">职责简介</Label>
        <Textarea
          id="space-assistant-description"
          rows={2}
          maxLength={1024}
          disabled={disabled}
          placeholder="一句话说明群助手在当前协作群中的职责分工"
          aria-invalid={Boolean(errors.description)}
          aria-describedby={errors.description ? 'space-assistant-description-error' : undefined}
          {...register('description')}
        />
        {errors.description && (
          <p
            id="space-assistant-description-error"
            role="alert"
            className="text-xs text-destructive"
          >
            {errors.description.message}
          </p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor="space-assistant-system-prompt"
          label="系统提示词"
          hint="群助手回复、群文件处理与多话题编排均遵循此处设定。"
        />
        <Textarea
          id="space-assistant-system-prompt"
          rows={6}
          maxLength={32768}
          disabled={disabled}
          required
          placeholder="描述群助手在当前协作群的行为规范、优先流程与输出要求"
          aria-invalid={Boolean(errors.system_prompt)}
          aria-describedby={
            errors.system_prompt ? 'space-assistant-system-prompt-error' : undefined
          }
          {...register('system_prompt')}
        />
        {errors.system_prompt && (
          <p
            id="space-assistant-system-prompt-error"
            role="alert"
            className="text-xs text-destructive"
          >
            {errors.system_prompt.message}
          </p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor="space-assistant-model"
          label="专用模型与思考强度"
          hint={`可选「跟随空间默认模型」（当前：${spaceDefaultModelName}），或指定专用对话模型与推理等级。`}
        />
        <Controller
          control={control}
          name="default_model_id"
          render={({ field }) => (
            <ModelPicker
              id="space-assistant-model"
              ariaLabel="群助手专用模型与思考强度"
              variant="field"
              side="bottom"
              align="start"
              models={modelOptions}
              modelId={field.value}
              fallbackLabel={field.value != null ? `模型 #${field.value}` : undefined}
              autoOption={{
                label: '跟随空间默认模型',
                onSelect: () => handleModelChange(null),
              }}
              onModelChange={handleModelChange}
              thinkingMode={thinkingMode}
              onThinkingModeChange={(mode) =>
                setValue('thinking_mode', mode, { shouldDirty: true })
              }
              thinkingCapabilities={thinkingCapabilities}
              disabled={disabled}
              triggerClassName="w-full"
            />
          )}
        />
      </div>

      <Controller
        control={control}
        name="skill_ids"
        render={({ field }) => (
          <SkillSelectField
            selectable={selectable}
            value={field.value}
            onChange={field.onChange}
            disabled={disabled}
            extraOptions={extraSkillOptions}
            emptyPlaceholder={editable ? '还没有可用的技能' : '未挂载技能'}
            searchPlaceholder={editable ? '搜索技能名称或描述…' : ''}
            hint="公开技能全群可直接复用；个人私有技能由保存配置的管理员委托授权。"
          />
        )}
      />

      <Controller
        control={control}
        name="mcp_connections"
        render={({ field }) => (
          <ConnectorBindingsField
            connectors={selectable.connectors}
            value={field.value}
            onChange={field.onChange}
            disabled={disabled}
            label="挂载 MCP 连接"
            extraOptions={extraConnectorOptions}
            emptyPlaceholder={editable ? '还没有可用的 MCP 连接' : '未挂载 MCP 连接'}
            searchPlaceholder={editable ? '搜索 MCP 连接名称…' : ''}
            hint="群助手可在群聊中调用所选 MCP 连接下已授权的工具，并可按连接收紧权限档位。"
          />
        )}
      />

      <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5">
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <div className="flex flex-col gap-2">
            <div className="flex min-h-6 flex-wrap items-center justify-between gap-1.5">
              <FieldHint
                htmlFor="space-assistant-access-tier"
                label="外部连接器与群写权限"
                hint={SPACE_ACCESS_TIER_BOUNDARY_HINT}
              />
              <Badge
                variant="outline"
                className="h-5 border-[var(--nw-primary-border)] bg-background px-1.5 text-[11px] font-normal text-[var(--nw-type-accent)]"
              >
                实际生效：{SPACE_DEFAULT_TIER_LABELS[effectiveAccessTier]}
              </Badge>
            </div>
            <Controller
              control={control}
              name="access_tier"
              render={({ field }) => (
                <Select
                  disabled={disabled}
                  value={field.value}
                  onValueChange={(val) => val && field.onChange(val as SpaceAccessTier)}
                >
                  <SelectTrigger id="space-assistant-access-tier" className="w-full bg-background">
                    <SelectValue>
                      {field.value === 'inherit'
                        ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[spaceDefaultTier]}）`
                        : ACCESS_TIER_OPTIONS.find((opt) => opt.value === field.value)?.label}
                    </SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    {ACCESS_TIER_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.value === 'inherit'
                          ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[spaceDefaultTier]}）`
                          : opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            />
          </div>

          <div className="flex flex-col gap-2">
            <div className="flex min-h-6 items-center">
              <Label htmlFor="space-assistant-approval-policy">写操作审批策略</Label>
            </div>
            <Controller
              control={control}
              name="explicit_approval_policy"
              render={({ field }) => {
                const selectVal = field.value ?? SPACE_DEFAULT_POLICY_VALUE;
                const displayLabel =
                  field.value == null
                    ? `跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[spaceDefaultPolicy]}）`
                    : APPROVAL_POLICY_LABELS[field.value];
                return (
                  <Select
                    disabled={disabled}
                    value={selectVal}
                    onValueChange={(val) => {
                      if (!val) return;
                      field.onChange(
                        val === SPACE_DEFAULT_POLICY_VALUE
                          ? null
                          : (val as SpaceDefaultApprovalPolicy),
                      );
                    }}
                  >
                    <SelectTrigger
                      id="space-assistant-approval-policy"
                      className="w-full bg-background"
                    >
                      <SelectValue>{displayLabel}</SelectValue>
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value={SPACE_DEFAULT_POLICY_VALUE}>
                        跟随群默认（{SPACE_DEFAULT_APPROVAL_LABELS[spaceDefaultPolicy]}）
                      </SelectItem>
                      <SelectItem value="trigger_user">
                        {APPROVAL_POLICY_LABELS.trigger_user}
                      </SelectItem>
                      <SelectItem value="space_admin">
                        {APPROVAL_POLICY_LABELS.space_admin}
                      </SelectItem>
                      <SelectItem value="agent_owner">
                        {APPROVAL_POLICY_LABELS.agent_owner}
                      </SelectItem>
                    </SelectContent>
                  </Select>
                );
              }}
            />
          </div>
        </div>

        <p className="flex items-center gap-1.5 text-xs text-muted-foreground">
          <Info className="size-3.5 shrink-0" />
          <span>
            {ambientTier === 'read_only'
              ? '当前群智能感知权限上限为「只读」，主动响应时仅可执行读工具'
              : ambientTier === 'controlled_write'
                ? '当前群智能感知权限上限为「人工审批」，主动响应时写操作需人工审批'
                : '当前群智能感知权限为「跟随群/成员权限」，主动响应时沿用群助手实际生效档位'}
          </span>
        </p>
      </div>
    </form>
  );
}
