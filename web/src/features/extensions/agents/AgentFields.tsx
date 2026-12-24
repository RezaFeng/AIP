import { Fragment } from 'react';
import { Controller, useFormContext } from 'react-hook-form';
import type { AgentConnection, AvailableModel, ThinkingMode } from '@/api/agents';
import { skillDisplayName, type ApprovalMode } from '@/api/extensions';
import type { AssetOwnerScope } from '@/api/governance';
import { FieldLabel } from '@/components/FieldLabel';
import {
  MultiSelect,
  type MultiSelectGroup,
  type MultiSelectOption,
} from '@/components/MultiSelect';
import { Badge } from '@/components/ui/badge';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectSeparator,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { THINKING_MODES, thinkingModeLabels } from '@/utils/thinkingMode';
import {
  AGENT_APPROVAL_MODE_LABELS,
  APPROVAL_MODE_LABELS,
  approvalModeOf,
  resolveBindingApprovalMode,
} from '../connectors/connector';
import type { AgentValues, ConnectorOption } from './agent';
import type { Selectable } from './queries';

const FOLLOW_CONVERSATION = 'follow_conversation';

/** 基础信息：名称、介绍、岗位职责、默认模型、启用与归属层级。 */
export function BasicFields({
  models,
  editing,
  isSystemDefault = false,
  isPlatformAdmin = false,
  disabled = false,
}: {
  models: AvailableModel[];
  editing: boolean;
  isSystemDefault?: boolean;
  isPlatformAdmin?: boolean;
  disabled?: boolean;
}) {
  const {
    control,
    register,
    formState: { errors },
  } = useFormContext<AgentValues>();
  const followLabel = isSystemDefault ? '跟随平台默认模型' : '跟随对话模型';

  return (
    <div className="flex flex-col gap-4">
      {!editing && isPlatformAdmin && (
        <div className="flex flex-col gap-2">
          <Label>归属层级</Label>
          <Controller
            control={control}
            name="scope"
            render={({ field }) => (
              <RadioGroup
                disabled={disabled}
                value={field.value ?? 'tenant'}
                onValueChange={(v) => field.onChange(v as AssetOwnerScope)}
                className="flex flex-wrap gap-4 pt-1"
              >
                <Label htmlFor="agent-scope-tenant" className="cursor-pointer font-normal">
                  <RadioGroupItem id="agent-scope-tenant" value="tenant" />
                  <span>当前单位</span>
                </Label>
                <Label htmlFor="agent-scope-platform" className="cursor-pointer font-normal">
                  <RadioGroupItem id="agent-scope-platform" value="platform" />
                  <span>平台级共享</span>
                </Label>
              </RadioGroup>
            )}
          />
        </div>
      )}
      <div className="flex flex-col gap-2">
        <Label htmlFor="agent-name">名称</Label>
        <Input
          id="agent-name"
          maxLength={128}
          disabled={disabled}
          placeholder="如：线路故障分析员"
          aria-invalid={Boolean(errors.name)}
          {...register('name')}
        />
        {errors.name && <p className="text-xs text-destructive">{errors.name.message}</p>}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="agent-description">介绍</Label>
        <Textarea
          id="agent-description"
          rows={2}
          maxLength={1024}
          disabled={disabled}
          placeholder="一句话说明它能帮用户做什么，显示在卡片和对话开场"
          aria-invalid={Boolean(errors.description)}
          {...register('description')}
        />
        {errors.description && (
          <p className="text-xs text-destructive">{errors.description.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <FieldLabel
          htmlFor="agent-system-prompt"
          label="岗位职责"
          hint="AI员工每次回答都会遵循这里的要求。"
        />
        <Textarea
          id="agent-system-prompt"
          rows={6}
          maxLength={32768}
          disabled={disabled}
          placeholder="描述它的岗位、工作方式、回答要求和需要遵守的规程"
          aria-invalid={Boolean(errors.system_prompt)}
          {...register('system_prompt')}
        />
        {errors.system_prompt && (
          <p className="text-xs text-destructive">{errors.system_prompt.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="agent-welcome">欢迎语</Label>
        <Textarea
          id="agent-welcome"
          rows={2}
          maxLength={2048}
          disabled={disabled}
          placeholder="新对话开始时显示，留空则显示介绍"
          aria-invalid={Boolean(errors.welcome_message)}
          {...register('welcome_message')}
        />
        {errors.welcome_message && (
          <p className="text-xs text-destructive">{errors.welcome_message.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="agent-default-model">默认模型</Label>
        <Controller
          control={control}
          name="default_model_id"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value == null ? FOLLOW_CONVERSATION : String(field.value)}
              items={[
                { value: FOLLOW_CONVERSATION, label: followLabel },
                ...models.map((m) => ({
                  value: String(m.id),
                  label: `${m.display_name}${m.notice ? `（${m.notice}）` : ''}`,
                })),
              ]}
              onValueChange={(value) => {
                if (value === FOLLOW_CONVERSATION) field.onChange(null);
                else if (value) field.onChange(Number(value));
              }}
            >
              <SelectTrigger
                id="agent-default-model"
                className="w-full"
                aria-invalid={Boolean(errors.default_model_id)}
              >
                <SelectValue placeholder={followLabel} />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={FOLLOW_CONVERSATION}>{followLabel}</SelectItem>
                {models.map((m) => (
                  <SelectItem
                    key={m.id}
                    value={String(m.id)}
                    disabled={m.selectable === false}
                    title={m.notice ?? undefined}
                  >
                    {m.display_name}
                    {m.notice ? `（${m.notice}）` : ''}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
        {errors.default_model_id && (
          <p className="text-xs text-destructive">{errors.default_model_id.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <FieldLabel
          htmlFor="agent-thinking-mode"
          label="思考模式"
          hint="调用推理模型时的默认思考开关与推理强度；若所选模型不支持推理或强度调节，将自动兼容处理。"
        />
        <Controller
          control={control}
          name="thinking_mode"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value}
              items={THINKING_MODES.map((mode) => ({
                value: mode,
                label: thinkingModeLabels[mode],
              }))}
              onValueChange={(value) => {
                if (value) field.onChange(value as ThinkingMode);
              }}
            >
              <SelectTrigger
                id="agent-thinking-mode"
                className="w-full"
                aria-invalid={Boolean(errors.thinking_mode)}
              >
                <SelectValue placeholder="选择思考模式" />
              </SelectTrigger>
              <SelectContent>
                {THINKING_MODES.map((mode, index) => (
                  <Fragment key={mode}>
                    {index === 3 && <SelectSeparator />}
                    <SelectItem value={mode}>{thinkingModeLabels[mode]}</SelectItem>
                  </Fragment>
                ))}
              </SelectContent>
            </Select>
          )}
        />
        {errors.thinking_mode && (
          <p className="text-xs text-destructive">{errors.thinking_mode.message}</p>
        )}
      </div>

      {editing && (
        <div className="flex flex-col gap-2">
          <FieldLabel
            htmlFor="agent-enabled"
            label="启用"
            hint={
              isSystemDefault
                ? '系统默认主控助手始终保持启用，不可停用。'
                : '停用后不能再与它对话。'
            }
          />
          <Controller
            control={control}
            name="enabled"
            render={({ field }) => (
              <div>
                <Switch
                  id="agent-enabled"
                  disabled={disabled || isSystemDefault}
                  checked={field.value}
                  onCheckedChange={field.onChange}
                />
              </div>
            )}
          />
        </div>
      )}
    </div>
  );
}

interface SkillSelectFieldProps {
  selectable: Pick<Selectable, 'mySkills' | 'sharedSkills'>;
  value: number[];
  onChange: (next: number[]) => void;
  disabled?: boolean;
  invalid?: boolean;
  error?: string;
  label?: string;
  hint?: string;
  extraOptions?: MultiSelectOption<number>[];
  emptyPlaceholder?: string;
  searchPlaceholder?: string;
}

/** 技能多选字段（按我的技能 / 共享资源分组，供 AI员工与群助手配置复用）。 */
export function SkillSelectField({
  selectable,
  value,
  onChange,
  disabled = false,
  invalid = false,
  error,
  label = '技能',
  hint = 'AI员工默认自动跟随所选技能的最新有效版本。',
  extraOptions,
  emptyPlaceholder = '还没有可用的技能',
  searchPlaceholder = '搜索技能名称或描述…',
}: SkillSelectFieldProps) {
  const { mySkills, sharedSkills } = selectable;
  const mapSkillOption = (s: Selectable['mySkills'][number]) => {
    const customId = s.display_name?.trim() && s.display_name.trim() !== s.name ? s.name : '';
    const desc = [customId, s.description].filter(Boolean).join(' · ');
    return { value: s.id, label: skillDisplayName(s), description: desc };
  };
  const skillGroups = byOwner(
    '我的技能',
    mySkills.map(mapSkillOption),
    sharedSkills.map(mapSkillOption),
  );
  if (extraOptions && extraOptions.length > 0) {
    skillGroups.push({ label: '其他已挂载技能', options: extraOptions });
  }
  const hasOptions = mySkills.length + sharedSkills.length + (extraOptions?.length ?? 0) > 0;

  return (
    <div className="flex flex-col gap-2">
      <FieldLabel label={label} hint={hint} />
      <MultiSelect<number>
        value={value}
        onChange={onChange}
        groups={skillGroups}
        disabled={disabled}
        invalid={invalid}
        placeholder={hasOptions ? '选择技能' : emptyPlaceholder}
        searchPlaceholder={searchPlaceholder}
        emptyText="没有匹配的技能"
      />
      {error && <p className="text-xs text-destructive">{error}</p>}
    </div>
  );
}

interface ConnectorSelectFieldProps {
  connectors: ConnectorOption[];
  value: number[];
  onChange: (next: number[]) => void;
  disabled?: boolean;
  invalid?: boolean;
  error?: string;
  label?: string;
  hint?: string;
  extraOptions?: MultiSelectOption<number>[];
  emptyPlaceholder?: string;
  searchPlaceholder?: string;
}

/** 连接器多选字段（按我的连接器 / 公开连接器 / 共享资源分组，供 AI员工与群助手配置复用）。 */
export function ConnectorSelectField({
  connectors,
  value,
  onChange,
  disabled = false,
  invalid = false,
  error,
  label = '连接器',
  hint = 'AI员工可以调用所选连接器中的全部已同步工具。',
  extraOptions,
  emptyPlaceholder = '还没有可用的连接器',
  searchPlaceholder = '搜索连接器名称…',
}: ConnectorSelectFieldProps) {
  const toolCount = (id: number) => connectors.find((c) => c.id === id)?.tools.length ?? 0;

  const connectorGroups: MultiSelectGroup<number>[] = [
    {
      label: '我的连接器',
      options: connectors.filter((c) => !c.shared).map((c) => connectorOption(c, toolCount(c.id))),
    },
    {
      label: '公开连接器',
      options: connectors
        .filter((c) => c.shared && c.visibility === 'public')
        .map((c) => connectorOption(c, toolCount(c.id))),
    },
    {
      label: '共享资源',
      options: connectors
        .filter((c) => c.shared && c.visibility !== 'public')
        .map((c) => connectorOption(c, toolCount(c.id))),
    },
    ...(extraOptions && extraOptions.length > 0
      ? [{ label: '其他已挂载连接器', options: extraOptions }]
      : []),
  ].filter((g) => g.options.length > 0);
  const hasOptions = connectors.length + (extraOptions?.length ?? 0) > 0;

  return (
    <div className="flex flex-col gap-2">
      <FieldLabel label={label} hint={hint} />
      <MultiSelect<number>
        value={value}
        onChange={onChange}
        groups={connectorGroups}
        disabled={disabled}
        invalid={invalid}
        placeholder={hasOptions ? '选择连接器' : emptyPlaceholder}
        searchPlaceholder={searchPlaceholder}
        emptyText="没有匹配的连接器"
      />
      {error && <p className="text-xs text-destructive">{error}</p>}
    </div>
  );
}

const AGENT_APPROVAL_OPTIONS: readonly ApprovalMode[] = [
  'inherit',
  'read_only',
  'controlled_write',
  'auto_approve',
];

interface ConnectorBindingsFieldProps {
  connectors: ConnectorOption[];
  value: AgentConnection[];
  onChange: (next: AgentConnection[]) => void;
  disabled?: boolean;
  label?: string;
  hint?: string;
  extraOptions?: MultiSelectOption<number>[];
  emptyPlaceholder?: string;
  searchPlaceholder?: string;
}

/** 连接器多选与单连接权限档位配置（继承连接器 / 只读 / 人工审批 / 自动审批）。 */
export function ConnectorBindingsField({
  connectors,
  value,
  onChange,
  disabled = false,
  label = '连接器',
  hint = 'AI员工可以调用所选连接器中的全部已同步工具，可按连接器进一步收紧权限档位。',
  extraOptions,
  emptyPlaceholder,
  searchPlaceholder,
}: ConnectorBindingsFieldProps) {
  const byId = new Map(value.map((c) => [c.connection_id, c]));
  const selectedIds = value.map((c) => c.connection_id);

  const handleIdsChange = (nextIds: number[]) => {
    onChange(
      nextIds.map(
        (id) =>
          byId.get(id) ?? {
            connection_id: id,
            selection_mode: 'all',
            allowed_tool_names: [],
            approval_mode: 'inherit',
          },
      ),
    );
  };

  const handleModeChange = (connectionId: number, mode: ApprovalMode) => {
    onChange(
      value.map((item) =>
        item.connection_id === connectionId ? { ...item, approval_mode: mode } : item,
      ),
    );
  };

  return (
    <div className="flex flex-col gap-3">
      <ConnectorSelectField
        connectors={connectors}
        value={selectedIds}
        onChange={handleIdsChange}
        disabled={disabled}
        label={label}
        hint={hint}
        extraOptions={extraOptions}
        emptyPlaceholder={emptyPlaceholder}
        searchPlaceholder={searchPlaceholder}
      />

      {value.length > 0 && (
        <ul className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-2.5">
          {value.map((binding) => {
            const connector = connectors.find((c) => c.id === binding.connection_id);
            const fallbackLabel = extraOptions?.find(
              (o) => o.value === binding.connection_id,
            )?.label;
            const name = connector?.name ?? fallbackLabel ?? `连接器 #${binding.connection_id}`;
            const mode = approvalModeOf(binding.approval_mode);
            const ceiling = connector?.approvalMode;
            const effective = resolveBindingApprovalMode(mode, ceiling);
            const clamped = mode !== 'inherit' && effective !== undefined && effective !== mode;
            const triggerLabel =
              mode === 'inherit' && ceiling
                ? `继承连接器（${APPROVAL_MODE_LABELS[ceiling]}）`
                : AGENT_APPROVAL_MODE_LABELS[mode];

            return (
              <li
                key={binding.connection_id}
                className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border bg-card px-3 py-2"
              >
                <div className="min-w-0 flex-1">
                  <div className="truncate text-xs font-medium text-foreground">{name}</div>
                  <div className="mt-0.5 flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                    {ceiling && <span>连接器上限：{APPROVAL_MODE_LABELS[ceiling]}</span>}
                    {binding.selection_mode === 'selected' && (
                      <span>· 白名单 {(binding.allowed_tool_names ?? []).length} 项</span>
                    )}
                    {clamped && effective && (
                      <span className="text-[var(--nw-warning-strong)]">
                        · 实际：{APPROVAL_MODE_LABELS[effective]}
                      </span>
                    )}
                  </div>
                </div>

                <Select
                  disabled={disabled}
                  value={mode}
                  onValueChange={(next) =>
                    next && handleModeChange(binding.connection_id, next as ApprovalMode)
                  }
                >
                  <SelectTrigger
                    size="sm"
                    aria-label={`${name} 权限档位`}
                    className="h-8 min-w-48 bg-background text-xs"
                  >
                    <SelectValue>{triggerLabel}</SelectValue>
                  </SelectTrigger>
                  <SelectContent align="end" className="w-auto min-w-(--anchor-width)">
                    {AGENT_APPROVAL_OPTIONS.map((opt) => (
                      <SelectItem key={opt} value={opt}>
                        {opt === 'inherit' && ceiling
                          ? `继承连接器（${APPROVAL_MODE_LABELS[ceiling]}）`
                          : AGENT_APPROVAL_MODE_LABELS[opt]}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}

/** 能力：技能，以及以连接器为单位关联的工具；知识库暂未开放。 */
export function CapabilityFields({
  selectable,
  disabled = false,
}: {
  selectable: Selectable;
  disabled?: boolean;
}) {
  const {
    control,
    formState: { errors },
  } = useFormContext<AgentValues>();

  return (
    <div className="flex flex-col gap-4">
      <Controller
        control={control}
        name="skill_ids"
        render={({ field }) => (
          <SkillSelectField
            selectable={selectable}
            value={field.value ?? []}
            onChange={field.onChange}
            disabled={disabled}
            invalid={Boolean(errors.skill_ids)}
            error={errors.skill_ids?.message}
          />
        )}
      />

      <Controller
        control={control}
        name="mcp_connections"
        render={({ field }) => (
          <ConnectorBindingsField
            connectors={selectable.connectors}
            value={field.value ?? []}
            onChange={field.onChange}
            disabled={disabled}
          />
        )}
      />

      <div className="flex flex-col gap-2">
        <FieldLabel pending label="知识库" />
        <MultiSelect value={[]} onChange={() => {}} disabled placeholder="选择知识空间中的知识库" />
      </div>
    </div>
  );
}

/** 选项按归属分组：我的 / 共享资源，空组不显示。 */
const byOwner = <T extends string | number>(
  mineLabel: string,
  mine: MultiSelectGroup<T>['options'],
  shared: MultiSelectGroup<T>['options'],
): MultiSelectGroup<T>[] =>
  [
    { label: mineLabel, options: mine },
    { label: '共享资源', options: shared },
  ].filter((g) => g.options.length > 0);

const connectorOption = (connector: ConnectorOption, tools: number) => ({
  value: connector.id,
  label: connector.name,
  extra: (
    <span className="inline-flex shrink-0 items-center gap-1.5">
      {!connector.shared && connector.visibility === 'public' && (
        <Badge
          variant="outline"
          className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-normal text-[var(--nw-type-accent)]"
        >
          公开
        </Badge>
      )}
      {connector.userBindingMode !== 'none' && (
        <Badge
          variant="outline"
          className="border-border bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground"
        >
          需绑定
        </Badge>
      )}
      <span className="text-xs text-[var(--nw-text-tertiary)]">{tools} 个工具</span>
    </span>
  ),
});
