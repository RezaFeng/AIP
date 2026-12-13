import { Controller, useFormContext } from 'react-hook-form';
import type { AvailableModel } from '@/api/agents';
import { MultiSelect, type MultiSelectGroup } from '@/components/MultiSelect';
import { Badge } from '@/components/ui/badge';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { FieldHint, visibilityOptions } from '../ExtensionsLayout';
import type { AgentValues, ConnectorOption } from './agent';
import type { Selectable } from './queries';

/** 基础信息：名称、介绍、岗位职责、默认模型、启用与可见范围。 */
export function BasicFields({
  models,
  editing,
  isSystemDefault = false,
  disabled = false,
}: {
  models: AvailableModel[];
  editing: boolean;
  isSystemDefault?: boolean;
  disabled?: boolean;
}) {
  const {
    control,
    register,
    formState: { errors },
  } = useFormContext<AgentValues>();

  return (
    <div className="flex flex-col gap-4">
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
        <FieldHint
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
              value={
                field.value == null
                  ? isSystemDefault
                    ? 'platform_default'
                    : null
                  : String(field.value)
              }
              items={[
                ...(isSystemDefault
                  ? [{ value: 'platform_default', label: '跟随平台默认模型' }]
                  : []),
                ...models.map((m) => ({
                  value: String(m.id),
                  label: `${m.display_name}${m.notice ? `（${m.notice}）` : ''}`,
                })),
              ]}
              onValueChange={(value) => {
                if (value === 'platform_default') field.onChange(null);
                else if (value) field.onChange(Number(value));
              }}
            >
              <SelectTrigger
                id="agent-default-model"
                className="w-full"
                aria-invalid={Boolean(errors.default_model_id)}
              >
                <SelectValue placeholder="选择模型" />
              </SelectTrigger>
              <SelectContent>
                {isSystemDefault && (
                  <SelectItem value="platform_default">跟随平台默认模型</SelectItem>
                )}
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

      {editing && (
        <div className="flex flex-col gap-2">
          <FieldHint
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

      {/* 与技能、连接器一致的可见范围与单位授权；后端的智能体暂不支持公开，先只读占位 */}
      <div className="flex flex-col gap-2">
        <FieldHint pending label="可见范围" />
        <RadioGroup value="private" disabled className="flex flex-wrap gap-4 pt-1">
          {visibilityOptions.map((option) => (
            <Label key={option.value} className="font-normal text-muted-foreground">
              <RadioGroupItem value={option.value} />
              <span>{option.label}</span>
            </Label>
          ))}
        </RadioGroup>
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint pending label="单位授权" />
        <MultiSelect
          value={[]}
          onChange={() => {}}
          disabled
          placeholder="公开后可限定可使用的单位"
        />
      </div>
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
  const { mySkills, sharedSkills, connectors } = selectable;
  const toolCount = (id: number) => connectors.find((c) => c.id === id)?.tools.length ?? 0;

  const skillGroups = byOwner(
    '我的技能',
    mySkills.map((s) => ({ value: s.id, label: s.name, description: s.description })),
    sharedSkills.map((s) => ({ value: s.id, label: s.name, description: s.description })),
  );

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
  ].filter((g) => g.options.length > 0);

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-2">
        <FieldHint label="技能" hint="保存时使用所选技能的最新版本。" />
        <Controller
          control={control}
          name="skill_ids"
          render={({ field }) => (
            <MultiSelect<number>
              value={field.value ?? []}
              onChange={field.onChange}
              groups={skillGroups}
              disabled={disabled}
              invalid={Boolean(errors.skill_ids)}
              placeholder={mySkills.length + sharedSkills.length ? '选择技能' : '还没有可用的技能'}
              searchPlaceholder="搜索技能名称或描述…"
              emptyText="没有匹配的技能"
            />
          )}
        />
        {errors.skill_ids && <p className="text-xs text-destructive">{errors.skill_ids.message}</p>}
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint label="连接器" hint="AI员工可以调用所选连接器中的全部已同步工具。" />
        <Controller
          control={control}
          name="connector_ids"
          render={({ field }) => (
            <MultiSelect<number>
              value={field.value ?? []}
              onChange={field.onChange}
              groups={connectorGroups}
              disabled={disabled}
              placeholder={connectors.length ? '选择连接器' : '还没有可用的连接器'}
              searchPlaceholder="搜索连接器名称…"
              emptyText="没有匹配的连接器"
            />
          )}
        />
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint pending label="知识库" />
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
