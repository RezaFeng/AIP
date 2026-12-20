import { zodResolver } from '@hookform/resolvers/zod';
import { RotateCcw } from 'lucide-react';
import { useCallback, useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { z } from 'zod';
import type { AssetOwnerScope } from '@/api/governance';
import type { Capability, ModelKind, ModelParams, StandardModel } from '@/api/models';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { cn } from '@/lib/utils';
import {
  capabilityLabels,
  capabilityOrder,
  modelKindLabels,
  modelOwnerScopeLabels,
} from './labels';
import { StandardModelCombobox } from './StandardModelCombobox';

interface Props {
  /** 供外部按钮通过 form 属性提交。 */
  id: string;
  externalId: string;
  value: ModelParams;
  /** 模型默认支持的能力列表（编辑态传入；导入态可省略）。 */
  nativeCapabilities?: Capability[];
  effectiveContextWindow?: number | null;
  probedContextWindow?: number | null;
  /** 编辑态按后端契约只读展示归属范围。 */
  ownerScope?: AssetOwnerScope;
  disabled?: boolean;
  onSubmit: (value: ModelParams) => void;
}

const kindValues = Object.keys(modelKindLabels) as [ModelKind, ...ModelKind[]];

const nullablePositiveInt = z
  .number({ error: '请输入正整数' })
  .int('请输入正整数')
  .min(1, '请输入大于 0 的整数')
  .nullable();

const modelParamsSchema = z.object({
  display_name: z.string().trim().min(1, '请输入显示名称').max(128, '显示名称不超过 128 个字符'),
  model_kind: z.enum(kindValues),
  capability_overrides: z.record(z.string(), z.boolean()),
  context_window: nullablePositiveInt,
  standard_model: z.string().trim().max(128).nullable(),
  max_output_tokens: nullablePositiveInt,
});

export function ModelParamsForm(props: Props) {
  return <ModelParamsFormInner key={props.externalId} {...props} />;
}

function ModelParamsFormInner({
  id,
  externalId,
  value,
  nativeCapabilities,
  effectiveContextWindow,
  probedContextWindow,
  ownerScope,
  disabled = false,
  onSubmit,
}: Props) {
  const form = useForm<ModelParams>({
    resolver: zodResolver(modelParamsSchema),
    defaultValues: {
      display_name: value.display_name,
      model_kind: value.model_kind,
      capability_overrides: { ...value.capability_overrides },
      context_window: value.context_window,
      standard_model: value.standard_model,
      max_output_tokens: value.max_output_tokens,
    },
  });
  const [contextInput, setContextInput] = useState(() =>
    value.context_window ? value.context_window.toLocaleString('en-US') : '',
  );
  const [maxOutInput, setMaxOutInput] = useState(() =>
    value.max_output_tokens ? value.max_output_tokens.toLocaleString('en-US') : '',
  );
  const [mappedContextWindow, setMappedContextWindow] = useState<number | null>(null);
  const [currentStandardModel, setCurrentStandardModel] = useState<string | null>(
    value.standard_model,
  );

  const handleResolvedSpec = useCallback((spec: StandardModel | null) => {
    setMappedContextWindow(spec?.context_window ?? null);
  }, []);

  const contextPlaceholder =
    currentStandardModel && mappedContextWindow
      ? `留空继承 ${mappedContextWindow.toLocaleString('en-US')}`
      : !currentStandardModel && probedContextWindow
        ? `上游探测：${probedContextWindow.toLocaleString('en-US')}`
        : !value.standard_model && !currentStandardModel && effectiveContextWindow
          ? `留空自动识别：${effectiveContextWindow.toLocaleString('en-US')}`
          : '如：128,000';

  const {
    formState: { errors },
  } = form;

  return (
    <form
      id={id}
      onSubmit={form.handleSubmit(onSubmit)}
      className="grid grid-cols-1 gap-4 md:grid-cols-2"
    >
      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-external-id`}>模型 ID</Label>
        <Input id={`${id}-external-id`} value={externalId} disabled className="font-mono" />
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-display-name`}>显示名称</Label>
        <Input
          id={`${id}-display-name`}
          maxLength={128}
          disabled={disabled}
          aria-invalid={Boolean(errors.display_name)}
          {...form.register('display_name')}
        />
        {errors.display_name && (
          <p className="text-xs text-destructive">{errors.display_name.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-model-kind`}>模型类型</Label>
        <Controller
          control={form.control}
          name="model_kind"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value}
              items={kindValues.map((k) => ({ value: k, label: modelKindLabels[k] }))}
              onValueChange={(v) => v && field.onChange(v as ModelKind)}
            >
              <SelectTrigger id={`${id}-model-kind`} className="w-full">
                <SelectValue placeholder="选择模型类型" />
              </SelectTrigger>
              <SelectContent>
                {kindValues.map((k) => (
                  <SelectItem key={k} value={k}>
                    {modelKindLabels[k]}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
      </div>

      {ownerScope && (
        <div className="flex flex-col gap-2">
          <Label htmlFor={`${id}-owner-scope`}>归属范围</Label>
          <Input
            id={`${id}-owner-scope`}
            value={modelOwnerScopeLabels[ownerScope] ?? ownerScope}
            disabled
          />
        </div>
      )}

      <div className={cn('flex flex-col gap-2', ownerScope && 'md:col-span-2')}>
        <FieldHint
          htmlFor={`${id}-standard-model`}
          label="标准模型映射"
          hint="将自定义模型 ID 映射到标准模型目录，留空上下文窗口时自动继承其长度。"
        />
        <Controller
          control={form.control}
          name="standard_model"
          render={({ field }) => (
            <StandardModelCombobox
              id={`${id}-standard-model`}
              value={field.value}
              disabled={disabled}
              invalid={Boolean(errors.standard_model)}
              onResolvedSpec={handleResolvedSpec}
              onChange={(canonicalId, selected) => {
                field.onChange(canonicalId);
                setCurrentStandardModel(canonicalId);
                setMappedContextWindow(selected?.context_window ?? null);
              }}
            />
          )}
        />
        {errors.standard_model && (
          <p className="text-xs text-destructive">{errors.standard_model.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor={`${id}-context-window`}
          label="上下文窗口（Token）"
          hint="优先使用手动填写值；留空时依次按标准模型映射、上游探测或模型 ID 自动识别。"
        />
        <Controller
          control={form.control}
          name="context_window"
          render={({ field }) => (
            <Input
              id={`${id}-context-window`}
              inputMode="numeric"
              disabled={disabled}
              value={contextInput}
              placeholder={contextPlaceholder}
              aria-invalid={Boolean(errors.context_window)}
              onChange={(e) => {
                const raw = e.target.value;
                setContextInput(raw);
                const stripped = raw.replaceAll(',', '').trim();
                if (!stripped) {
                  field.onChange(null);
                  return;
                }
                field.onChange(/^\d+$/.test(stripped) ? Number(stripped) : Number.NaN);
              }}
              onBlur={() => {
                field.onBlur();
                const stripped = contextInput.replaceAll(',', '').trim();
                if (/^\d+$/.test(stripped) && Number(stripped) >= 1) {
                  setContextInput(Number(stripped).toLocaleString('en-US'));
                }
              }}
            />
          )}
        />
        {errors.context_window && (
          <p className="text-xs text-destructive">{errors.context_window.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-max-output`}>最大输出（Token，可选）</Label>
        <Controller
          control={form.control}
          name="max_output_tokens"
          render={({ field }) => (
            <Input
              id={`${id}-max-output`}
              inputMode="numeric"
              disabled={disabled}
              value={maxOutInput}
              placeholder="如：16,384"
              aria-invalid={Boolean(errors.max_output_tokens)}
              onChange={(e) => {
                const raw = e.target.value;
                setMaxOutInput(raw);
                const stripped = raw.replaceAll(',', '').trim();
                if (!stripped) {
                  field.onChange(null);
                  return;
                }
                field.onChange(/^\d+$/.test(stripped) ? Number(stripped) : Number.NaN);
              }}
              onBlur={() => {
                field.onBlur();
                const stripped = maxOutInput.replaceAll(',', '').trim();
                if (/^\d+$/.test(stripped) && Number(stripped) >= 1) {
                  setMaxOutInput(Number(stripped).toLocaleString('en-US'));
                }
              }}
            />
          )}
        />
        {errors.max_output_tokens && (
          <p className="text-xs text-destructive">{errors.max_output_tokens.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2 md:col-span-2">
        <Controller
          control={form.control}
          name="capability_overrides"
          render={({ field }) => (
            <CapabilityPicker
              nativeCapabilities={nativeCapabilities}
              overrides={field.value}
              disabled={disabled}
              onChange={field.onChange}
            />
          )}
        />
      </div>
    </form>
  );
}

interface PickerProps {
  nativeCapabilities?: Capability[];
  overrides?: Record<string, boolean>;
  disabled?: boolean;
  onChange?: (value: Record<string, boolean>) => void;
}

export function CapabilityPicker({
  nativeCapabilities,
  overrides = {},
  disabled = false,
  onChange,
}: PickerProps) {
  const hasNativeInfo = nativeCapabilities !== undefined;
  const nativeSet = new Set(nativeCapabilities ?? []);
  const hasOverrides = Object.keys(overrides).length > 0;

  const handleSwitch = (capability: Capability, checked: boolean) => {
    if (disabled || !onChange) return;
    const next = { ...overrides };
    if (hasNativeInfo && checked === nativeSet.has(capability)) {
      delete next[capability];
    } else {
      next[capability] = checked;
    }
    onChange(next);
  };

  const handleResetOne = (capability: Capability) => {
    if (disabled || !onChange) return;
    const next = { ...overrides };
    delete next[capability];
    onChange(next);
  };

  const handleResetAll = () => {
    if (disabled || !onChange) return;
    onChange({});
  };

  return (
    <div className="flex flex-col gap-2.5">
      <div className="flex items-center justify-between gap-2">
        <Label>模型能力</Label>
        {!disabled && hasOverrides && (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={handleResetAll}
            className="h-6 px-2 text-xs text-muted-foreground hover:text-foreground"
          >
            <RotateCcw className="size-3" />
            恢复默认
          </Button>
        )}
      </div>

      <ul className="flex flex-col gap-2">
        {capabilityOrder.map((capability) => {
          const override = overrides[capability];
          const isNative = nativeSet.has(capability);
          const effectiveEnabled = override !== undefined ? override : isNative;
          const isOverridden = override !== undefined;

          const statusText = hasNativeInfo
            ? isNative
              ? '默认支持'
              : '默认不支持'
            : '默认自动识别';

          return (
            <li
              key={capability}
              className={cn(
                'flex items-center justify-between gap-3 rounded-lg border px-4 py-2.5 transition-colors',
                isOverridden
                  ? override
                    ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]'
                    : 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]'
                  : 'border-border bg-card',
              )}
            >
              <div className="flex min-w-0 flex-wrap items-center gap-2">
                <span className="text-sm font-medium text-foreground">
                  {capabilityLabels[capability]}
                </span>
                {isOverridden ? (
                  <Badge
                    variant="outline"
                    className={cn(
                      'rounded-full bg-background font-normal',
                      override
                        ? 'border-[var(--nw-primary-border)] text-[var(--nw-type-accent)]'
                        : 'border-[var(--nw-warning-border)] text-[var(--nw-warning-strong)]',
                    )}
                  >
                    {override ? '已手动开启' : '已手动关闭'}
                  </Badge>
                ) : (
                  <span className="text-xs text-muted-foreground">{statusText}</span>
                )}
              </div>

              <div className="flex shrink-0 items-center gap-2">
                {!disabled && isOverridden && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    aria-label={`恢复${capabilityLabels[capability]}默认设置`}
                    onClick={() => handleResetOne(capability)}
                    className="h-6 px-1.5 text-xs text-muted-foreground hover:text-foreground"
                  >
                    <RotateCcw className="size-3" />
                    恢复
                  </Button>
                )}
                <Switch
                  checked={effectiveEnabled}
                  disabled={disabled}
                  onCheckedChange={(checked) => handleSwitch(capability, checked)}
                  aria-label={capabilityLabels[capability]}
                />
              </div>
            </li>
          );
        })}
      </ul>
    </div>
  );
}
