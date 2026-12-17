import { zodResolver } from '@hookform/resolvers/zod';
import { RotateCcw, X } from 'lucide-react';
import { useCallback, useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { z } from 'zod';
import type { Capability, ModelKind, ModelParams, StandardModel } from '@/api/models';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { cn } from '@/lib/utils';
import { capabilityLabels, capabilityOrder, modelKindLabels } from './labels';
import { StandardModelCombobox } from './StandardModelCombobox';

interface Props {
  /** 供外部按钮通过 form 属性提交。 */
  id: string;
  externalId: string;
  value: ModelParams;
  /** Pydantic AI 原生推导能力（编辑态传入；导入态可省略，点击将按 默认→强制开启→强制关闭 循环）。 */
  nativeCapabilities?: Capability[];
  effectiveContextWindow?: number | null;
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
  display_name: z.string().trim().min(1, '请输入模型名称').max(128, '模型名称不超过 128 个字符'),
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
      ? `留空继承 ${mappedContextWindow.toLocaleString('en-US')}（标准映射）`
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
        <Input id={`${id}-external-id`} value={externalId} disabled />
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-display-name`}>模型名称</Label>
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
        <Label htmlFor={`${id}-model-kind`}>模型模态</Label>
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
                <SelectValue placeholder="选择模型模态" />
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

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor={`${id}-standard-model`}
          label="标准模型映射"
          hint="将自定义模型 ID 映射到标准模型目录，留空上下文窗口时自动继承其权威长度。"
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
          hint="优先使用手动填写值；留空时依次按标准模型映射或模型 ID 自动识别。"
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

/**
 * 模型能力差量覆写选择器：
 * 清晰区分「Pydantic AI 原生默认」与「人工覆写（强制开启 / 强制关闭）」，支持单项或全部一键恢复原生。
 */
export function CapabilityPicker({
  nativeCapabilities,
  overrides = {},
  disabled = false,
  onChange,
}: PickerProps) {
  const hasNativeInfo = nativeCapabilities !== undefined;
  const nativeSet = new Set(nativeCapabilities ?? []);
  const overrideCount = Object.keys(overrides).length;

  const handleToggle = (capability: Capability) => {
    if (disabled || !onChange) return;
    const current = overrides[capability];
    const next = { ...overrides };

    if (hasNativeInfo) {
      const isNative = nativeSet.has(capability);
      if (current === undefined) {
        // 原生支持 → 强制关闭；原生不支持 → 强制开启
        next[capability] = !isNative;
      } else {
        // 已覆写 → 恢复原生默认
        delete next[capability];
      }
    } else {
      // 导入前未知原生底座：默认 → 强制开启 → 强制关闭 → 默认
      if (current === undefined) {
        next[capability] = true;
      } else if (current === true) {
        next[capability] = false;
      } else {
        delete next[capability];
      }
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
      <div className="flex flex-wrap items-center justify-between gap-2">
        <FieldHint
          label="模型能力（原生底座 + 人工覆写）"
          hint={
            hasNativeInfo
              ? '默认遵循 Pydantic AI 原生推导能力；点击单项可强制开启或强制关闭，再次点击或点 × 可恢复原生默认。'
              : '默认遵循 Pydantic AI 原生推导；点击单项可在「遵循原生 → 强制开启 → 强制关闭」之间切换。'
          }
        />
        {!disabled && overrideCount > 0 && (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={handleResetAll}
            className="h-6 px-2 text-xs text-muted-foreground hover:text-foreground"
          >
            <RotateCcw className="size-3" />
            全部恢复原生（{overrideCount}）
          </Button>
        )}
      </div>

      <div className="flex flex-wrap gap-2">
        {capabilityOrder.map((capability) => {
          const override = overrides[capability];
          const isNative = nativeSet.has(capability);
          const state: 'forced_on' | 'forced_off' | 'native_on' | 'native_off' =
            override === true
              ? 'forced_on'
              : override === false
                ? 'forced_off'
                : isNative
                  ? 'native_on'
                  : 'native_off';

          const tip =
            state === 'forced_on'
              ? '人工覆写：强制开启（点击恢复原生默认）'
              : state === 'forced_off'
                ? '人工覆写：强制关闭（点击恢复原生默认）'
                : state === 'native_on'
                  ? 'Pydantic AI 原生默认支持（点击强制关闭）'
                  : hasNativeInfo
                    ? 'Pydantic AI 原生不支持（点击强制开启）'
                    : '遵循 Pydantic AI 原生推导（点击强制开启）';

          return (
            <Tooltip key={capability}>
              <TooltipTrigger
                render={
                  <div
                    className={cn(
                      'inline-flex items-center rounded-md border text-xs font-medium transition-colors',
                      state === 'forced_on' &&
                        'border-primary bg-[var(--nw-primary-subtle)] text-primary',
                      state === 'forced_off' &&
                        'border-dashed border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
                      state === 'native_on' && 'border-border bg-secondary text-foreground',
                      state === 'native_off' && 'border-border bg-background text-muted-foreground',
                    )}
                  />
                }
              >
                <button
                  type="button"
                  disabled={disabled}
                  aria-pressed={state === 'forced_on' || state === 'native_on'}
                  onClick={() => handleToggle(capability)}
                  className={cn(
                    'inline-flex cursor-pointer items-center gap-1 px-2.5 py-1 outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-default',
                    state === 'forced_off' && 'line-through',
                  )}
                >
                  <span>{capabilityLabels[capability]}</span>
                  {state === 'native_on' && (
                    <span className="text-[11px] font-normal text-muted-foreground">原生</span>
                  )}
                  {state === 'forced_on' && (
                    <span className="text-[11px] font-normal">强制开启</span>
                  )}
                  {state === 'forced_off' && (
                    <span className="text-[11px] font-normal no-underline">强制关闭</span>
                  )}
                </button>
                {!disabled && override !== undefined && (
                  <button
                    type="button"
                    aria-label={`恢复 ${capabilityLabels[capability]} 为原生默认`}
                    onClick={(e) => {
                      e.stopPropagation();
                      handleResetOne(capability);
                    }}
                    className="inline-flex cursor-pointer items-center pr-1.5 pl-0.5 opacity-75 hover:opacity-100"
                  >
                    <X className="size-3" />
                  </button>
                )}
              </TooltipTrigger>
              <TooltipContent>{tip}</TooltipContent>
            </Tooltip>
          );
        })}
      </div>

      <div className="flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
        <span className="inline-flex items-center gap-1.5">
          <span className="inline-block size-2 rounded-full bg-secondary ring-1 ring-border" />
          原生默认
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="inline-block size-2 rounded-full bg-primary" />
          强制开启
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="inline-block size-2 rounded-full bg-[var(--nw-error)]" />
          强制关闭
        </span>
      </div>
    </div>
  );
}
