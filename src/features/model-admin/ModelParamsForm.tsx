import { zodResolver } from '@hookform/resolvers/zod';
import { useCallback, useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { z } from 'zod';
import type { Capability, ModelKind, ModelParams, StandardModel } from '@/api/models';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { cn } from '@/lib/utils';
import { capabilityLabels, capabilityOrder, modelKindLabels } from './labels';
import { StandardModelCombobox } from './StandardModelCombobox';

interface Props {
  /** 供外部按钮通过 form 属性提交。 */
  id: string;
  externalId: string;
  value: ModelParams;
  effectiveContextWindow?: number | null;
  onSubmit: (value: ModelParams) => void;
}

const capabilityValues = capabilityOrder as [Capability, ...Capability[]];
const kindValues = Object.keys(modelKindLabels) as [ModelKind, ...ModelKind[]];

const nullablePositiveInt = z
  .number({ error: '请输入正整数' })
  .int('请输入正整数')
  .min(1, '请输入大于 0 的整数')
  .nullable();

const modelParamsSchema = z.object({
  display_name: z.string().trim().min(1, '请输入模型名称').max(128, '模型名称不超过 128 个字符'),
  model_kind: z.enum(kindValues),
  capabilities: z.array(z.enum(capabilityValues)),
  context_window: nullablePositiveInt,
  standard_model: z.string().trim().max(128).nullable(),
  max_output_tokens: nullablePositiveInt,
});

export function ModelParamsForm(props: Props) {
  return <ModelParamsFormInner key={props.externalId} {...props} />;
}

function ModelParamsFormInner({ id, externalId, value, effectiveContextWindow, onSubmit }: Props) {
  const form = useForm<ModelParams>({
    resolver: zodResolver(modelParamsSchema),
    defaultValues: {
      display_name: value.display_name,
      model_kind: value.model_kind,
      capabilities: value.capabilities,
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
        <Label>模型能力覆写</Label>
        <Controller
          control={form.control}
          name="capabilities"
          render={({ field }) => <CapabilityPicker value={field.value} onChange={field.onChange} />}
        />
        <p className="text-xs text-muted-foreground">
          保存后会结合自动探活结果生效，可在列表执行一键测试验证。
        </p>
      </div>
    </form>
  );
}

interface PickerProps {
  value?: Capability[];
  onChange?: (value: Capability[]) => void;
}

function CapabilityPicker({ value = [], onChange }: PickerProps) {
  const toggle = (capability: Capability) => {
    const exists = value.includes(capability);
    onChange?.(exists ? value.filter((c) => c !== capability) : [...value, capability]);
  };

  return (
    <div className="flex flex-wrap gap-2">
      {capabilityOrder.map((capability) => {
        const selected = value.includes(capability);
        return (
          <button
            key={capability}
            type="button"
            aria-pressed={selected}
            onClick={() => toggle(capability)}
            className={cn(
              'cursor-pointer rounded-md border px-2.5 py-1 text-xs font-medium transition-colors outline-none focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50',
              selected
                ? 'border-primary bg-[var(--nw-primary-subtle)] text-primary'
                : 'border-border bg-background text-foreground hover:bg-accent',
            )}
          >
            {capabilityLabels[capability]}
          </button>
        );
      })}
    </div>
  );
}
