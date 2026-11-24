import { zodResolver } from '@hookform/resolvers/zod';
import { useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { z } from 'zod';
import type { Capability, ModelParams } from '@/api/models';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { cn } from '@/lib/utils';
import { capabilityLabels, capabilityOrder } from './labels';

interface Props {
  /** 供外部按钮通过 form 属性提交。 */
  id: string;
  externalId: string;
  value: ModelParams;
  onSubmit: (value: ModelParams) => void;
}

const capabilityValues = capabilityOrder as [Capability, ...Capability[]];

const modelParamsSchema = z.object({
  display_name: z.string().trim().min(1, '请输入模型名称').max(128, '模型名称不超过 128 个字符'),
  capabilities: z.array(z.enum(capabilityValues)).min(1, '至少选择一项能力'),
  context_window: z
    .number({ error: '请输入正整数' })
    .int('请输入正整数')
    .min(1, '请输入大于 0 的整数')
    .nullable(),
});

export function ModelParamsForm(props: Props) {
  return <ModelParamsFormInner key={props.externalId} {...props} />;
}

function ModelParamsFormInner({ id, externalId, value, onSubmit }: Props) {
  const form = useForm<ModelParams>({
    resolver: zodResolver(modelParamsSchema),
    defaultValues: {
      display_name: value.display_name,
      capabilities: value.capabilities,
      context_window: value.context_window,
    },
  });
  const [contextInput, setContextInput] = useState(() =>
    value.context_window ? value.context_window.toLocaleString('en-US') : '',
  );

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

      <div className="flex flex-col gap-2 md:col-span-2">
        <Label>模型能力</Label>
        <Controller
          control={form.control}
          name="capabilities"
          render={({ field }) => <CapabilityPicker value={field.value} onChange={field.onChange} />}
        />
        <p className="text-xs text-muted-foreground">
          一键测试会逐项验证所选能力，AI员工只能使用验证通过的能力。
        </p>
        {errors.capabilities && (
          <p className="text-xs text-destructive">{errors.capabilities.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor={`${id}-context-window`}>上下文窗口（Token）</Label>
        <Controller
          control={form.control}
          name="context_window"
          render={({ field }) => (
            <Input
              id={`${id}-context-window`}
              inputMode="numeric"
              value={contextInput}
              placeholder="如：128,000"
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
