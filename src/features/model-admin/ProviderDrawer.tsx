import { zodResolver } from '@hookform/resolvers/zod';
import { useMutation } from '@tanstack/react-query';
import { Eye, EyeOff } from 'lucide-react';
import { useState } from 'react';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import {
  providerApi,
  type ConnectionTest,
  type Provider,
  type ProviderInput,
  type ProviderKind,
  type ProviderKindInfo,
} from '@/api/models';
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
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Textarea } from '@/components/ui/textarea';
import { failureLabel } from './labels';
import { useModelAdminCache, useProviderKinds } from './queries';
import { TestStatus } from './TestStatus';

interface Props {
  open: boolean;
  /** 不传时为新建。 */
  provider?: Provider;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

type FieldName = 'base_url' | 'api_key' | 'api_version' | 'region' | 'timeout_seconds' | 'remark';

interface ProviderFormValues {
  name: string;
  kind: ProviderKind;
  base_url: string;
  api_key: string;
  api_version: string;
  region: string;
  timeout_seconds: string;
  remark: string;
}

const AUTH_ERROR = '当前凭据认证失败，请输入新的 API Key 后重试。';

export function ProviderDrawer({ open, provider, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[600px]">
        <ProviderDrawerBody
          key={sessionKey}
          provider={provider}
          onClose={() => onOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

function buildSchema(kinds: ProviderKindInfo[], hasSavedKey: boolean) {
  return z
    .object({
      name: z.string().trim().min(1, '请输入供应商名称').max(128, '不超过 128 个字符'),
      kind: z.custom<ProviderKind>((v) => typeof v === 'string' && v.length > 0, '请选择接口协议'),
      base_url: z.string(),
      api_key: z.string(),
      api_version: z.string(),
      region: z.string(),
      timeout_seconds: z.string(),
      remark: z.string().max(512, '不超过 512 个字符'),
    })
    .superRefine((values, ctx) => {
      const info = kinds.find((k) => k.kind === values.kind);
      const visible = (field: FieldName) =>
        Boolean(info?.required_fields.includes(field) || info?.optional_fields.includes(field));
      const required = (field: FieldName) =>
        Boolean(info?.required_fields.includes(field)) && !(field === 'api_key' && hasSavedKey);

      if (visible('base_url') && required('base_url') && !values.base_url.trim()) {
        ctx.addIssue({ code: 'custom', path: ['base_url'], message: '请输入接口地址' });
      }
      if (visible('api_key') && required('api_key') && !values.api_key) {
        ctx.addIssue({ code: 'custom', path: ['api_key'], message: '请输入 API Key' });
      }
      if (visible('api_version') && required('api_version') && !values.api_version.trim()) {
        ctx.addIssue({ code: 'custom', path: ['api_version'], message: '请输入 API 版本' });
      }
      if (visible('region') && required('region') && !values.region.trim()) {
        ctx.addIssue({ code: 'custom', path: ['region'], message: '请输入服务区域' });
      }
      if (visible('timeout_seconds') && values.timeout_seconds.trim()) {
        const trimmed = values.timeout_seconds.trim();
        if (!/^\d+$/.test(trimmed) || Number(trimmed) < 1) {
          ctx.addIssue({
            code: 'custom',
            path: ['timeout_seconds'],
            message: '请输入大于 0 的整数',
          });
        }
      }
    });
}

function toFormValues(provider?: Provider): ProviderFormValues {
  return {
    name: provider?.name ?? '',
    kind: provider?.kind ?? 'openai_compatible',
    base_url: provider?.base_url ?? '',
    api_key: '',
    api_version: provider?.api_version ?? '',
    region: provider?.region ?? '',
    timeout_seconds: String(provider?.timeout_seconds ?? 120),
    remark: provider?.remark ?? '',
  };
}

function ProviderDrawerBody({ provider, onClose }: { provider?: Provider; onClose: () => void }) {
  const cache = useModelAdminCache();
  const { data: kinds = [] } = useProviderKinds();
  const [saved, setSaved] = useState(provider);
  const [test, setTest] = useState<ConnectionTest | 'testing'>();
  const [showKey, setShowKey] = useState(false);

  const form = useForm<ProviderFormValues>({
    defaultValues: toFormValues(provider),
    resolver: (values, context, options) =>
      zodResolver(buildSchema(kinds, Boolean(saved?.has_api_key)))(values, context, options),
  });

  const kind = useWatch({ control: form.control, name: 'kind' });
  const info = kinds.find((k) => k.kind === kind);
  const shows = (field: FieldName) =>
    Boolean(info?.required_fields.includes(field) || info?.optional_fields.includes(field));

  const persist = useMutation({
    mutationFn: (payload: ProviderInput) =>
      saved ? providerApi.update(saved.id, payload) : providerApi.create(payload),
    onSuccess: async (result) => {
      setSaved(result);
      form.reset(toFormValues(result));
      await cache.refreshProviders();
    },
  });

  const validate = () =>
    new Promise<ProviderFormValues | null>((resolve) => {
      void form.handleSubmit(
        (values) => resolve(values),
        () => resolve(null),
      )();
    });

  const save = async () => {
    const values = await validate();
    if (!values) return undefined;

    const timeout = values.timeout_seconds.trim();
    const payload: ProviderInput = {
      name: values.name.trim(),
      kind: values.kind,
      base_url: shows('base_url') ? values.base_url.trim() || null : undefined,
      api_key: shows('api_key') ? values.api_key || undefined : undefined,
      api_version: shows('api_version') ? values.api_version.trim() || null : undefined,
      region: shows('region') ? values.region.trim() || null : undefined,
      timeout_seconds: shows('timeout_seconds') && timeout ? Number(timeout) : undefined,
      remark: shows('remark') ? values.remark.trim() || null : undefined,
    };
    return persist.mutateAsync(payload);
  };

  const runRequest = async (action: () => Promise<unknown>) => {
    try {
      await action();
    } catch (error) {
      if (error instanceof Error) toast.error(error.message);
    }
  };

  const saveAndTest = () =>
    runRequest(async () => {
      const record = await save();
      if (!record) return;
      setTest('testing');
      const result = await providerApi.test(record.id).finally(() => setTest(undefined));
      cache.putProviderTest(record.id, result);
      setTest(result);
      if (result.failure === 'authentication') {
        form.setError('api_key', { message: AUTH_ERROR });
      }
    });

  const saveAndClose = () =>
    runRequest(async () => {
      const record = await save();
      if (!record) return;
      toast.success('供应商已保存');
      onClose();
    });

  const {
    formState: { errors, isDirty },
  } = form;
  const testLabel = !saved ? '保存并测试' : isDirty ? '保存并检测' : '重新检测';

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{saved ? '编辑供应商' : '添加供应商'}</SheetTitle>
        <SheetDescription className="sr-only">配置供应商接口协议、地址与连接凭据</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          onSubmit={(e) => {
            e.preventDefault();
            void saveAndClose();
          }}
          className="flex flex-col gap-4"
        >
          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-name">供应商名称</Label>
            <Input
              id="provider-name"
              maxLength={128}
              placeholder="如：硅基流动"
              aria-invalid={Boolean(errors.name)}
              {...form.register('name')}
            />
            {errors.name && <p className="text-xs text-destructive">{errors.name.message}</p>}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-kind">接口协议</Label>
            <Controller
              control={form.control}
              name="kind"
              render={({ field }) => (
                <Select
                  disabled={Boolean(saved)}
                  value={field.value}
                  items={kinds.map((k) => ({ value: k.kind, label: k.display_name }))}
                  onValueChange={(value) => {
                    if (!value) return;
                    const nextKind = value as ProviderKind;
                    field.onChange(nextKind);
                    const suggested = kinds.find((k) => k.kind === nextKind)?.suggested_base_url;
                    form.setValue('base_url', suggested ?? '', { shouldDirty: true });
                  }}
                >
                  <SelectTrigger id="provider-kind" className="w-full">
                    <SelectValue placeholder="选择接口协议" />
                  </SelectTrigger>
                  <SelectContent>
                    {kinds.map((k) => (
                      <SelectItem key={k.kind} value={k.kind}>
                        {k.display_name}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            />
            {errors.kind && <p className="text-xs text-destructive">{errors.kind.message}</p>}
          </div>

          {shows('base_url') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-base-url">Base URL</Label>
              <Input
                id="provider-base-url"
                placeholder="https://api.example.com/v1"
                aria-invalid={Boolean(errors.base_url)}
                {...form.register('base_url')}
              />
              {errors.base_url && (
                <p className="text-xs text-destructive">{errors.base_url.message}</p>
              )}
            </div>
          )}

          {shows('api_key') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-api-key">API Key</Label>
              <div className="relative">
                <Input
                  id="provider-api-key"
                  type={showKey ? 'text' : 'password'}
                  autoComplete="new-password"
                  placeholder={saved?.has_api_key ? '已配置，留空则保持不变' : '请输入 API Key'}
                  className="pr-9"
                  aria-invalid={Boolean(errors.api_key)}
                  {...form.register('api_key')}
                />
                <button
                  type="button"
                  onClick={() => setShowKey((v) => !v)}
                  aria-label={showKey ? '隐藏 API Key' : '显示 API Key'}
                  className="absolute inset-y-0 right-2 flex cursor-pointer items-center text-muted-foreground transition-colors hover:text-foreground"
                >
                  {showKey ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                </button>
              </div>
              {errors.api_key && (
                <p className="text-xs text-destructive">{errors.api_key.message}</p>
              )}
            </div>
          )}

          {shows('api_version') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-api-version">API 版本</Label>
              <Input
                id="provider-api-version"
                placeholder="如：2024-10-21"
                aria-invalid={Boolean(errors.api_version)}
                {...form.register('api_version')}
              />
              {errors.api_version && (
                <p className="text-xs text-destructive">{errors.api_version.message}</p>
              )}
            </div>
          )}

          {shows('region') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-region">服务区域</Label>
              <Input
                id="provider-region"
                placeholder="如：us-east-1"
                aria-invalid={Boolean(errors.region)}
                {...form.register('region')}
              />
              {errors.region && <p className="text-xs text-destructive">{errors.region.message}</p>}
            </div>
          )}

          {shows('timeout_seconds') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-timeout">请求超时时间（秒）</Label>
              <Input
                id="provider-timeout"
                inputMode="numeric"
                aria-invalid={Boolean(errors.timeout_seconds)}
                {...form.register('timeout_seconds')}
              />
              {errors.timeout_seconds && (
                <p className="text-xs text-destructive">{errors.timeout_seconds.message}</p>
              )}
            </div>
          )}

          {shows('remark') && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-remark">备注</Label>
              <Textarea
                id="provider-remark"
                maxLength={512}
                rows={3}
                aria-invalid={Boolean(errors.remark)}
                {...form.register('remark')}
              />
              {errors.remark && <p className="text-xs text-destructive">{errors.remark.message}</p>}
            </div>
          )}

          <div className="flex flex-wrap items-center gap-3 pt-1">
            <Button
              type="button"
              variant="outline"
              loading={test === 'testing' || persist.isPending}
              onClick={() => void saveAndTest()}
            >
              {testLabel}
            </Button>
            {test && test !== 'testing' && (
              <TestStatus status={test.available ? 'passed' : 'failed'}>
                {test.available ? `连接成功 · ${test.latency_ms} ms` : failureLabel(test.failure)}
              </TestStatus>
            )}
          </div>
        </form>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          取消
        </Button>
        <Button type="button" loading={persist.isPending} onClick={() => void saveAndClose()}>
          保存
        </Button>
      </SheetFooter>
    </>
  );
}
