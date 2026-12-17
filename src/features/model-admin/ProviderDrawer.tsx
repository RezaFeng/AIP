import { zodResolver } from '@hookform/resolvers/zod';
import { useMutation } from '@tanstack/react-query';
import { Eye, EyeOff } from 'lucide-react';
import { useState } from 'react';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import type { AssetOwnerScope } from '@/api/governance';
import {
  providerApi,
  type ConnectionTest,
  type Provider,
  type ProviderAuthType,
  type ProviderCreateInput,
  type ProviderKind,
  type ProviderUpdateInput,
} from '@/api/models';
import { Button } from '@/components/ui/button';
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
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import { OwnerScopeBadge } from '@/features/governance/labels';
import { authTypeLabels, failureLabel } from './labels';
import { useModelAdminCache, useProviderKinds } from './queries';
import { TestStatus } from './TestStatus';

interface Props {
  open: boolean;
  /** 不传时为新建。 */
  provider?: Provider;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

interface ProviderFormValues {
  name: string;
  kind: ProviderKind;
  owner_scope: AssetOwnerScope;
  base_url: string;
  auth_type: ProviderAuthType;
  api_key: string;
  api_key_header: string;
  token_url: string;
  oauth_scope: string;
  client_id: string;
  client_secret: string;
  access_key: string;
  secret_key: string;
  connect_timeout_seconds: string;
  first_token_timeout_seconds: string;
  stream_idle_timeout_seconds: string;
  max_concurrency: string;
  remark: string;
}

const AUTH_TYPES = Object.keys(authTypeLabels) as ProviderAuthType[];
const AUTH_ERROR = '当前凭据认证失败，请检查认证配置后重试。';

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

const positiveIntString = (min: number, max: number) =>
  z.string().refine(
    (raw) => {
      const t = raw.trim();
      if (!t) return true;
      return /^\d+$/.test(t) && Number(t) >= min && Number(t) <= max;
    },
    { message: `请输入 ${min}–${max} 之间的整数` },
  );

function buildSchema(hasSavedKey: boolean) {
  return z
    .object({
      name: z.string().trim().min(1, '请输入供应商名称').max(128, '不超过 128 个字符'),
      kind: z.custom<ProviderKind>((v) => typeof v === 'string' && v.length > 0, '请选择接口协议'),
      owner_scope: z.enum(['tenant', 'platform']),
      base_url: z.string().trim().min(1, '请输入接口地址').max(512, '不超过 512 个字符'),
      auth_type: z.enum(AUTH_TYPES as [ProviderAuthType, ...ProviderAuthType[]]),
      api_key: z.string(),
      api_key_header: z.string().max(64, '不超过 64 个字符'),
      token_url: z.string().max(512, '不超过 512 个字符'),
      oauth_scope: z.string().max(256, '不超过 256 个字符'),
      client_id: z.string(),
      client_secret: z.string(),
      access_key: z.string(),
      secret_key: z.string(),
      connect_timeout_seconds: positiveIntString(1, 120),
      first_token_timeout_seconds: positiveIntString(5, 3600),
      stream_idle_timeout_seconds: positiveIntString(5, 600),
      max_concurrency: positiveIntString(1, 4096),
      remark: z.string().max(512, '不超过 512 个字符'),
    })
    .superRefine((values, ctx) => {
      if (
        (values.auth_type === 'bearer' || values.auth_type === 'api_key_header') &&
        !hasSavedKey &&
        !values.api_key
      ) {
        ctx.addIssue({ code: 'custom', path: ['api_key'], message: '请输入 API Key' });
      }
      if (values.auth_type === 'api_key_header' && !values.api_key_header.trim()) {
        ctx.addIssue({ code: 'custom', path: ['api_key_header'], message: '请输入请求头名称' });
      }
      if (values.auth_type === 'oauth2_client_credentials' && !values.token_url.trim()) {
        ctx.addIssue({ code: 'custom', path: ['token_url'], message: '请输入 Token 地址' });
      }
    });
}

function readConfigStr(config: Record<string, unknown> | undefined, key: string): string {
  const val = config?.[key];
  return typeof val === 'string' ? val : '';
}

function toFormValues(provider?: Provider): ProviderFormValues {
  return {
    name: provider?.name ?? '',
    kind: provider?.kind ?? 'openai_chat',
    owner_scope: provider?.owner_scope ?? 'tenant',
    base_url: provider?.base_url ?? '',
    auth_type: provider?.auth_type ?? 'bearer',
    api_key: '',
    api_key_header: readConfigStr(provider?.auth_config, 'header_name') || 'X-API-Key',
    token_url: readConfigStr(provider?.auth_config, 'token_url'),
    oauth_scope: readConfigStr(provider?.auth_config, 'scope'),
    client_id: '',
    client_secret: '',
    access_key: '',
    secret_key: '',
    connect_timeout_seconds: String(provider?.connect_timeout_seconds ?? 5),
    first_token_timeout_seconds: String(provider?.first_token_timeout_seconds ?? 120),
    stream_idle_timeout_seconds: String(provider?.stream_idle_timeout_seconds ?? 30),
    max_concurrency: provider?.max_concurrency ? String(provider.max_concurrency) : '',
    remark: provider?.remark ?? '',
  };
}

function buildAuthConfig(values: ProviderFormValues): Record<string, unknown> {
  if (values.auth_type === 'api_key_header') {
    return { header_name: values.api_key_header.trim() || 'X-API-Key' };
  }
  if (values.auth_type === 'oauth2_client_credentials') {
    return {
      token_url: values.token_url.trim(),
      ...(values.oauth_scope.trim() ? { scope: values.oauth_scope.trim() } : {}),
    };
  }
  return {};
}

function ProviderDrawerBody({ provider, onClose }: { provider?: Provider; onClose: () => void }) {
  const cache = useModelAdminCache();
  const { isPlatformAdmin } = usePermissions();
  const { data: kinds = [] } = useProviderKinds();
  const [saved, setSaved] = useState(provider);
  const [test, setTest] = useState<ConnectionTest | 'testing'>();
  const [showKey, setShowKey] = useState(false);

  const readOnly = Boolean(saved && !saved.can_edit);

  const form = useForm<ProviderFormValues>({
    defaultValues: toFormValues(provider),
    resolver: (values, context, options) =>
      zodResolver(buildSchema(Boolean(saved?.has_api_key)))(values, context, options),
  });

  const authType = useWatch({ control: form.control, name: 'auth_type' });

  const persist = useMutation({
    mutationFn: (values: ProviderFormValues) => {
      const authConfig = buildAuthConfig(values);
      const connectTimeout = Number(values.connect_timeout_seconds.trim() || '5');
      const firstTokenTimeout = Number(values.first_token_timeout_seconds.trim() || '120');
      const streamIdleTimeout = Number(values.stream_idle_timeout_seconds.trim() || '30');
      const maxConcurrency = values.max_concurrency.trim()
        ? Number(values.max_concurrency.trim())
        : null;
      const remark = values.remark.trim() || null;

      if (saved) {
        const patch: ProviderUpdateInput = {
          name: values.name.trim(),
          base_url: values.base_url.trim(),
          auth_type: values.auth_type,
          auth_config: authConfig,
          ...(values.api_key ? { api_key: values.api_key } : {}),
          ...(values.client_id ? { client_id: values.client_id } : {}),
          ...(values.client_secret ? { client_secret: values.client_secret } : {}),
          ...(values.access_key ? { access_key: values.access_key } : {}),
          ...(values.secret_key ? { secret_key: values.secret_key } : {}),
          connect_timeout_seconds: connectTimeout,
          first_token_timeout_seconds: firstTokenTimeout,
          stream_idle_timeout_seconds: streamIdleTimeout,
          max_concurrency: maxConcurrency,
          remark,
        };
        return providerApi.update(saved, patch);
      }

      const draft: ProviderCreateInput = {
        name: values.name.trim(),
        kind: values.kind,
        scope: isPlatformAdmin ? values.owner_scope : 'tenant',
        base_url: values.base_url.trim(),
        auth_type: values.auth_type,
        auth_config: authConfig,
        ...(values.api_key ? { api_key: values.api_key } : {}),
        ...(values.client_id ? { client_id: values.client_id } : {}),
        ...(values.client_secret ? { client_secret: values.client_secret } : {}),
        ...(values.access_key ? { access_key: values.access_key } : {}),
        ...(values.secret_key ? { secret_key: values.secret_key } : {}),
        connect_timeout_seconds: connectTimeout,
        first_token_timeout_seconds: firstTokenTimeout,
        stream_idle_timeout_seconds: streamIdleTimeout,
        max_concurrency: maxConcurrency,
        remark,
        status: 1,
      };
      return providerApi.create(draft);
    },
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
    return persist.mutateAsync(values);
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
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>{!saved ? '添加供应商' : readOnly ? '查看供应商' : '编辑供应商'}</SheetTitle>
          {saved && <OwnerScopeBadge scope={saved.owner_scope} />}
        </div>
        <SheetDescription className="sr-only">配置供应商接口协议、地址与连接凭据</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          onSubmit={(e) => {
            e.preventDefault();
            if (!readOnly) void saveAndClose();
          }}
          className="flex flex-col gap-4"
        >
          {!saved && isPlatformAdmin && (
            <div className="flex flex-col gap-2">
              <Label>归属层级</Label>
              <Controller
                control={form.control}
                name="owner_scope"
                render={({ field }) => (
                  <RadioGroup
                    value={field.value}
                    onValueChange={(v) => field.onChange(v as AssetOwnerScope)}
                    className="flex flex-wrap gap-4 pt-1"
                  >
                    <Label htmlFor="provider-scope-tenant" className="cursor-pointer font-normal">
                      <RadioGroupItem id="provider-scope-tenant" value="tenant" />
                      <span>当前单位</span>
                    </Label>
                    <Label htmlFor="provider-scope-platform" className="cursor-pointer font-normal">
                      <RadioGroupItem id="provider-scope-platform" value="platform" />
                      <span>平台级共享</span>
                    </Label>
                  </RadioGroup>
                )}
              />
            </div>
          )}

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-name">供应商名称</Label>
            <Input
              id="provider-name"
              maxLength={128}
              disabled={readOnly}
              placeholder="如：内网 OpenAI 推理通道"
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
                  disabled={Boolean(saved) || readOnly}
                  value={field.value}
                  items={kinds.map((k) => ({ value: k.kind, label: k.display_name }))}
                  onValueChange={(value) => {
                    if (!value) return;
                    const nextKind = value as ProviderKind;
                    field.onChange(nextKind);
                    const suggested = kinds.find((k) => k.kind === nextKind)?.suggested_base_url;
                    if (suggested && !form.getValues('base_url')) {
                      form.setValue('base_url', suggested, { shouldDirty: true });
                    }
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

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-base-url">Base URL</Label>
            <Input
              id="provider-base-url"
              disabled={readOnly}
              placeholder="https://api.example.com/v1"
              aria-invalid={Boolean(errors.base_url)}
              {...form.register('base_url')}
            />
            {errors.base_url && (
              <p className="text-xs text-destructive">{errors.base_url.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-auth-type">认证方式</Label>
            <Controller
              control={form.control}
              name="auth_type"
              render={({ field }) => (
                <Select
                  disabled={readOnly}
                  value={field.value}
                  items={AUTH_TYPES.map((t) => ({ value: t, label: authTypeLabels[t] }))}
                  onValueChange={(value) => value && field.onChange(value as ProviderAuthType)}
                >
                  <SelectTrigger id="provider-auth-type" className="w-full">
                    <SelectValue placeholder="选择认证方式" />
                  </SelectTrigger>
                  <SelectContent>
                    {AUTH_TYPES.map((t) => (
                      <SelectItem key={t} value={t}>
                        {authTypeLabels[t]}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            />
          </div>

          {authType === 'api_key_header' && (
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-api-key-header">请求头名称</Label>
              <Input
                id="provider-api-key-header"
                disabled={readOnly}
                placeholder="X-API-Key"
                aria-invalid={Boolean(errors.api_key_header)}
                {...form.register('api_key_header')}
              />
              {errors.api_key_header && (
                <p className="text-xs text-destructive">{errors.api_key_header.message}</p>
              )}
            </div>
          )}

          {(authType === 'bearer' || authType === 'api_key_header') && !readOnly && (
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

          {authType === 'oauth2_client_credentials' && (
            <>
              <div className="flex flex-col gap-2">
                <Label htmlFor="provider-token-url">Token 地址</Label>
                <Input
                  id="provider-token-url"
                  disabled={readOnly}
                  placeholder="https://auth.example.com/oauth/token"
                  aria-invalid={Boolean(errors.token_url)}
                  {...form.register('token_url')}
                />
                {errors.token_url && (
                  <p className="text-xs text-destructive">{errors.token_url.message}</p>
                )}
              </div>
              {!readOnly && (
                <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
                  <div className="flex flex-col gap-2">
                    <Label htmlFor="provider-client-id">Client ID</Label>
                    <Input
                      id="provider-client-id"
                      placeholder={saved?.has_api_key ? '留空保持不变' : '请输入 Client ID'}
                      {...form.register('client_id')}
                    />
                  </div>
                  <div className="flex flex-col gap-2">
                    <Label htmlFor="provider-client-secret">Client Secret</Label>
                    <Input
                      id="provider-client-secret"
                      type="password"
                      autoComplete="new-password"
                      placeholder={saved?.has_api_key ? '留空保持不变' : '请输入 Client Secret'}
                      {...form.register('client_secret')}
                    />
                  </div>
                </div>
              )}
              <div className="flex flex-col gap-2">
                <Label htmlFor="provider-scope">Scope（可选）</Label>
                <Input
                  id="provider-scope"
                  disabled={readOnly}
                  placeholder="如：model.invoke"
                  {...form.register('oauth_scope')}
                />
              </div>
            </>
          )}

          {authType === 'hmac_ak_sk' && !readOnly && (
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="flex flex-col gap-2">
                <Label htmlFor="provider-ak">Access Key</Label>
                <Input
                  id="provider-ak"
                  placeholder={saved?.has_api_key ? '留空保持不变' : '请输入 Access Key'}
                  {...form.register('access_key')}
                />
              </div>
              <div className="flex flex-col gap-2">
                <Label htmlFor="provider-sk">Secret Key</Label>
                <Input
                  id="provider-sk"
                  type="password"
                  autoComplete="new-password"
                  placeholder={saved?.has_api_key ? '留空保持不变' : '请输入 Secret Key'}
                  {...form.register('secret_key')}
                />
              </div>
            </div>
          )}

          <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-connect-timeout">建连超时（秒）</Label>
              <Input
                id="provider-connect-timeout"
                inputMode="numeric"
                disabled={readOnly}
                aria-invalid={Boolean(errors.connect_timeout_seconds)}
                {...form.register('connect_timeout_seconds')}
              />
              {errors.connect_timeout_seconds && (
                <p className="text-xs text-destructive">{errors.connect_timeout_seconds.message}</p>
              )}
            </div>
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-first-token-timeout">首字节超时（秒）</Label>
              <Input
                id="provider-first-token-timeout"
                inputMode="numeric"
                disabled={readOnly}
                aria-invalid={Boolean(errors.first_token_timeout_seconds)}
                {...form.register('first_token_timeout_seconds')}
              />
              {errors.first_token_timeout_seconds && (
                <p className="text-xs text-destructive">
                  {errors.first_token_timeout_seconds.message}
                </p>
              )}
            </div>
            <div className="flex flex-col gap-2">
              <Label htmlFor="provider-idle-timeout">流空闲超时（秒）</Label>
              <Input
                id="provider-idle-timeout"
                inputMode="numeric"
                disabled={readOnly}
                aria-invalid={Boolean(errors.stream_idle_timeout_seconds)}
                {...form.register('stream_idle_timeout_seconds')}
              />
              {errors.stream_idle_timeout_seconds && (
                <p className="text-xs text-destructive">
                  {errors.stream_idle_timeout_seconds.message}
                </p>
              )}
            </div>
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-concurrency">最大并发数（可选）</Label>
            <Input
              id="provider-concurrency"
              inputMode="numeric"
              disabled={readOnly}
              placeholder="不限制"
              aria-invalid={Boolean(errors.max_concurrency)}
              {...form.register('max_concurrency')}
            />
            {errors.max_concurrency && (
              <p className="text-xs text-destructive">{errors.max_concurrency.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="provider-remark">备注</Label>
            <Textarea
              id="provider-remark"
              maxLength={512}
              rows={3}
              disabled={readOnly}
              aria-invalid={Boolean(errors.remark)}
              {...form.register('remark')}
            />
            {errors.remark && <p className="text-xs text-destructive">{errors.remark.message}</p>}
          </div>

          {!readOnly && (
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
          )}
        </form>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          {readOnly ? '关闭' : '取消'}
        </Button>
        {!readOnly && (
          <Button type="button" loading={persist.isPending} onClick={() => void saveAndClose()}>
            保存
          </Button>
        )}
      </SheetFooter>
    </>
  );
}
