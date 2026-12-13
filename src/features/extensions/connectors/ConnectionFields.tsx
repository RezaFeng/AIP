import { Eye, EyeOff, Plus, Trash2 } from 'lucide-react';
import { useState, type ComponentProps } from 'react';
import { Controller, useFieldArray, useFormContext, useWatch } from 'react-hook-form';
import { z } from 'zod';
import type {
  ConnectionApprovalMode,
  McpAuthType,
  McpConnection,
  McpUserBindingMode,
  Visibility,
} from '@/api/extensions';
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
import { Switch } from '@/components/ui/switch';
import { FieldHint, visibilityOptions } from '../ExtensionsLayout';
import {
  hasStaticCredentials,
  headerNameError,
  isPerUserMode,
  isRemoteBindingMode,
  MAX_HEADERS,
  needsSecret,
  plainHeadersChanged,
  USER_BINDING_MODE_LABELS,
  validateEndpointUrl,
  validateSecretValue,
  type ConnectionValues,
} from './connector';

const authOptions: { value: McpAuthType; label: string }[] = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
  { value: 'api_key', label: 'API Key' },
];

const approvalOptions: { value: ConnectionApprovalMode; label: string }[] = [
  { value: 'writes', label: '写操作需审批' },
  { value: 'always', label: '全部需审批' },
  { value: 'never', label: '无需审批' },
];

const adminBindingOptions: { value: McpUserBindingMode; label: string }[] = [
  { value: 'none', label: USER_BINDING_MODE_LABELS.none },
  { value: 'pairing_code', label: USER_BINDING_MODE_LABELS.pairing_code },
  { value: 'oauth_redirect', label: USER_BINDING_MODE_LABELS.oauth_redirect },
  { value: 'user_secret', label: USER_BINDING_MODE_LABELS.user_secret },
];

const userBindingOptions: { value: McpUserBindingMode; label: string }[] = [
  { value: 'none', label: USER_BINDING_MODE_LABELS.none },
  { value: 'user_secret', label: USER_BINDING_MODE_LABELS.user_secret },
];

const ASCII_PRINTABLE = /^[\x20-\x7E]*$/;

export function buildConnectionSchema(connection?: McpConnection, isAdmin = false) {
  return z
    .object({
      name: z.string().trim().min(1, '请输入名称').max(64, '最多 64 个字'),
      url: z.string(),
      auth: z.enum(['none', 'bearer', 'api_key']),
      secret: z.string().optional(),
      apiKeyHeader: z.string().optional(),
      headers: z.array(
        z.object({
          name: z.string(),
          value: z.string().optional(),
          saved: z.enum(['secret', 'plain']).optional(),
        }),
      ),
      approvalMode: z.enum(['writes', 'always', 'never']),
      stateful: z.boolean(),
      visibility: z.enum(['private', 'public']),
      propagateUserIdentity: z.boolean(),
      userBindingMode: z.enum(['none', 'pairing_code', 'oauth_redirect', 'user_secret']),
      bindingUrl: z.string().optional(),
      shareCredentials: z.boolean(),
      enabled: z.boolean().optional(),
    })
    .superRefine((values, ctx) => {
      const urlErr = validateEndpointUrl(values.url, '服务地址');
      if (urlErr) {
        ctx.addIssue({ code: 'custom', path: ['url'], message: urlErr });
      }

      if (isAdmin) {
        if (values.userBindingMode === 'user_secret' && values.propagateUserIdentity) {
          ctx.addIssue({
            code: 'custom',
            path: ['propagateUserIdentity'],
            message: '个人密钥模式不能与调用者身份透传同时开启',
          });
        }

        if (isRemoteBindingMode(values.userBindingMode)) {
          if (!values.propagateUserIdentity) {
            ctx.addIssue({
              code: 'custom',
              path: ['propagateUserIdentity'],
              message: '配对码或 OAuth 授权模式须开启调用者身份透传',
            });
          }
          const bindingErr = validateEndpointUrl(values.bindingUrl ?? '', '绑定地址');
          if (bindingErr) {
            ctx.addIssue({ code: 'custom', path: ['bindingUrl'], message: bindingErr });
          }
        }

        if (values.propagateUserIdentity && values.auth === 'none') {
          ctx.addIssue({
            code: 'custom',
            path: ['auth'],
            message: '开启调用者身份透传时须选择 Bearer Token 或 API Key',
          });
        }

        if (
          values.visibility === 'public' &&
          !isPerUserMode(values) &&
          hasStaticCredentials(values, connection) &&
          !values.shareCredentials
        ) {
          ctx.addIssue({
            code: 'custom',
            path: ['shareCredentials'],
            message: '公开静态凭据连接器须开启共享连接凭据',
          });
        }
      }

      if (values.auth === 'api_key') {
        const header = values.apiKeyHeader?.trim() ?? '';
        if (!header) {
          ctx.addIssue({ code: 'custom', path: ['apiKeyHeader'], message: '请输入 Header 名称' });
        } else {
          const err = headerNameError(header, []);
          if (err) ctx.addIssue({ code: 'custom', path: ['apiKeyHeader'], message: err });
        }
      }

      const trimmedSecret = values.secret?.trim() ?? '';
      if (
        needsSecret(
          values.auth,
          connection,
          values.userBindingMode,
          isAdmin && values.propagateUserIdentity,
        ) &&
        !trimmedSecret
      ) {
        ctx.addIssue({ code: 'custom', path: ['secret'], message: '请输入密钥' });
      } else if (trimmedSecret) {
        const secretErr = validateSecretValue(trimmedSecret);
        if (secretErr) ctx.addIssue({ code: 'custom', path: ['secret'], message: secretErr });
      }

      const plainChanged = plainHeadersChanged(values.headers, connection);
      values.headers.forEach((header, index) => {
        const trimmedName = header.name.trim();
        if (!trimmedName) {
          ctx.addIssue({ code: 'custom', path: ['headers', index, 'name'], message: '请输入名称' });
        } else {
          const others = values.headers.filter((_, i) => i !== index).map((h) => h.name ?? '');
          const apiKey = values.auth === 'api_key' ? values.apiKeyHeader : undefined;
          const err = headerNameError(header.name, others, apiKey);
          if (err) {
            ctx.addIssue({ code: 'custom', path: ['headers', index, 'name'], message: err });
          }
        }

        const keep = header.saved === 'secret' || (header.saved === 'plain' && !plainChanged);
        if (!keep && !header.value?.trim()) {
          ctx.addIssue({ code: 'custom', path: ['headers', index, 'value'], message: '请输入值' });
        }
        if (header.value) {
          if (!ASCII_PRINTABLE.test(header.value)) {
            ctx.addIssue({
              code: 'custom',
              path: ['headers', index, 'value'],
              message: '仅支持英文字母、数字和符号',
            });
          } else if (new TextEncoder().encode(header.value).length > 4096) {
            ctx.addIssue({ code: 'custom', path: ['headers', index, 'value'], message: '值过长' });
          }
        }
      });
    });
}

interface Props {
  /** 编辑已有连接器时传入：已保存的密钥、Header 可留空保持不变，并可整体启停。 */
  connection?: McpConnection;
  disabled?: boolean;
  /** 仅管理员可见公开范围、身份透传与远端个人绑定配置。 */
  isAdmin?: boolean;
}

/** 连接器的连接配置字段，添加与编辑共用（须放在 FormProvider 中）。 */
export function ConnectionFields({ connection, disabled = false, isAdmin = false }: Props) {
  const {
    control,
    register,
    setValue,
    clearErrors,
    formState: { errors },
  } = useFormContext<ConnectionValues>();
  const auth = useWatch({ control, name: 'auth' });
  const secret = useWatch({ control, name: 'secret' });
  const headers = useWatch({ control, name: 'headers' }) ?? [];
  const visibility = useWatch({ control, name: 'visibility' });
  const propagateUserIdentity = useWatch({ control, name: 'propagateUserIdentity' });
  const userBindingMode = useWatch({ control, name: 'userBindingMode' });

  const perUser = isPerUserMode({
    propagateUserIdentity: isAdmin && propagateUserIdentity,
    userBindingMode,
  });
  const hasCreds = hasStaticCredentials({ auth, secret, headers }, connection);
  const showShareCredentials = isAdmin && visibility === 'public' && !perUser && hasCreds;
  const secretRequired = needsSecret(
    auth,
    connection,
    userBindingMode,
    isAdmin && propagateUserIdentity,
  );
  const bindingOptions = isAdmin ? adminBindingOptions : userBindingOptions;
  const propagateLocked = isRemoteBindingMode(userBindingMode) || userBindingMode === 'user_secret';

  const handleAuthChange = (next: McpAuthType) => {
    const prev = auth;
    setValue('auth', next, { shouldDirty: true });
    clearErrors(['auth', 'secret', 'apiKeyHeader']);
    if (isAdmin && visibility === 'public' && !perUser && prev === 'none' && next !== 'none') {
      setValue('shareCredentials', true, { shouldDirty: true });
    }
  };

  const handleVisibilityChange = (next: Visibility) => {
    setValue('visibility', next, { shouldDirty: true });
    clearErrors('shareCredentials');
    if (next === 'public' && !perUser) {
      setValue('shareCredentials', true, { shouldDirty: true });
    }
  };

  const handlePropagateChange = (checked: boolean) => {
    setValue('propagateUserIdentity', checked, { shouldDirty: true });
    clearErrors(['propagateUserIdentity', 'auth', 'shareCredentials']);
    if (checked) {
      if (userBindingMode === 'user_secret') {
        setValue('userBindingMode', 'none', { shouldDirty: true });
      }
      if (auth === 'none') {
        setValue('auth', 'bearer', { shouldDirty: true });
      }
      setValue('shareCredentials', false, { shouldDirty: true });
    } else if (visibility === 'public' && userBindingMode === 'none') {
      setValue('shareCredentials', true, { shouldDirty: true });
    }
  };

  const handleBindingModeChange = (next: McpUserBindingMode) => {
    setValue('userBindingMode', next, { shouldDirty: true });
    clearErrors(['userBindingMode', 'propagateUserIdentity', 'bindingUrl', 'auth', 'secret']);
    if (isRemoteBindingMode(next)) {
      setValue('propagateUserIdentity', true, { shouldDirty: true });
      setValue('shareCredentials', false, { shouldDirty: true });
      if (auth === 'none') {
        setValue('auth', 'bearer', { shouldDirty: true });
      }
    } else if (next === 'user_secret') {
      setValue('propagateUserIdentity', false, { shouldDirty: true });
      setValue('shareCredentials', false, { shouldDirty: true });
    } else if (isAdmin && visibility === 'public' && !propagateUserIdentity) {
      setValue('shareCredentials', true, { shouldDirty: true });
    }
  };

  const secretPlaceholder = secretRequired
    ? undefined
    : connection?.has_auth_key && connection.auth_type === auth
      ? '留空保持不变'
      : userBindingMode === 'user_secret'
        ? '选填，留空则由调用者各自配置个人密钥'
        : '留空保持不变';

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-2">
        <Label htmlFor="conn-name">名称</Label>
        <Input
          id="conn-name"
          maxLength={64}
          disabled={disabled}
          placeholder="如：PMS 生产管理系统"
          aria-invalid={Boolean(errors.name)}
          {...register('name')}
        />
        {errors.name && <p className="text-xs text-destructive">{errors.name.message}</p>}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="conn-url">服务地址</Label>
        <Input
          id="conn-url"
          type="url"
          autoCorrect="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled}
          placeholder="https://example.com/service"
          aria-invalid={Boolean(errors.url)}
          {...register('url')}
        />
        {errors.url && <p className="text-xs text-destructive">{errors.url.message}</p>}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="conn-auth">鉴权方式</Label>
        <Controller
          control={control}
          name="auth"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value}
              items={authOptions}
              onValueChange={(v) => v && handleAuthChange(v as McpAuthType)}
            >
              <SelectTrigger id="conn-auth" className="w-full" aria-invalid={Boolean(errors.auth)}>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {authOptions.map((option) => (
                  <SelectItem key={option.value} value={option.value}>
                    {option.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
        {errors.auth && <p className="text-xs text-destructive">{errors.auth.message}</p>}
      </div>

      {auth === 'api_key' && (
        <div className="flex flex-col gap-2">
          <Label htmlFor="conn-apikey-header">Header 名称</Label>
          <Input
            id="conn-apikey-header"
            autoCorrect="off"
            autoCapitalize="none"
            spellCheck={false}
            disabled={disabled}
            placeholder="X-API-Key"
            aria-invalid={Boolean(errors.apiKeyHeader)}
            {...register('apiKeyHeader')}
          />
          {errors.apiKeyHeader && (
            <p className="text-xs text-destructive">{errors.apiKeyHeader.message}</p>
          )}
        </div>
      )}

      {auth !== 'none' && (
        <div className="flex flex-col gap-2">
          <Label htmlFor="conn-secret">{auth === 'bearer' ? 'Bearer Token' : 'API Key'}</Label>
          <SecretInput
            id="conn-secret"
            disabled={disabled}
            placeholder={secretPlaceholder}
            aria-invalid={Boolean(errors.secret)}
            {...register('secret')}
          />
          {errors.secret && <p className="text-xs text-destructive">{errors.secret.message}</p>}
        </div>
      )}

      <HeaderFields connection={connection} disabled={disabled} />

      {isAdmin && (
        <div className="flex flex-col gap-2">
          <FieldHint label="可见范围" hint="公开连接器对平台全员可见可用，无需逐人共享。" />
          <Controller
            control={control}
            name="visibility"
            render={({ field }) => (
              <RadioGroup
                disabled={disabled}
                value={field.value}
                onValueChange={(v) => handleVisibilityChange(v as Visibility)}
                className="flex flex-wrap gap-4 pt-1"
              >
                {visibilityOptions.map((option) => {
                  const id = `conn-visibility-${option.value}`;
                  return (
                    <Label key={option.value} htmlFor={id} className="cursor-pointer font-normal">
                      <RadioGroupItem id={id} value={option.value} />
                      <span>{option.label}</span>
                    </Label>
                  );
                })}
              </RadioGroup>
            )}
          />
        </div>
      )}

      {showShareCredentials && (
        <div className="flex flex-col gap-2">
          <FieldHint
            htmlFor="conn-share-credentials"
            label="共享连接凭据"
            hint="公开连接器未启用身份透传或个人绑定时，全员调用将复用此处配置的静态凭据。"
          />
          <Controller
            control={control}
            name="shareCredentials"
            render={({ field }) => (
              <div>
                <Switch
                  id="conn-share-credentials"
                  disabled={disabled}
                  checked={field.value}
                  onCheckedChange={(checked) => {
                    field.onChange(checked);
                    clearErrors('shareCredentials');
                  }}
                />
              </div>
            )}
          />
          {errors.shareCredentials && (
            <p className="text-xs text-destructive">{errors.shareCredentials.message}</p>
          )}
        </div>
      )}

      {isAdmin && (
        <div className="flex flex-col gap-2">
          <FieldHint
            htmlFor="conn-propagate-identity"
            label="调用者身份透传"
            hint="向远端服务注入平台签名的调用者身份请求头，须配置主密钥且不可与个人密钥模式同时开启；配对码与 OAuth 授权模式自动开启。"
          />
          <Controller
            control={control}
            name="propagateUserIdentity"
            render={({ field }) => (
              <div>
                <Switch
                  id="conn-propagate-identity"
                  disabled={disabled || propagateLocked}
                  checked={field.value}
                  onCheckedChange={handlePropagateChange}
                />
              </div>
            )}
          />
          {errors.propagateUserIdentity && (
            <p className="text-xs text-destructive">{errors.propagateUserIdentity.message}</p>
          )}
        </div>
      )}

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor="conn-binding-mode"
          label="个人绑定方式"
          hint={
            isAdmin
              ? '免绑定直接可用；配对码或 OAuth 授权通过远端服务关联个人账号；个人密钥由每位调用者各自保管凭据。'
              : '免绑定直接可用；选择“个人密钥”时，每位调用者需各自配置个人凭据。'
          }
        />
        <Controller
          control={control}
          name="userBindingMode"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value}
              items={adminBindingOptions}
              onValueChange={(v) => v && handleBindingModeChange(v as McpUserBindingMode)}
            >
              <SelectTrigger
                id="conn-binding-mode"
                className="w-full"
                aria-invalid={Boolean(errors.userBindingMode)}
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {bindingOptions.map((option) => (
                  <SelectItem key={option.value} value={option.value}>
                    {option.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
        {errors.userBindingMode && (
          <p className="text-xs text-destructive">{errors.userBindingMode.message}</p>
        )}
      </div>

      {isAdmin && isRemoteBindingMode(userBindingMode) && (
        <div className="flex flex-col gap-2">
          <FieldHint
            htmlFor="conn-binding-url"
            label="绑定地址"
            hint="远端个人绑定委托基地址，平台将向该地址查询绑定状态、生成配对码或发起 OAuth 授权。"
          />
          <Input
            id="conn-binding-url"
            type="url"
            autoCorrect="off"
            autoCapitalize="none"
            spellCheck={false}
            disabled={disabled}
            placeholder="https://example.com/binding"
            aria-invalid={Boolean(errors.bindingUrl)}
            {...register('bindingUrl')}
          />
          {errors.bindingUrl && (
            <p className="text-xs text-destructive">{errors.bindingUrl.message}</p>
          )}
        </div>
      )}

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor="conn-approval"
          label="调用审批"
          hint="选“无需审批”时，写操作仍受平台幂等策略保护。"
        />
        <Controller
          control={control}
          name="approvalMode"
          render={({ field }) => (
            <Select
              disabled={disabled}
              value={field.value}
              items={approvalOptions}
              onValueChange={(v) => v && field.onChange(v as ConnectionApprovalMode)}
            >
              <SelectTrigger id="conn-approval" className="w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {approvalOptions.map((option) => (
                  <SelectItem key={option.value} value={option.value}>
                    {option.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
      </div>

      <div className="flex flex-col gap-2">
        <FieldHint
          htmlFor="conn-stateful"
          label="有状态连接"
          hint="远端服务需要在单轮执行内维持长连接状态时开启（如浏览器自动化）。"
        />
        <Controller
          control={control}
          name="stateful"
          render={({ field }) => (
            <div>
              <Switch
                id="conn-stateful"
                disabled={disabled}
                checked={field.value}
                onCheckedChange={field.onChange}
              />
            </div>
          )}
        />
      </div>

      {connection && (
        <div className="flex flex-col gap-2">
          <FieldHint
            htmlFor="conn-enabled"
            label="启用"
            hint="停用后，其下工具都不能调用，进行中的调用会被取消。"
          />
          <Controller
            control={control}
            name="enabled"
            render={({ field }) => (
              <div>
                <Switch
                  id="conn-enabled"
                  disabled={disabled}
                  checked={Boolean(field.value)}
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

function HeaderFields({
  connection,
  disabled,
}: {
  connection?: McpConnection;
  disabled?: boolean;
}) {
  const { control } = useFormContext<ConnectionValues>();
  const { fields, append, remove } = useFieldArray({ control, name: 'headers' });
  const headers = useWatch({ control, name: 'headers' }) ?? [];
  const plainChanged = plainHeadersChanged(headers, connection);

  return (
    <div className="flex flex-col gap-2">
      <Label>额外 Headers</Label>
      <div className="flex flex-col gap-2">
        {fields.map((field, index) => (
          <HeaderRow
            key={field.id}
            index={index}
            plainChanged={plainChanged}
            disabled={Boolean(disabled)}
            onRemove={() => remove(index)}
          />
        ))}
        <div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={disabled || fields.length >= MAX_HEADERS}
            onClick={() => append({ name: '', value: '' })}
          >
            <Plus className="size-3.5" />
            添加 Header
          </Button>
        </div>
      </div>
    </div>
  );
}

interface HeaderRowProps {
  index: number;
  plainChanged: boolean;
  disabled: boolean;
  onRemove: () => void;
}

function HeaderRow({ index, plainChanged, disabled, onRemove }: HeaderRowProps) {
  const {
    control,
    register,
    formState: { errors },
  } = useFormContext<ConnectionValues>();
  const saved = useWatch({ control, name: `headers.${index}.saved` });
  const keep = saved === 'secret' || (saved === 'plain' && !plainChanged);
  const rowError = errors.headers?.[index];

  return (
    <div className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] items-start gap-2">
      <div className="flex flex-col gap-1">
        <Input
          placeholder="名称，如 X-Tenant"
          autoCorrect="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled || Boolean(saved)}
          aria-invalid={Boolean(rowError?.name)}
          {...register(`headers.${index}.name`)}
        />
        {rowError?.name && <p className="text-xs text-destructive">{rowError.name.message}</p>}
      </div>
      <div className="flex flex-col gap-1">
        <SecretInput
          disabled={disabled}
          placeholder={keep ? '留空保持不变' : '值'}
          aria-invalid={Boolean(rowError?.value)}
          {...register(`headers.${index}.value`)}
        />
        {rowError?.value && <p className="text-xs text-destructive">{rowError.value.message}</p>}
      </div>
      <Button
        type="button"
        variant="ghost"
        size="icon"
        disabled={disabled}
        onClick={onRemove}
        aria-label="移除"
      >
        <Trash2 className="size-4 text-muted-foreground" />
      </Button>
    </div>
  );
}

export function SecretInput({ className, disabled, ...props }: ComponentProps<typeof Input>) {
  const [visible, setVisible] = useState(false);
  return (
    <div className="relative">
      <Input
        type={visible ? 'text' : 'password'}
        autoComplete="new-password"
        autoCorrect="off"
        autoCapitalize="none"
        spellCheck={false}
        disabled={disabled}
        className={className ? `pr-9 ${className}` : 'pr-9'}
        {...props}
      />
      <button
        type="button"
        disabled={disabled}
        onClick={() => setVisible((v) => !v)}
        aria-pressed={visible}
        aria-label={visible ? '隐藏密钥' : '显示密钥'}
        className="absolute inset-y-0 right-2 flex cursor-pointer items-center text-muted-foreground transition-colors hover:text-foreground disabled:pointer-events-none disabled:opacity-50"
      >
        {visible ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
      </button>
    </div>
  );
}
