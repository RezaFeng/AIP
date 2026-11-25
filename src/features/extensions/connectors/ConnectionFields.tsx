import { Eye, EyeOff, Plus, Trash2 } from 'lucide-react';
import { useState, type ComponentProps } from 'react';
import { Controller, useFieldArray, useFormContext, useWatch } from 'react-hook-form';
import { z } from 'zod';
import type { McpConnection } from '@/api/extensions';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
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
  hasCredentials,
  headerNameError,
  needsSecret,
  plainHeadersChanged,
  type ConnectionValues,
} from './connector';

const authOptions = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
  { value: 'api_key', label: 'API Key' },
] as const;

/** 连接默认审批方式；工具可单独覆盖。未验收幂等契约的写操作无论如何都需审批。 */
const approvalOptions = [
  { value: 'writes', label: '写操作需审批' },
  { value: 'always', label: '全部需审批' },
  { value: 'never', label: '无需审批' },
] as const;

/** 后端合计最多 16 个额外 Header。 */
const MAX_HEADERS = 16;

const ASCII_PRINTABLE = /^[\x20-\x7E]*$/;

export function buildConnectionSchema(connection?: McpConnection) {
  return z
    .object({
      name: z.string().trim().min(1, '请输入名称').max(64, '最多 64 个字'),
      url: z
        .string()
        .trim()
        .min(1, '请输入 MCP URL')
        .url('地址格式不正确')
        .regex(/^https?:\/\//i, '仅支持 HTTP 或 HTTPS 地址'),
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
      visibility: z.enum(['private', 'public']),
      shareCredentials: z.boolean().optional(),
      enabled: z.boolean().optional(),
    })
    .superRefine((values, ctx) => {
      if (values.auth === 'api_key') {
        const header = values.apiKeyHeader?.trim() ?? '';
        if (!header) {
          ctx.addIssue({ code: 'custom', path: ['apiKeyHeader'], message: '请输入 Header 名称' });
        } else {
          const err = headerNameError(header, []);
          if (err) ctx.addIssue({ code: 'custom', path: ['apiKeyHeader'], message: err });
        }
      }

      if (needsSecret(values.auth, connection) && !values.secret?.trim()) {
        ctx.addIssue({ code: 'custom', path: ['secret'], message: '请输入密钥' });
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
          } else if (header.value.length > 4096) {
            ctx.addIssue({ code: 'custom', path: ['headers', index, 'value'], message: '值过长' });
          }
        }
      });

      if (
        values.visibility === 'public' &&
        hasCredentials({ auth: values.auth, headers: values.headers }) &&
        !values.shareCredentials
      ) {
        ctx.addIssue({
          code: 'custom',
          path: ['shareCredentials'],
          message: '公开带凭据的连接器，需允许他人使用你的凭据',
        });
      }
    });
}

interface Props {
  /** 编辑已有连接器时传入：已保存的密钥、Header 可留空保持不变，并可整体启停。 */
  connection?: McpConnection;
  disabled?: boolean;
}

/** 连接器的连接配置字段，添加与编辑共用（须放在 FormProvider 中）。 */
export function ConnectionFields({ connection, disabled = false }: Props) {
  const {
    control,
    register,
    formState: { errors },
  } = useFormContext<ConnectionValues>();
  const auth = useWatch({ control, name: 'auth' });
  const headers = useWatch({ control, name: 'headers' }) ?? [];
  const visibility = useWatch({ control, name: 'visibility' });
  const enabled = useWatch({ control, name: 'enabled' });
  const secretRequired = needsSecret(auth, connection);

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
        <Label htmlFor="conn-url">MCP URL</Label>
        <Input
          id="conn-url"
          disabled={disabled}
          placeholder="https://example.com/mcp"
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
              onValueChange={(v) => v && field.onChange(v)}
            >
              <SelectTrigger id="conn-auth" className="w-full">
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
      </div>

      {auth === 'api_key' && (
        <div className="flex flex-col gap-2">
          <Label htmlFor="conn-apikey-header">Header 名称</Label>
          <Input
            id="conn-apikey-header"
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
            placeholder={secretRequired ? undefined : '留空保持不变'}
            aria-invalid={Boolean(errors.secret)}
            {...register('secret')}
          />
          {errors.secret && <p className="text-xs text-destructive">{errors.secret.message}</p>}
        </div>
      )}

      <HeaderFields connection={connection} disabled={disabled} />

      <div className="flex flex-col gap-2">
        <FieldHint
          label="调用审批"
          hint="选“无需审批”时，写操作仍需审批（已验收幂等契约的除外）；可在工具页为单个工具单独设置。"
        />
        <Controller
          control={control}
          name="approvalMode"
          render={({ field }) => (
            <RadioGroup
              disabled={disabled}
              value={field.value}
              onValueChange={field.onChange}
              className="flex flex-wrap gap-4 pt-1"
            >
              {approvalOptions.map((option) => {
                const id = `conn-approval-${option.value}`;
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

      {/* 停用的连接器不能保存工具设置，重新启用后再调整可见范围 */}
      <div className="flex flex-col gap-2">
        <Label>可见范围</Label>
        <Controller
          control={control}
          name="visibility"
          render={({ field }) => (
            <RadioGroup
              disabled={disabled || enabled === false}
              value={field.value}
              onValueChange={field.onChange}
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

      {visibility === 'public' && hasCredentials({ auth, headers }) && (
        <div className="flex flex-col gap-1.5">
          <Controller
            control={control}
            name="shareCredentials"
            render={({ field }) => (
              <Label className="cursor-pointer font-normal">
                <Checkbox
                  disabled={disabled}
                  checked={Boolean(field.value)}
                  onCheckedChange={(checked) => field.onChange(checked === true)}
                />
                <span>允许他人使用我的凭据调用这些工具</span>
              </Label>
            )}
          />
          {errors.shareCredentials && (
            <p className="text-xs text-destructive">{errors.shareCredentials.message}</p>
          )}
        </div>
      )}
    </div>
  );
}

/**
 * 额外 Header：新增的按敏感信息保存，值不回显；已保存的项名称不可改，值留空保持不变。
 * 普通 Header（由其他客户端保存）只能整体替换：修改其中任一项时须重填全部普通 Header 的值。
 */
function HeaderFields({ connection, disabled }: Props) {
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
  /** 普通 Header 有修改：已保存的普通 Header 须重填值。 */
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

function SecretInput({ className, disabled, ...props }: ComponentProps<typeof Input>) {
  const [visible, setVisible] = useState(false);
  return (
    <div className="relative">
      <Input
        type={visible ? 'text' : 'password'}
        autoComplete="new-password"
        disabled={disabled}
        className={className ? `pr-9 ${className}` : 'pr-9'}
        {...props}
      />
      <button
        type="button"
        disabled={disabled}
        onClick={() => setVisible((v) => !v)}
        aria-label={visible ? '隐藏密钥' : '显示密钥'}
        className="absolute inset-y-0 right-2 flex cursor-pointer items-center text-muted-foreground transition-colors hover:text-foreground disabled:pointer-events-none disabled:opacity-50"
      >
        {visible ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
      </button>
    </div>
  );
}
