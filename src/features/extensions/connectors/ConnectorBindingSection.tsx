import { zodResolver } from '@hookform/resolvers/zod';
import {
  AlertTriangle,
  Clock,
  ExternalLink,
  KeyRound,
  Link2Off,
  Plus,
  QrCode,
  RefreshCw,
  Trash2,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import { useFieldArray, useForm, useWatch } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import type {
  McpConnection,
  McpUserBindingStatus,
  McpUserSecretUpdateInput,
} from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button, buttonVariants } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { FieldHint } from '../ExtensionsLayout';
import { SecretInput } from './ConnectionFields';
import {
  bindingModeOf,
  headerKey,
  headerNameError,
  MAX_HEADERS,
  USER_BINDING_MODE_LABELS,
  validateSecretValue,
} from './connector';
import {
  formatCountdown,
  PairingCodeDialog,
  useExpiryCountdown,
  type BindingStartSession,
} from './PairingCodeDialog';
import {
  useConnectorBinding,
  useSaveUserSecret,
  useStartConnectorBinding,
  useUnbindConnector,
} from './queries';

interface Props {
  connection: McpConnection;
  /** 仅当“个人绑定”页签处于激活态时触发远端状态查询。 */
  active: boolean;
}

/** 仅对 user_binding_mode !== 'none' 的连接器渲染个人绑定交互区。 */
export function ConnectorBindingSection({ connection, active }: Props) {
  const mode = bindingModeOf(connection);
  if (mode === 'pairing_code') {
    return <PairingCodeBinding connection={connection} active={active} />;
  }
  if (mode === 'oauth_redirect') {
    return <OAuthRedirectBinding connection={connection} active={active} />;
  }
  if (mode === 'user_secret') {
    return <UserSecretBinding connection={connection} active={active} />;
  }
  return null;
}

function StatusBadge({
  tone,
  children,
}: {
  tone: 'success' | 'warning' | 'muted';
  children: string;
}) {
  return (
    <Badge
      variant="outline"
      className={cn(
        'font-normal',
        tone === 'success' &&
          'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
        tone === 'warning' &&
          'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
        tone === 'muted' && 'border-border bg-muted text-muted-foreground',
      )}
    >
      {children}
    </Badge>
  );
}

function bindingStatusBadge(status: McpUserBindingStatus) {
  if (status.mode === 'pairing_code') {
    if (!status.bound) return <StatusBadge tone="muted">未绑定</StatusBadge>;
    if (status.online === true) return <StatusBadge tone="success">已连接</StatusBadge>;
    if (status.online === false) return <StatusBadge tone="warning">离线</StatusBadge>;
    return <StatusBadge tone="success">已绑定</StatusBadge>;
  }
  if (status.mode === 'oauth_redirect') {
    if (!status.bound) return <StatusBadge tone="muted">未授权</StatusBadge>;
    if (status.online === false) return <StatusBadge tone="warning">已授权 · 离线</StatusBadge>;
    return <StatusBadge tone="success">已授权</StatusBadge>;
  }
  if (status.bound) return <StatusBadge tone="success">已配置</StatusBadge>;
  if (status.has_user_credentials) return <StatusBadge tone="warning">待补充主密钥</StatusBadge>;
  return <StatusBadge tone="muted">未配置</StatusBadge>;
}

function BindingSkeleton() {
  return (
    <div className="flex flex-col gap-4">
      <Skeleton className="h-24 w-full rounded-md" />
      <div className="flex gap-2">
        <Skeleton className="h-9 w-28" />
        <Skeleton className="h-9 w-24" />
      </div>
    </div>
  );
}

function BindingErrorAlert({
  message,
  onRetry,
  retrying,
}: {
  message: string;
  onRetry: () => void;
  retrying: boolean;
}) {
  return (
    <Alert className="items-center border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-foreground">
      <AlertTriangle className="text-[var(--nw-error)]" />
      <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
        <AlertTitle className="col-start-auto line-clamp-none">{message}</AlertTitle>
        <Button type="button" size="xs" variant="outline" disabled={retrying} onClick={onRetry}>
          重试
        </Button>
      </div>
    </Alert>
  );
}

function PairingCodeBinding({ connection, active }: Props) {
  const binding = useConnectorBinding(connection.id, active);
  const start = useStartConnectorBinding(connection.id);
  const unbind = useUnbindConnector(connection.id);
  const [dialogOpen, setDialogOpen] = useState(false);
  const [session, setSession] = useState<BindingStartSession>();
  const [boundBeforeStart, setBoundBeforeStart] = useState(false);

  const status = binding.data;
  const newlyBound = dialogOpen && !boundBeforeStart && Boolean(status?.bound);

  // 配对码弹窗打开且尚未完成绑定时低频轮询状态；出错或关闭后自动停止
  useEffect(() => {
    if (!dialogOpen || newlyBound || !session) return;
    const deadline = session.data.expires_at
      ? Date.parse(session.data.expires_at)
      : session.data.expires_in
        ? session.issuedAt + session.data.expires_in * 1000
        : null;
    const id = window.setInterval(() => {
      if (deadline && !Number.isNaN(deadline) && Date.now() >= deadline) {
        window.clearInterval(id);
        return;
      }
      void binding.refetch();
    }, 4000);
    return () => window.clearInterval(id);
  }, [dialogOpen, newlyBound, session, binding]);

  const generateCode = async () => {
    try {
      setBoundBeforeStart(Boolean(status?.bound));
      const data = await start.mutateAsync({});
      setSession({ data, issuedAt: Date.now() });
      setDialogOpen(true);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '生成配对码失败');
    }
  };

  const handleUnbind = () =>
    confirmDialog({
      title: `解除“${connection.name}”的个人绑定？`,
      description: '解除后将断开当前账号在该连接器上的个人关联，进行中的相关任务会被取消。',
      confirmText: '解除绑定',
      destructive: true,
      onConfirm: async () => {
        try {
          await unbind.mutateAsync();
          toast.success('已解除个人绑定');
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '解除绑定失败');
          throw error;
        }
      },
    });

  const infoItems: InfoItem[] = status
    ? [
        { key: 'mode', label: '绑定方式', value: USER_BINDING_MODE_LABELS.pairing_code },
        { key: 'status', label: '连接状态', value: bindingStatusBadge(status) },
        ...(status.account_label
          ? [{ key: 'account', label: '已绑定账号 / 设备', value: status.account_label }]
          : []),
        ...(status.expires_at
          ? [{ key: 'expires', label: '凭据有效期至', value: formatTime(status.expires_at) }]
          : []),
      ]
    : [];

  return (
    <section className="flex flex-col gap-4">
      {!connection.enabled && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none">连接器已停用，启用后才能生成配对码</AlertTitle>
        </Alert>
      )}

      {binding.isPending ? (
        <BindingSkeleton />
      ) : (
        <>
          {binding.isError ? (
            <BindingErrorAlert
              message={binding.error instanceof Error ? binding.error.message : '查询绑定状态失败'}
              retrying={binding.isFetching}
              onRetry={() => void binding.refetch()}
            />
          ) : (
            <InfoPanel items={infoItems} />
          )}

          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              disabled={!connection.enabled}
              loading={start.isPending}
              onClick={() => void generateCode()}
            >
              {!start.isPending && <QrCode className="size-4" />}
              {status?.bound ? '重新生成配对码' : '生成配对码'}
            </Button>

            <Button
              type="button"
              variant="outline"
              disabled={binding.isFetching}
              onClick={() => void binding.refetch()}
            >
              <RefreshCw
                className={cn(
                  'size-4',
                  binding.isFetching && 'animate-spin motion-reduce:animate-none',
                )}
              />
              刷新状态
            </Button>

            {status?.bound && (
              <Button
                type="button"
                variant="outline"
                className="text-destructive hover:text-destructive"
                loading={unbind.isPending}
                onClick={() => void handleUnbind()}
              >
                {!unbind.isPending && <Link2Off className="size-4" />}
                解除绑定
              </Button>
            )}
          </div>
        </>
      )}

      <PairingCodeDialog
        open={dialogOpen}
        onOpenChange={setDialogOpen}
        connectionName={connection.name}
        session={session}
        newlyBound={newlyBound}
        accountLabel={status?.account_label}
        refreshing={binding.isFetching}
        regenerating={start.isPending}
        onRefresh={() => void binding.refetch()}
        onRegenerate={() => void generateCode()}
      />
    </section>
  );
}

function OAuthRedirectBinding({ connection, active }: Props) {
  const binding = useConnectorBinding(connection.id, active);
  const start = useStartConnectorBinding(connection.id);
  const unbind = useUnbindConnector(connection.id);
  const [authSession, setAuthSession] = useState<BindingStartSession>();

  const status = binding.data;
  const remaining = useExpiryCountdown(
    authSession?.data.expires_at,
    authSession?.data.expires_in,
    authSession?.issuedAt,
  );
  const expired = remaining !== null && remaining <= 0;

  // 用户在外部网页完成授权返回当前页签时自动刷新一次绑定状态
  useEffect(() => {
    if (!authSession || !active) return;
    const onFocus = () => {
      void binding.refetch();
    };
    window.addEventListener('focus', onFocus);
    return () => window.removeEventListener('focus', onFocus);
  }, [authSession, active, binding]);

  const startAuthorize = async () => {
    try {
      const redirectUri = `${window.location.origin}${window.location.pathname}${window.location.search}`;
      const data = await start.mutateAsync({ redirect_uri: redirectUri });
      setAuthSession({ data, issuedAt: Date.now() });
      if (data.authorize_url) {
        const opened = window.open(data.authorize_url, '_blank', 'noopener,noreferrer');
        if (!opened) {
          toast.info('浏览器拦截了新窗口，请点击下方“打开授权页面”继续');
        }
      }
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '发起 OAuth 授权失败');
    }
  };

  const handleUnbind = () =>
    confirmDialog({
      title: `解除“${connection.name}”的 OAuth 授权？`,
      description: '解除后将撤销当前账号在该连接器上的个人授权，进行中的相关任务会被取消。',
      confirmText: '解除绑定',
      destructive: true,
      onConfirm: async () => {
        try {
          await unbind.mutateAsync();
          setAuthSession(undefined);
          toast.success('已解除个人绑定');
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '解除绑定失败');
          throw error;
        }
      },
    });

  const infoItems: InfoItem[] = status
    ? [
        { key: 'mode', label: '绑定方式', value: USER_BINDING_MODE_LABELS.oauth_redirect },
        { key: 'status', label: '绑定状态', value: bindingStatusBadge(status) },
        ...(status.account_label
          ? [{ key: 'account', label: '已绑定账号', value: status.account_label }]
          : []),
        ...(status.expires_at
          ? [{ key: 'expires', label: '授权有效期至', value: formatTime(status.expires_at) }]
          : []),
      ]
    : [];

  return (
    <section className="flex flex-col gap-4">
      {!connection.enabled && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none">
            连接器已停用，启用后才能发起 OAuth 授权
          </AlertTitle>
        </Alert>
      )}

      {binding.isPending ? (
        <BindingSkeleton />
      ) : (
        <>
          {binding.isError ? (
            <BindingErrorAlert
              message={binding.error instanceof Error ? binding.error.message : '查询绑定状态失败'}
              retrying={binding.isFetching}
              onRetry={() => void binding.refetch()}
            />
          ) : (
            <InfoPanel items={infoItems} />
          )}

          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              disabled={!connection.enabled}
              loading={start.isPending}
              onClick={() => void startAuthorize()}
            >
              {!start.isPending && <ExternalLink className="size-4" />}
              {status?.bound ? '重新授权' : '前往授权'}
            </Button>

            <Button
              type="button"
              variant="outline"
              disabled={binding.isFetching}
              onClick={() => void binding.refetch()}
            >
              <RefreshCw
                className={cn(
                  'size-4',
                  binding.isFetching && 'animate-spin motion-reduce:animate-none',
                )}
              />
              刷新状态
            </Button>

            {status?.bound && (
              <Button
                type="button"
                variant="outline"
                className="text-destructive hover:text-destructive"
                loading={unbind.isPending}
                onClick={() => void handleUnbind()}
              >
                {!unbind.isPending && <Link2Off className="size-4" />}
                解除绑定
              </Button>
            )}
          </div>

          {authSession?.data.authorize_url && (
            <div className="flex flex-col gap-3 rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 p-4">
              <div className="flex items-center justify-between gap-2">
                <span className="text-sm font-medium text-foreground">授权链接已生成</span>
                {remaining !== null &&
                  (expired ? (
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] font-normal text-[var(--nw-error)]"
                    >
                      已过期
                    </Badge>
                  ) : (
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-primary-border)] bg-background font-normal text-[var(--nw-type-accent)] tabular-nums"
                    >
                      <Clock className="size-3" />
                      剩余 {formatCountdown(remaining)}
                    </Badge>
                  ))}
              </div>

              {authSession.data.instruction && (
                <p className="text-sm leading-relaxed whitespace-pre-line text-foreground">
                  {authSession.data.instruction}
                </p>
              )}

              <div className="flex flex-wrap items-center gap-2">
                {!expired && (
                  <a
                    href={authSession.data.authorize_url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className={buttonVariants({ variant: 'default', size: 'sm' })}
                  >
                    <ExternalLink className="size-3.5" />
                    打开授权页面
                  </a>
                )}
                {!expired && (
                  <CopyActionButton text={authSession.data.authorize_url} label="复制授权链接" />
                )}
              </div>
            </div>
          )}
        </>
      )}
    </section>
  );
}

interface UserSecretHeaderRow {
  name: string;
  value?: string;
  saved?: boolean;
}

interface UserSecretFormValues {
  secret?: string;
  headers: UserSecretHeaderRow[];
}

const HEADER_VALUE_ASCII = /^[\x20-\x7E]*$/;

function buildUserSecretSchema(apiKeyHeader?: string) {
  return z
    .object({
      secret: z.string().optional(),
      headers: z.array(
        z.object({
          name: z.string(),
          value: z.string().optional(),
          saved: z.boolean().optional(),
        }),
      ),
    })
    .superRefine((values, ctx) => {
      const trimmedSecret = values.secret?.trim() ?? '';
      if (trimmedSecret) {
        const err = validateSecretValue(trimmedSecret);
        if (err) ctx.addIssue({ code: 'custom', path: ['secret'], message: err });
      }

      values.headers.forEach((row, index) => {
        const trimmedName = row.name.trim();
        if (!trimmedName) {
          ctx.addIssue({ code: 'custom', path: ['headers', index, 'name'], message: '请输入名称' });
        } else {
          const others = values.headers.filter((_, i) => i !== index).map((h) => h.name ?? '');
          const err = headerNameError(row.name, others, apiKeyHeader);
          if (err) ctx.addIssue({ code: 'custom', path: ['headers', index, 'name'], message: err });
        }

        if (!row.saved && !row.value?.trim()) {
          ctx.addIssue({ code: 'custom', path: ['headers', index, 'value'], message: '请输入值' });
        }
        if (row.value) {
          if (!HEADER_VALUE_ASCII.test(row.value)) {
            ctx.addIssue({
              code: 'custom',
              path: ['headers', index, 'value'],
              message: '仅支持英文字母、数字和符号',
            });
          } else if (new TextEncoder().encode(row.value).length > 4096) {
            ctx.addIssue({ code: 'custom', path: ['headers', index, 'value'], message: '值过长' });
          }
        }
      });
    });
}

function UserSecretBinding({ connection, active }: Props) {
  const binding = useConnectorBinding(connection.id, active);

  if (binding.isPending) {
    return <BindingSkeleton />;
  }

  if (binding.isError) {
    return (
      <BindingErrorAlert
        message={binding.error instanceof Error ? binding.error.message : '查询个人凭据状态失败'}
        retrying={binding.isFetching}
        onRetry={() => void binding.refetch()}
      />
    );
  }

  const status = binding.data!;
  const savedHeaderNames = status.sensitive_header_names ?? [];
  const formKey = `${status.bound}:${status.has_user_credentials}:${savedHeaderNames.join(',')}`;

  return <UserSecretForm key={formKey} connection={connection} status={status} />;
}

function UserSecretForm({
  connection,
  status,
}: {
  connection: McpConnection;
  status: McpUserBindingStatus;
}) {
  const saveSecret = useSaveUserSecret(connection.id);
  const unbind = useUnbindConnector(connection.id);
  const savedHeaderNames = status.sensitive_header_names ?? [];
  const canEdit = connection.can_edit !== false;
  const knownAuthType = canEdit ? connection.auth_type : undefined;
  const hidePrimarySecret = canEdit && knownAuthType === 'none';
  const apiKeyHeader =
    canEdit && knownAuthType === 'api_key' ? (connection.api_key_header ?? undefined) : undefined;

  const form = useForm<UserSecretFormValues>({
    resolver: zodResolver(buildUserSecretSchema(apiKeyHeader)),
    defaultValues: {
      secret: '',
      headers: savedHeaderNames.map((name) => ({ name, value: '', saved: true })),
    },
  });
  const { fields, append, remove } = useFieldArray({ control: form.control, name: 'headers' });
  const watchedHeaders = useWatch({ control: form.control, name: 'headers' }) ?? [];
  const busy = saveSecret.isPending || unbind.isPending;

  const secretLabel =
    knownAuthType === 'bearer'
      ? '个人 Bearer Token'
      : knownAuthType === 'api_key'
        ? `个人 API Key${apiKeyHeader ? `（${apiKeyHeader}）` : ''}`
        : null;

  const onSubmit = async (values: UserSecretFormValues) => {
    const payload: McpUserSecretUpdateInput = { clear_credentials: false };
    const trimmedSecret = values.secret?.trim() ?? '';
    if (!hidePrimarySecret && trimmedSecret) {
      payload.secret = trimmedSecret;
    }

    const headerPatch: Record<string, string | null> = {};
    for (const row of values.headers) {
      if (row.value) {
        headerPatch[headerKey(row.name)] = row.value;
      }
    }
    const kept = new Set(values.headers.map((row) => headerKey(row.name)));
    for (const existing of savedHeaderNames) {
      if (!kept.has(existing)) {
        headerPatch[existing] = null;
      }
    }
    if (Object.keys(headerPatch).length > 0) {
      payload.sensitive_headers = headerPatch;
    }

    if (payload.secret === undefined && payload.sensitive_headers === undefined) {
      toast.info('没有需要保存的修改');
      return;
    }

    try {
      await saveSecret.mutateAsync(payload);
      toast.success('个人凭据已保存');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '保存个人凭据失败');
    }
  };

  const handleClear = () =>
    confirmDialog({
      title: `清除“${connection.name}”的个人凭据？`,
      description: '将清除你在此连接器保存的个人密钥与敏感请求头，进行中的相关任务会被取消。',
      confirmText: '清除凭据',
      destructive: true,
      onConfirm: async () => {
        try {
          await unbind.mutateAsync();
          toast.success('已清除个人凭据');
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '清除个人凭据失败');
          throw error;
        }
      },
    });

  const infoItems: InfoItem[] = [
    { key: 'mode', label: '绑定方式', value: USER_BINDING_MODE_LABELS.user_secret },
    { key: 'status', label: '配置状态', value: bindingStatusBadge(status) },
    ...(savedHeaderNames.length > 0
      ? [
          {
            key: 'headers',
            label: '已保存敏感请求头',
            value: <span className="font-mono text-xs">{savedHeaderNames.join('、')}</span>,
          },
        ]
      : []),
  ];

  return (
    <section className="flex flex-col gap-4">
      {!connection.enabled && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none">连接器当前已停用</AlertTitle>
        </Alert>
      )}

      <InfoPanel items={infoItems} />

      <form onSubmit={form.handleSubmit(onSubmit)} className="flex flex-col gap-4">
        {!hidePrimarySecret && (
          <div className="flex flex-col gap-2">
            {secretLabel ? (
              <Label htmlFor="user-binding-secret">{secretLabel}</Label>
            ) : (
              <FieldHint
                htmlFor="user-binding-secret"
                label="个人主密钥"
                hint="用于连接器鉴权的个人 Bearer Token 或 API Key；若仅通过请求头鉴权可留空。"
              />
            )}
            <SecretInput
              id="user-binding-secret"
              disabled={busy}
              placeholder={status.bound ? '留空保持不变' : '请输入个人密钥'}
              aria-invalid={Boolean(form.formState.errors.secret)}
              {...form.register('secret')}
            />
            {form.formState.errors.secret && (
              <p className="text-xs text-destructive">{form.formState.errors.secret.message}</p>
            )}
          </div>
        )}

        <div className="flex flex-col gap-2">
          <Label>个人敏感请求头</Label>
          <div className="flex flex-col gap-2">
            {fields.map((field, index) => {
              const saved = Boolean(watchedHeaders[index]?.saved);
              const rowError = form.formState.errors.headers?.[index];
              return (
                <div
                  key={field.id}
                  className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] items-start gap-2"
                >
                  <div className="flex flex-col gap-1">
                    <Input
                      placeholder="名称，如 X-User-Token"
                      autoCorrect="off"
                      autoCapitalize="none"
                      spellCheck={false}
                      disabled={busy || saved}
                      aria-invalid={Boolean(rowError?.name)}
                      {...form.register(`headers.${index}.name`)}
                    />
                    {rowError?.name && (
                      <p className="text-xs text-destructive">{rowError.name.message}</p>
                    )}
                  </div>
                  <div className="flex flex-col gap-1">
                    <SecretInput
                      disabled={busy}
                      placeholder={saved ? '留空保持不变' : '值'}
                      aria-invalid={Boolean(rowError?.value)}
                      {...form.register(`headers.${index}.value`)}
                    />
                    {rowError?.value && (
                      <p className="text-xs text-destructive">{rowError.value.message}</p>
                    )}
                  </div>
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon"
                    disabled={busy}
                    onClick={() => remove(index)}
                    aria-label="移除"
                  >
                    <Trash2 className="size-4 text-muted-foreground" />
                  </Button>
                </div>
              );
            })}
            <div>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={busy || fields.length >= MAX_HEADERS}
                onClick={() => append({ name: '', value: '' })}
              >
                <Plus className="size-3.5" />
                添加请求头
              </Button>
            </div>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2 pt-1">
          <Button type="submit" loading={saveSecret.isPending} disabled={unbind.isPending}>
            {!saveSecret.isPending && <KeyRound className="size-4" />}
            保存个人凭据
          </Button>
          {(status.has_user_credentials || status.bound) && (
            <Button
              type="button"
              variant="outline"
              className="text-destructive hover:text-destructive"
              loading={unbind.isPending}
              disabled={saveSecret.isPending}
              onClick={() => void handleClear()}
            >
              {!unbind.isPending && <Link2Off className="size-4" />}
              清除个人凭据
            </Button>
          )}
        </div>
      </form>
    </section>
  );
}
