import { KeyRound, RefreshCw, ShieldCheck, Trash2 } from 'lucide-react';
import type { Automation } from '@/api/automations';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { InfoPanel } from '@/components/InfoPanel';
import { Button } from '@/components/ui/button';
import { buildWebhookUrl } from './schedule';

/** 自动任务 Webhook 回调配置与密钥轮换区块，供规则表单与协作群详情共用。 */
export function WebhookInfoSection({
  webhook,
  disabled = false,
  rotating = false,
  compact = false,
  showAuthMeta = false,
  onRotate,
}: {
  webhook: NonNullable<Automation['webhook']>;
  disabled?: boolean;
  rotating?: boolean;
  compact?: boolean;
  showAuthMeta?: boolean;
  onRotate?: () => Promise<void>;
}) {
  const webhookUrl = buildWebhookUrl(webhook.callback_path);

  const handleRotate = async () => {
    if (!onRotate) return;
    if (webhook.has_secret) {
      const ok = await confirmDialog({
        title: '轮换 Webhook 密钥？',
        description: '生成新密钥后，旧密钥将立即失效，外部调用方需同步更新。',
        confirmText: '确认轮换',
        destructive: true,
      });
      if (!ok) return;
    }
    await onRotate();
  };

  const items = [
    {
      label: '回调地址',
      value: (
        <span className="inline-flex items-center justify-end gap-1.5 font-mono text-xs">
          <span className="break-all">{webhookUrl}</span>
          <CopyActionButton text={webhookUrl} label="复制回调地址" />
        </span>
      ),
    },
    ...(showAuthMeta
      ? [
          {
            label: '鉴权方式',
            value: webhook.auth_mode === 'hmac_sha256' ? 'HMAC-SHA256 签名' : 'Bearer Token',
          },
          {
            label: '鉴权请求头',
            value: <span className="font-mono">{webhook.header_name}</span>,
          },
        ]
      : []),
    {
      label: compact ? '当前密钥尾号' : '当前密钥',
      value: webhook.has_secret ? (
        <span className="font-mono text-xs">{webhook.secret_hint ?? '已配置'}</span>
      ) : (
        <span className="text-[var(--nw-warning-strong)]">尚未生成</span>
      ),
    },
  ];

  return (
    <div
      className={
        compact
          ? 'flex flex-col gap-2 rounded-xl border border-border bg-card p-3'
          : 'flex flex-col gap-3'
      }
    >
      <div className="flex items-center justify-between gap-2">
        <span
          className={
            compact
              ? 'text-xs font-semibold text-foreground'
              : 'inline-flex items-center gap-1.5 text-sm font-medium text-foreground'
          }
        >
          {!compact && <KeyRound className="size-4 text-muted-foreground" />}
          {compact ? 'Webhook 回调配置' : 'Webhook 回调接入'}
        </span>
        {onRotate && (
          <Button
            type="button"
            variant="outline"
            size={compact ? 'xs' : 'sm'}
            disabled={disabled}
            loading={rotating}
            onClick={() => void handleRotate()}
            className={compact ? 'h-6 gap-1' : undefined}
          >
            {compact ? <KeyRound className="size-3" /> : <RefreshCw className="size-3.5" />}
            {webhook.has_secret ? '轮换密钥' : '生成密钥'}
          </Button>
        )}
      </div>

      <InfoPanel className={compact ? 'text-xs' : undefined} items={items} />
    </div>
  );
}

/** 自动任务常驻免审批工具授权清单，供个人规则表单与协作群详情共用。 */
export function StandingGrantsSection({
  standingGrants,
  disabled = false,
  compact = false,
  showEmpty = false,
  busyKey,
  onRevoke,
}: {
  standingGrants: Automation['standing_grants'];
  disabled?: boolean;
  compact?: boolean;
  showEmpty?: boolean;
  busyKey?: string | null;
  onRevoke?: (toolId: number | null) => Promise<void>;
}) {
  const tools = standingGrants.tools ?? [];
  const hasAny = tools.length > 0 || standingGrants.mode !== 'ask';
  if (!hasAny && !showEmpty) return null;

  return (
    <div
      className={
        compact
          ? 'flex flex-col gap-2 rounded-xl border border-border bg-card p-3'
          : 'flex flex-col gap-3'
      }
    >
      <div className="flex items-center justify-between gap-2">
        <span
          className={
            compact
              ? 'text-xs font-semibold text-foreground'
              : 'inline-flex items-center gap-1.5 text-sm font-medium text-foreground'
          }
        >
          {!compact && <ShieldCheck className="size-4 text-[var(--nw-success)]" />}
          {compact ? `常驻放行授权 · ${tools.length} 项` : '常驻免审批工具'}
        </span>
        {onRevoke && (compact ? tools.length > 0 : hasAny) && (
          <Button
            type="button"
            variant="ghost"
            size={compact ? 'xs' : 'sm'}
            disabled={disabled}
            loading={busyKey === 'revoke:all'}
            className={
              compact
                ? 'h-6 text-[var(--nw-error)] hover:text-[var(--nw-error)]'
                : 'h-7 px-2 text-xs text-destructive hover:text-destructive'
            }
            onClick={() =>
              void confirmDialog({
                title: '撤销全部常驻授权？',
                description: '撤销后，该自动任务下次调用写操作工具时将重新等待审批。',
                confirmText: '全部撤销',
                destructive: true,
                onConfirm: () => onRevoke(null),
              })
            }
          >
            全部撤销
          </Button>
        )}
      </div>

      {tools.length === 0 ? (
        <div
          className={
            compact
              ? 'text-xs text-muted-foreground'
              : 'rounded-lg border border-border bg-card px-4 py-2.5 text-xs text-muted-foreground'
          }
        >
          {hasAny
            ? `当前策略模式：${standingGrants.mode === 'allow_all' ? '全部工具放行' : '按工具放行'}`
            : '暂无常驻放行工具'}
        </div>
      ) : (
        <div
          className={
            compact
              ? 'flex flex-col gap-2'
              : 'divide-y divide-border rounded-lg border border-border bg-card'
          }
        >
          {tools.map((tool, index) => (
            <div
              key={`${tool.tool_id ?? 'tool'}-${tool.remote_name ?? index}`}
              className={
                compact
                  ? 'flex items-center justify-between gap-2 rounded-lg bg-muted px-3 py-2'
                  : 'flex items-center justify-between gap-3 px-4 py-2.5'
              }
            >
              <div className="min-w-0">
                <div
                  className={
                    compact
                      ? 'truncate text-xs font-medium text-foreground'
                      : 'truncate text-sm text-foreground'
                  }
                >
                  {tool.name}
                </div>
                {tool.remote_name && tool.remote_name !== tool.name && (
                  <div
                    className={
                      compact
                        ? 'truncate text-[11px] text-muted-foreground'
                        : 'truncate font-mono text-xs text-muted-foreground'
                    }
                  >
                    {tool.remote_name}
                  </div>
                )}
              </div>
              {onRevoke && tool.tool_id != null && (
                <Button
                  type="button"
                  variant="ghost"
                  size={compact ? 'xs' : 'sm'}
                  disabled={disabled}
                  loading={busyKey === `revoke:${tool.tool_id}`}
                  className={
                    compact
                      ? 'shrink-0 text-[var(--nw-error)] hover:text-[var(--nw-error)]'
                      : 'h-7 px-2 text-xs text-muted-foreground hover:text-destructive'
                  }
                  onClick={() =>
                    void confirmDialog({
                      title: `撤销「${tool.name}」常驻授权？`,
                      confirmText: '撤销',
                      destructive: true,
                      onConfirm: () => onRevoke(tool.tool_id!),
                    })
                  }
                >
                  {!compact && <Trash2 className="size-3.5" />}
                  {compact ? '撤销授权' : '撤销'}
                </Button>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
