import { AlertTriangle } from 'lucide-react';
import type { AutomationWebhookConfig } from '@/api/automations';
import { CopyActionButton } from '@/components/CopyActionButton';
import { InfoPanel } from '@/components/InfoPanel';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { buildWebhookUrl } from './schedule';

export interface WebhookSecretPayload {
  automationName: string;
  webhook: AutomationWebhookConfig;
  secret: string;
  rotated?: boolean;
}

interface Props {
  payload: WebhookSecretPayload | null;
  onClose: () => void;
}

export function WebhookSecretDialog({ payload, onClose }: Props) {
  const fullUrl = payload ? buildWebhookUrl(payload.webhook.callback_path) : '';
  const isHmac = payload?.webhook.auth_mode === 'hmac_sha256';

  return (
    <Dialog open={Boolean(payload)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-[520px]">
        <DialogHeader>
          <DialogTitle>{payload?.rotated ? 'Webhook 密钥已轮换' : 'Webhook 回调密钥'}</DialogTitle>
          <DialogDescription className="sr-only">
            保存自动任务 Webhook 回调地址与一次性明文密钥
          </DialogDescription>
        </DialogHeader>

        {payload && (
          <div className="flex flex-col gap-4">
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]">
              <AlertTriangle className="size-4" />
              <AlertTitle>密钥仅展示这一次，关闭后无法再次查看，请立即复制保存。</AlertTitle>
            </Alert>

            <InfoPanel
              items={[
                { label: '自动任务', value: payload.automationName },
                {
                  label: '回调地址',
                  value: (
                    <span className="inline-flex items-center justify-end gap-1.5 font-mono text-xs">
                      <span className="break-all">{fullUrl}</span>
                      <CopyActionButton text={fullUrl} label="复制回调地址" />
                    </span>
                  ),
                },
                {
                  label: '鉴权方式',
                  value: isHmac ? 'HMAC-SHA256 签名' : 'Bearer Token',
                },
                {
                  label: '鉴权请求头',
                  value: <span className="font-mono text-xs">{payload.webhook.header_name}</span>,
                },
                ...(isHmac
                  ? [
                      {
                        label: '时间戳请求头',
                        value: <span className="font-mono text-xs">X-Webhook-Timestamp</span>,
                      },
                    ]
                  : []),
              ]}
            />

            <div className="flex flex-col gap-2">
              <span className="text-xs font-medium text-muted-foreground">一次性明文密钥</span>
              <div className="flex items-center justify-between gap-2 rounded-md border border-border bg-muted px-3 py-2">
                <code className="min-w-0 flex-1 font-mono text-xs break-all text-foreground select-all">
                  {payload.secret}
                </code>
                <CopyActionButton text={payload.secret} label="复制密钥" />
              </div>
            </div>
          </div>
        )}

        <DialogFooter>
          <Button type="button" onClick={onClose}>
            我已妥善保存
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
