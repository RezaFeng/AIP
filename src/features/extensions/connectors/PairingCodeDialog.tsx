import { CheckCircle2, Clock, RefreshCw } from 'lucide-react';
import { useEffect, useState } from 'react';
import type { McpUserBindingStart } from '@/api/extensions';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { cn } from '@/lib/utils';

export interface BindingStartSession {
  data: McpUserBindingStart;
  issuedAt: number;
}

/** 根据后端返回的 expires_at 或 expires_in 计算每秒倒计时（秒）；无有效期信息时返回 null。 */
export function useExpiryCountdown(
  expiresAt?: string | null,
  expiresIn?: number | null,
  issuedAt?: number,
) {
  const deadline = computeDeadlineMs(expiresAt, expiresIn, issuedAt);
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    if (deadline === null) return;
    const id = window.setInterval(() => {
      const current = Date.now();
      setNow(current);
      if (current >= deadline) window.clearInterval(id);
    }, 1000);
    return () => window.clearInterval(id);
  }, [deadline]);

  if (deadline === null) return null;
  const current = issuedAt !== undefined ? Math.max(now, issuedAt) : now;
  return Math.max(0, Math.ceil((deadline - current) / 1000));
}

function computeDeadlineMs(
  expiresAt?: string | null,
  expiresIn?: number | null,
  issuedAt?: number,
) {
  if (expiresAt) {
    const parsed = Date.parse(expiresAt);
    if (!Number.isNaN(parsed)) return parsed;
  }
  if (typeof expiresIn === 'number' && expiresIn > 0) {
    return (issuedAt ?? Date.now()) + expiresIn * 1000;
  }
  return null;
}

export function formatCountdown(totalSeconds: number) {
  const clamped = Math.max(0, Math.floor(totalSeconds));
  const hours = Math.floor(clamped / 3600);
  const minutes = Math.floor((clamped % 3600) / 60);
  const seconds = clamped % 60;
  const pad = (n: number) => String(n).padStart(2, '0');
  return hours > 0
    ? `${pad(hours)}:${pad(minutes)}:${pad(seconds)}`
    : `${pad(minutes)}:${pad(seconds)}`;
}

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  connectionName: string;
  session?: BindingStartSession;
  newlyBound: boolean;
  accountLabel?: string | null;
  refreshing: boolean;
  regenerating: boolean;
  onRefresh: () => void;
  onRegenerate: () => void;
}

/** 配对码展示弹窗：一次性配对码、有效期倒计时、操作说明与快捷复制。 */
export function PairingCodeDialog({
  open,
  onOpenChange,
  connectionName,
  session,
  newlyBound,
  accountLabel,
  refreshing,
  regenerating,
  onRefresh,
  onRegenerate,
}: Props) {
  const pairing = session?.data;
  const remaining = useExpiryCountdown(pairing?.expires_at, pairing?.expires_in, session?.issuedAt);
  const expired = remaining !== null && remaining <= 0;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>个人配对码 · {connectionName}</DialogTitle>
          <DialogDescription>
            请在本地客户端或扩展中输入下方一次性配对码完成绑定。
          </DialogDescription>
        </DialogHeader>

        {newlyBound && (
          <Alert className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-foreground">
            <CheckCircle2 className="text-[var(--nw-success)]" />
            <AlertTitle className="line-clamp-none">
              已完成个人绑定{accountLabel ? `（${accountLabel}）` : ''}
            </AlertTitle>
          </Alert>
        )}

        {pairing?.pairing_code && (
          <div className="flex flex-col gap-3 rounded-lg border border-border bg-muted/60 p-4">
            <div className="flex items-center justify-between gap-2">
              <span className="text-xs font-medium text-muted-foreground">一次性配对码</span>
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
                    className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)] tabular-nums"
                  >
                    <Clock className="size-3" />
                    剩余 {formatCountdown(remaining)}
                  </Badge>
                ))}
            </div>

            <div className="flex items-center justify-between gap-2 rounded-md border border-border bg-background px-3 py-2.5">
              <code
                className={cn(
                  'min-w-0 flex-1 font-mono text-xl font-semibold tracking-wider break-all text-foreground select-all',
                  expired && 'line-through opacity-50',
                )}
              >
                {pairing.pairing_code}
              </code>
              {!expired && <CopyActionButton text={pairing.pairing_code} label="复制配对码" />}
            </div>
          </div>
        )}

        {pairing?.ws_url && (
          <div className="flex items-center justify-between gap-2 rounded-md border border-border bg-muted/40 px-3 py-2">
            <div className="min-w-0 flex-1">
              <div className="text-xs text-muted-foreground">桥接服务地址</div>
              <div className="truncate font-mono text-xs text-foreground" title={pairing.ws_url}>
                {pairing.ws_url}
              </div>
            </div>
            <CopyActionButton text={pairing.ws_url} label="复制桥接地址" />
          </div>
        )}

        {pairing?.instruction && (
          <div className="rounded-md bg-muted px-3.5 py-2.5 text-sm leading-relaxed whitespace-pre-line text-foreground">
            {pairing.instruction}
          </div>
        )}

        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={refreshing}
            onClick={onRefresh}
          >
            <RefreshCw
              className={cn('size-3.5', refreshing && 'animate-spin motion-reduce:animate-none')}
            />
            刷新状态
          </Button>
          <Button
            type="button"
            variant={expired ? 'default' : 'outline'}
            size="sm"
            loading={regenerating}
            onClick={onRegenerate}
          >
            重新生成
          </Button>
          <Button
            type="button"
            size="sm"
            variant={expired ? 'outline' : 'default'}
            onClick={() => onOpenChange(false)}
          >
            {newlyBound ? '完成' : '关闭'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
