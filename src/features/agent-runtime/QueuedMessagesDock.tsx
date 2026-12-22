import { ArrowUp, LoaderCircle, MessageCircleMore, SquarePen, Trash2 } from 'lucide-react';
import { memo, useState } from 'react';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';
import { EditQueuedRunDialog } from './EditQueuedRunDialog';

export interface QueuedDockItem {
  id: string;
  text: string;
  version?: number;
  attachmentCount?: number;
  canEdit?: boolean;
  canSendNow?: boolean;
  sendNowDisabledReason?: string;
  /** 本地队列（无后端 runId）时提供自定义保存回调。 */
  localOnly?: boolean;
}

interface Props {
  items: QueuedDockItem[];
  onSendNow?: (item: QueuedDockItem) => Promise<void> | void;
  onCancel?: (item: QueuedDockItem) => Promise<void> | void;
  onEditSave?: (item: QueuedDockItem, text: string) => Promise<unknown> | void;
  onEditSaved?: (item: QueuedDockItem, text: string) => Promise<unknown> | void;
  onEditErrorRefresh?: () => Promise<unknown> | void;
  className?: string;
}

/**
 * 贴合在输入框顶部的排队消息托盘：
 * 展示待执行的用户输入摘要，并提供修改、取消与立即发送（插话）三项快捷操作。
 */
export const QueuedMessagesDock = memo(function QueuedMessagesDock({
  items,
  onSendNow,
  onCancel,
  onEditSave,
  onEditSaved,
  onEditErrorRefresh,
  className,
}: Props) {
  const [editing, setEditing] = useState<QueuedDockItem | null>(null);
  const [busy, setBusy] = useState<{ id: string; action: 'send' | 'cancel' } | null>(null);

  if (items.length === 0) return null;

  const handleAction = async (item: QueuedDockItem, action: 'send' | 'cancel') => {
    if (busy) return;
    setBusy({ id: item.id, action });
    try {
      if (action === 'send') {
        await onSendNow?.(item);
      } else {
        await onCancel?.(item);
      }
    } finally {
      setBusy(null);
    }
  };

  return (
    <>
      <div
        role="region"
        aria-label="排队消息列表"
        data-slot="queued-messages-dock"
        className={cn(
          'mx-3 max-h-36 divide-y divide-border/70 overflow-y-auto rounded-t-xl border border-b-0 border-border bg-[var(--nw-surface-muted)]',
          className,
        )}
      >
        {items.map((item) => {
          const rowBusy = busy?.id === item.id;
          const sending = rowBusy && busy.action === 'send';
          const cancelling = rowBusy && busy.action === 'cancel';
          const canEdit = item.canEdit !== false;
          const canSendNow = Boolean(onSendNow && item.canSendNow !== false);
          const sendTooltip = canSendNow
            ? '立即发送'
            : (item.sendNowDisabledReason ?? '暂不支持立即发送');

          return (
            <div
              key={item.id}
              data-queued-item-id={item.id}
              className="flex min-w-0 items-center gap-2.5 px-3.5 py-2"
            >
              <MessageCircleMore
                className="size-4 shrink-0 text-muted-foreground"
                aria-hidden="true"
              />
              <span className="min-w-0 flex-1 truncate text-ui text-foreground" title={item.text}>
                {item.text}
              </span>
              {Boolean(item.attachmentCount && item.attachmentCount > 0) && (
                <Badge
                  variant="outline"
                  className="shrink-0 rounded-md bg-background px-1.5 py-0 text-xs font-normal text-muted-foreground"
                >
                  {item.attachmentCount} 个附件
                </Badge>
              )}
              <div className="flex shrink-0 items-center gap-1">
                <TooltipIconButton
                  tooltip={canEdit ? '修改' : '暂不支持修改'}
                  side="top"
                  type="button"
                  disabled={Boolean(busy) || !canEdit}
                  aria-label="修改"
                  title={canEdit ? '修改' : '暂不支持修改'}
                  className="size-7 text-muted-foreground hover:text-foreground"
                  onClick={() => setEditing(item)}
                >
                  <SquarePen className="size-3.5" />
                </TooltipIconButton>
                <TooltipIconButton
                  tooltip="取消"
                  side="top"
                  type="button"
                  disabled={Boolean(busy)}
                  aria-label="取消"
                  title="取消"
                  className="size-7 text-muted-foreground hover:text-destructive"
                  onClick={() => void handleAction(item, 'cancel')}
                >
                  {cancelling ? (
                    <LoaderCircle className="size-3.5 animate-spin motion-reduce:animate-none" />
                  ) : (
                    <Trash2 className="size-3.5" />
                  )}
                </TooltipIconButton>
                <TooltipIconButton
                  tooltip={sendTooltip}
                  side="top"
                  type="button"
                  disabled={Boolean(busy) || !canSendNow}
                  aria-label="立即发送"
                  title={sendTooltip}
                  className="size-7 text-muted-foreground hover:text-primary"
                  onClick={() => void handleAction(item, 'send')}
                >
                  {sending ? (
                    <LoaderCircle className="size-3.5 animate-spin motion-reduce:animate-none" />
                  ) : (
                    <ArrowUp className="size-3.5" />
                  )}
                </TooltipIconButton>
              </div>
            </div>
          );
        })}
      </div>

      {editing && (
        <EditQueuedRunDialog
          key={editing.id}
          open
          onOpenChange={(open) => {
            if (!open) setEditing(null);
          }}
          runId={editing.id}
          version={editing.version}
          initialText={editing.text}
          onSave={editing.localOnly && onEditSave ? (text) => onEditSave(editing, text) : undefined}
          onSaved={(text) => onEditSaved?.(editing, text)}
          onErrorRefresh={onEditErrorRefresh}
        />
      )}
    </>
  );
});
