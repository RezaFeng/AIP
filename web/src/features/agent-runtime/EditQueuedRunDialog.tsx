import { useState } from 'react';
import { toast } from 'sonner';
import { runApi } from '@/api/chat';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Textarea } from '@/components/ui/textarea';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  runId: string;
  version?: number;
  initialText: string;
  title?: string;
  description?: string;
  /** 本地排队（未落库）时自定义保存逻辑；省略时调用后端 updateQueued 接口。 */
  onSave?: (text: string) => Promise<unknown> | void;
  onSaved?: (text: string) => Promise<unknown> | void;
  onErrorRefresh?: () => Promise<unknown> | void;
}

/** 共用的「编辑排队指令」弹窗，供个人对话排队托盘、子智能体队列与协作群任务列表复用。 */
export function EditQueuedRunDialog({
  open,
  onOpenChange,
  runId,
  version,
  initialText,
  title = '编辑排队指令',
  description = '修改尚未开始执行的指令内容，保存后将按新指令自动排队执行。',
  onSave,
  onSaved,
  onErrorRefresh,
}: Props) {
  const [draft, setDraft] = useState(initialText);
  const [saving, setSaving] = useState(false);

  const handleSave = async () => {
    const trimmed = draft.trim();
    if (!trimmed) {
      toast.warning('请输入指令内容');
      return;
    }
    setSaving(true);
    try {
      if (onSave) {
        await onSave(trimmed);
      } else {
        await runApi.updateQueued(runId, trimmed, version);
      }
      await onSaved?.(trimmed);
      onOpenChange(false);
      toast.success('已更新排队指令');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新排队指令失败');
      await onErrorRefresh?.();
    } finally {
      setSaving(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>
        <Textarea
          rows={5}
          value={draft}
          disabled={saving}
          onChange={(e) => setDraft(e.target.value)}
          placeholder="请输入修改后的问题或指令"
        />
        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            disabled={saving}
            onClick={() => onOpenChange(false)}
          >
            取消
          </Button>
          <Button type="button" loading={saving} onClick={() => void handleSave()}>
            保存
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
