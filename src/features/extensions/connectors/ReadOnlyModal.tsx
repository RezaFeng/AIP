import { zodResolver } from '@hookform/resolvers/zod';
import { useForm } from 'react-hook-form';
import { z } from 'zod';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { Textarea } from '@/components/ui/textarea';

interface Props {
  open: boolean;
  name: string;
  onCancel: () => void;
  onConfirm: (reason: string) => Promise<void>;
}

const schema = z.object({
  reason: z.string().trim().min(1, '请说明为什么它不会修改数据').max(512, '最多 512 个字'),
});

/** 确认工具为只读：须说明理由；只读工具按审批方式决定是否审批，远端定义变化后需重新确认。 */
export function ReadOnlyModal({ open, name, onCancel, onConfirm }: Props) {
  return (
    <Dialog open={open} onOpenChange={(next) => !next && onCancel()}>
      <DialogContent>
        <ReadOnlyForm key={name} name={name} onCancel={onCancel} onConfirm={onConfirm} />
      </DialogContent>
    </Dialog>
  );
}

function ReadOnlyForm({
  name,
  onCancel,
  onConfirm,
}: {
  name: string;
  onCancel: () => void;
  onConfirm: (reason: string) => Promise<void>;
}) {
  const form = useForm<{ reason: string }>({
    resolver: zodResolver(schema),
    defaultValues: { reason: '' },
  });

  const submit = async ({ reason }: { reason: string }) => {
    await onConfirm(reason.trim());
  };

  const {
    formState: { errors, isSubmitting },
  } = form;

  return (
    <>
      <DialogHeader>
        <DialogTitle>确认“{name}”为只读</DialogTitle>
        <DialogDescription className="sr-only">
          填写工具不会修改数据的理由以确认其为只读属性
        </DialogDescription>
      </DialogHeader>
      <form className="flex flex-col gap-4" onSubmit={form.handleSubmit(submit)}>
        <div className="flex flex-col gap-2">
          <Label htmlFor="read-only-reason">理由</Label>
          <Textarea
            id="read-only-reason"
            rows={3}
            maxLength={512}
            placeholder="如：只查询天气信息，不修改任何数据"
            aria-invalid={Boolean(errors.reason)}
            {...form.register('reason')}
          />
          {errors.reason && <p className="text-xs text-destructive">{errors.reason.message}</p>}
        </div>
        <DialogFooter>
          <Button type="button" variant="outline" disabled={isSubmitting} onClick={onCancel}>
            取消
          </Button>
          <Button type="submit" loading={isSubmitting}>
            确认
          </Button>
        </DialogFooter>
      </form>
    </>
  );
}
