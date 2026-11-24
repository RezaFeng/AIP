import { useState, type ReactNode } from 'react';
import { create } from 'zustand';
import {
  AlertDialog,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';

export interface ConfirmOptions {
  title: string;
  description?: ReactNode;
  confirmText?: string;
  cancelText?: string;
  destructive?: boolean;
  onConfirm?: () => Promise<unknown> | unknown;
}

export interface PromptOptions {
  title: string;
  defaultValue?: string;
  placeholder?: string;
  maxLength?: number;
  confirmText?: string;
  cancelText?: string;
  onConfirm?: (value: string) => Promise<unknown> | unknown;
}

type RequestState =
  | {
      kind: 'confirm';
      id: number;
      options: ConfirmOptions;
      resolve: (ok: boolean) => void;
    }
  | {
      kind: 'prompt';
      id: number;
      options: PromptOptions;
      resolve: (value: string | null) => void;
    };

let nextId = 1;

const useConfirmStore = create<{
  current: RequestState | null;
  open: (req: RequestState) => void;
  clear: () => void;
}>((set) => ({
  current: null,
  open: (req) =>
    set((state) => {
      if (state.current?.kind === 'confirm') state.current.resolve(false);
      else if (state.current?.kind === 'prompt') state.current.resolve(null);
      return { current: req };
    }),
  clear: () => set({ current: null }),
}));

/** 命令式确认弹窗；若传入异步 onConfirm，弹窗会显示加载态直至完成。 */
export function confirmDialog(options: ConfirmOptions): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    useConfirmStore.getState().open({ kind: 'confirm', id: nextId++, options, resolve });
  });
}

/** 命令式单行输入弹窗；确认后返回去除首尾空白的文本，取消返回 null。 */
export function promptDialog(options: PromptOptions): Promise<string | null> {
  return new Promise<string | null>((resolve) => {
    useConfirmStore.getState().open({ kind: 'prompt', id: nextId++, options, resolve });
  });
}

/** 全局确认与输入弹窗宿主，挂载于应用根部。 */
export function ConfirmDialogHost() {
  const current = useConfirmStore((s) => s.current);
  const clear = useConfirmStore((s) => s.clear);

  if (!current) return null;
  if (current.kind === 'confirm') {
    return <ConfirmModal key={current.id} request={current} onDismiss={clear} />;
  }
  return <PromptModal key={current.id} request={current} onDismiss={clear} />;
}

function ConfirmModal({
  request,
  onDismiss,
}: {
  request: Extract<RequestState, { kind: 'confirm' }>;
  onDismiss: () => void;
}) {
  const { options, resolve } = request;
  const [open, setOpen] = useState(true);
  const [pending, setPending] = useState(false);

  const cancel = () => {
    if (pending) return;
    setOpen(false);
    resolve(false);
    onDismiss();
  };

  const confirm = async () => {
    if (pending) return;
    setPending(true);
    try {
      await options.onConfirm?.();
      setOpen(false);
      resolve(true);
      onDismiss();
    } catch {
      setPending(false);
    }
  };

  return (
    <AlertDialog open={open} onOpenChange={(next) => !next && cancel()}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{options.title}</AlertDialogTitle>
          <AlertDialogDescription asChild className={options.description ? undefined : 'sr-only'}>
            <div>{options.description ?? options.title}</div>
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <Button type="button" variant="outline" disabled={pending} onClick={cancel}>
            {options.cancelText ?? '取消'}
          </Button>
          <Button
            type="button"
            variant={options.destructive ? 'destructive' : 'default'}
            loading={pending}
            onClick={confirm}
          >
            {options.confirmText ?? '确认'}
          </Button>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function PromptModal({
  request,
  onDismiss,
}: {
  request: Extract<RequestState, { kind: 'prompt' }>;
  onDismiss: () => void;
}) {
  const { options, resolve } = request;
  const [open, setOpen] = useState(true);
  const [value, setValue] = useState(options.defaultValue ?? '');
  const [pending, setPending] = useState(false);

  const trimmed = value.trim();

  const cancel = () => {
    if (pending) return;
    setOpen(false);
    resolve(null);
    onDismiss();
  };

  const submit = async () => {
    if (pending || !trimmed) return;
    setPending(true);
    try {
      await options.onConfirm?.(trimmed);
      setOpen(false);
      resolve(trimmed);
      onDismiss();
    } catch {
      setPending(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={(next) => !next && cancel()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{options.title}</DialogTitle>
          <DialogDescription className="sr-only">{options.title}</DialogDescription>
        </DialogHeader>
        <form
          className="flex flex-col gap-4"
          onSubmit={(e) => {
            e.preventDefault();
            void submit();
          }}
        >
          <Input
            autoFocus
            value={value}
            maxLength={options.maxLength}
            placeholder={options.placeholder}
            disabled={pending}
            onChange={(e) => setValue(e.target.value)}
          />
          <DialogFooter>
            <Button type="button" variant="outline" disabled={pending} onClick={cancel}>
              {options.cancelText ?? '取消'}
            </Button>
            <Button type="submit" disabled={!trimmed} loading={pending}>
              {options.confirmText ?? '确定'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
