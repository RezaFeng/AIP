import { useRef, useState, type ReactNode } from 'react';
import { create } from 'zustand';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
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
  isOpen: boolean;
  open: (req: RequestState) => void;
  close: (id: number) => void;
}>((set) => ({
  current: null,
  isOpen: false,
  open: (req) =>
    set((state) => {
      if (state.isOpen && state.current) {
        if (state.current.kind === 'confirm') state.current.resolve(false);
        else if (state.current.kind === 'prompt') state.current.resolve(null);
      }
      return { current: req, isOpen: true };
    }),
  // 仅关闭 open 状态而不立刻清空 current，让 Animate UI 的 Portal + AnimatePresence 完成退场动画后再卸载 DOM
  close: (id) => set((state) => (state.current?.id === id ? { isOpen: false } : state)),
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
  const isOpen = useConfirmStore((s) => s.isOpen);
  const close = useConfirmStore((s) => s.close);

  if (!current) return null;
  if (current.kind === 'confirm') {
    return (
      <ConfirmModal
        key={current.id}
        open={isOpen}
        request={current}
        onClose={() => close(current.id)}
      />
    );
  }
  return (
    <PromptModal
      key={current.id}
      open={isOpen}
      request={current}
      onClose={() => close(current.id)}
    />
  );
}

function ConfirmModal({
  open,
  request,
  onClose,
}: {
  open: boolean;
  request: Extract<RequestState, { kind: 'confirm' }>;
  onClose: () => void;
}) {
  const { options, resolve } = request;
  const [pending, setPending] = useState(false);
  const settledRef = useRef(false);

  const settle = (ok: boolean) => {
    if (settledRef.current) return;
    settledRef.current = true;
    resolve(ok);
  };

  const cancel = () => {
    if (pending) return;
    settle(false);
    onClose();
  };

  const confirm = async () => {
    if (pending) return;
    setPending(true);
    try {
      await options.onConfirm?.();
      settle(true);
      onClose();
    } catch {
      setPending(false);
    }
  };

  return (
    <AlertDialog open={open} onOpenChange={(next) => !next && cancel()}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{options.title}</AlertDialogTitle>
          <AlertDialogDescription
            render={<div />}
            className={options.description ? undefined : 'sr-only'}
          >
            {options.description ?? options.title}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel disabled={pending}>{options.cancelText ?? '取消'}</AlertDialogCancel>
          <AlertDialogAction
            type="button"
            variant={options.destructive ? 'destructive' : 'default'}
            loading={pending}
            onClick={confirm}
          >
            {options.confirmText ?? '确认'}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function PromptModal({
  open,
  request,
  onClose,
}: {
  open: boolean;
  request: Extract<RequestState, { kind: 'prompt' }>;
  onClose: () => void;
}) {
  const { options, resolve } = request;
  const [value, setValue] = useState(options.defaultValue ?? '');
  const [pending, setPending] = useState(false);
  const settledRef = useRef(false);

  const trimmed = value.trim();

  const settle = (val: string | null) => {
    if (settledRef.current) return;
    settledRef.current = true;
    resolve(val);
  };

  const cancel = () => {
    if (pending) return;
    settle(null);
    onClose();
  };

  const submit = async () => {
    if (pending || !trimmed) return;
    setPending(true);
    try {
      await options.onConfirm?.(trimmed);
      settle(trimmed);
      onClose();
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
