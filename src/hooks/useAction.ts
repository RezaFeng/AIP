import { useMutation } from '@tanstack/react-query';
import { App } from 'antd';

interface Action {
  action: () => Promise<unknown>;
  success: string;
}

/**
 * 列表、菜单里的写操作：成功提示 `success`，失败弹出错误；结束后（无论成败）调用 `refresh`
 * 刷新相关数据，失败时界面也能回到服务器的真实状态。
 * 返回的 `run` 不会抛错，结果为是否成功，可直接作为确认框的 onOk。
 */
export function useAction(refresh: () => Promise<unknown>) {
  const { message } = App.useApp();
  const mutation = useMutation({
    mutationFn: ({ action }: Action) => action(),
    onSuccess: (_, { success }) => message.success(success),
    onError: (error) => message.error(error.message),
    onSettled: refresh,
  });
  const run = (action: () => Promise<unknown>, success: string) =>
    mutation.mutateAsync({ action, success }).then(
      () => true,
      () => false,
    );
  return { run, pending: mutation.isPending };
}
