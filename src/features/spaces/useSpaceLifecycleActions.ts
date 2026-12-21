import { useCallback } from 'react';
import { toast } from 'sonner';
import { spaceApi, type Space } from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { useSpaceCache } from './queries';

/** 共用协作群归档 / 取消归档与解散动作，供群设置面板与协作群列表复用。 */
export function useSpaceLifecycleActions() {
  const cache = useSpaceCache();

  const toggleArchive = useCallback(
    async (space: Space, options?: { refreshMembers?: boolean }) => {
      try {
        await spaceApi.update(space, { archived: !space.archived });
        await Promise.all([
          ...(options?.refreshMembers ? [cache.refreshMembers(space.id)] : []),
          cache.refreshList(),
        ]);
        toast.success(space.archived ? '已取消归档' : '已归档协作群');
        return true;
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '操作失败');
        return false;
      }
    },
    [cache],
  );

  const deleteSpace = useCallback(
    async (space: Space, onDeleted?: () => void) => {
      const ok = await confirmDialog({
        title: `解散「${space.title}」？`,
        description: '解散后所有成员将失去访问权限，且操作不可撤销。',
        confirmText: '解散',
        destructive: true,
      });
      if (!ok) return false;
      try {
        await spaceApi.delete(space);
        await cache.refreshList();
        toast.success('已解散协作群');
        onDeleted?.();
        return true;
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '解散失败');
        return false;
      }
    },
    [cache],
  );

  return { toggleArchive, deleteSpace };
}
