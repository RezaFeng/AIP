import { useEffect, useRef } from 'react';
import { spaceApi } from '@/api/spaces';
import { useSpaceCache } from './queries';

/**
 * 订阅协作空间统一事件流（GET /api/v2/spaces/{spaceId}/events?after_seq=...），
 * 收到事件后按域精准刷新 TanStack Query 缓存；后端接口尚未开放（404/405/501）时静默退出。
 */
export function useSpaceEvents(spaceId: string | undefined, initialSeq = 0) {
  const cache = useSpaceCache();
  const seqRef = useRef(initialSeq);

  useEffect(() => {
    seqRef.current = Math.max(seqRef.current, initialSeq);
  }, [initialSeq]);

  useEffect(() => {
    if (!spaceId) return;
    seqRef.current = initialSeq;
    const abort = new AbortController();

    async function run() {
      try {
        for await (const event of spaceApi.observeEvents(spaceId!, seqRef.current, abort.signal)) {
          if (abort.signal.aborted) return;
          if (typeof event.seq === 'number' && event.seq > seqRef.current) {
            seqRef.current = event.seq;
          }
          switch (event.type) {
            case 'message.created':
            case 'message.withdrawn':
              void cache.refreshMessages(spaceId!);
              void cache.refreshList();
              break;
            case 'run.state':
            case 'run.interrupt':
              void cache.refreshRuns(spaceId!);
              void cache.refreshMessages(spaceId!);
              void cache.refreshList();
              break;
            case 'file.updated':
              void cache.refreshFiles(spaceId!);
              break;
            case 'automation.dispatch':
              void cache.refreshAutomations(spaceId!);
              void cache.refreshMessages(spaceId!);
              void cache.refreshFiles(spaceId!);
              void cache.refreshList();
              break;
            case 'member.updated':
              void cache.refreshMembers(spaceId!);
              void cache.refreshList();
              break;
          }
        }
      } catch {
        // 断线或取消时静默结束，待下次空间切换/刷新恢复
      }
    }

    void run();
    return () => abort.abort();
  }, [cache, initialSeq, spaceId]);
}
