import { useEffect, useRef } from 'react';
import { ApiError } from '@/api/client';
import { spaceApi, type SpaceStreamEvent } from '@/api/spaces';
import { useSpaceCache } from './queries';

const RECONNECT_DELAY_MS = 1_500;
const MAX_CONSECUTIVE_ERRORS = 6;
const REFRESH_BATCH_DELAY_MS = 150;

type SpaceRefreshKind =
  'messages' | 'runs' | 'sessions' | 'blackboard' | 'files' | 'members' | 'automations' | 'list';

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const id = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(id);
      resolve();
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

export interface UseSpaceEventsOptions {
  onMessageEvent?: (event: SpaceStreamEvent) => void;
  onSpaceDeleted?: () => void;
}

/**
 * 订阅协作空间统一事件流（GET /api/v2/spaces/{spaceId}/events?after_seq=...）。
 * 对突发连续空间事件按 150ms 微批合并同类查询刷新，避免单次突发触发多路全量 REST；
 * 后端在空闲 60s 后会优雅结束连接，此处自动带最新 seq 重连；遇到 401/403/404/405/501 时静默退出。
 */
export function useSpaceEvents(
  spaceId: string | undefined,
  initialSeq = 0,
  options?: UseSpaceEventsOptions,
) {
  const cache = useSpaceCache();
  const seqRef = useRef(initialSeq);
  const onMessageEventRef = useRef(options?.onMessageEvent);
  const onSpaceDeletedRef = useRef(options?.onSpaceDeleted);

  useEffect(() => {
    onMessageEventRef.current = options?.onMessageEvent;
    onSpaceDeletedRef.current = options?.onSpaceDeleted;
  }, [options?.onMessageEvent, options?.onSpaceDeleted]);

  useEffect(() => {
    seqRef.current = Math.max(seqRef.current, initialSeq);
  }, [initialSeq]);

  useEffect(() => {
    if (!spaceId) return;
    const activeSpaceId = spaceId;
    seqRef.current = initialSeq;
    const abort = new AbortController();
    const pendingRefreshes = new Set<SpaceRefreshKind>();
    let batchTimer: ReturnType<typeof setTimeout> | undefined;

    const clearBatchTimer = () => {
      if (batchTimer !== undefined) {
        clearTimeout(batchTimer);
        batchTimer = undefined;
      }
      pendingRefreshes.clear();
    };

    const flushRefreshes = () => {
      batchTimer = undefined;
      if (abort.signal.aborted || pendingRefreshes.size === 0) return;
      const kinds = [...pendingRefreshes];
      pendingRefreshes.clear();
      for (const kind of kinds) {
        switch (kind) {
          case 'messages':
            void cache.refreshMessages(activeSpaceId);
            break;
          case 'runs':
            void cache.refreshRuns(activeSpaceId);
            break;
          case 'sessions':
            void cache.refreshSessions(activeSpaceId);
            break;
          case 'blackboard':
            void cache.refreshBlackboard(activeSpaceId);
            break;
          case 'files':
            void cache.refreshFiles(activeSpaceId);
            break;
          case 'members':
            void cache.refreshMembers(activeSpaceId);
            break;
          case 'automations':
            void cache.refreshAutomations(activeSpaceId);
            break;
          case 'list':
            void cache.refreshList();
            break;
        }
      }
    };

    const scheduleRefreshes = (...kinds: SpaceRefreshKind[]) => {
      for (const kind of kinds) pendingRefreshes.add(kind);
      if (batchTimer !== undefined) clearTimeout(batchTimer);
      batchTimer = setTimeout(flushRefreshes, REFRESH_BATCH_DELAY_MS);
    };

    async function run() {
      let failures = 0;
      while (!abort.signal.aborted) {
        try {
          for await (const event of spaceApi.observeEvents(
            activeSpaceId,
            seqRef.current,
            abort.signal,
          )) {
            if (abort.signal.aborted) return;
            failures = 0;
            if (typeof event.seq === 'number' && event.seq > seqRef.current) {
              seqRef.current = event.seq;
            }
            switch (event.type) {
              case 'message.created':
                onMessageEventRef.current?.(event);
                if (!cache.hasContiguousMessageSeq(activeSpaceId, event.seq)) {
                  scheduleRefreshes('messages', 'sessions', 'blackboard', 'list');
                } else {
                  scheduleRefreshes('sessions', 'blackboard', 'list');
                }
                break;
              case 'message.withdrawn':
                onMessageEventRef.current?.(event);
                scheduleRefreshes('messages', 'list');
                break;
              case 'run.snapshot':
              case 'run.state':
              case 'run.interrupt':
                onMessageEventRef.current?.(event);
                scheduleRefreshes('runs', 'sessions', 'messages', 'blackboard', 'list');
                break;
              case 'session.updated':
                scheduleRefreshes('sessions', 'members', 'messages', 'blackboard');
                break;
              case 'file.updated':
                scheduleRefreshes('files', 'blackboard');
                break;
              case 'blackboard.updated':
                scheduleRefreshes('blackboard');
                break;
              case 'automation.dispatch':
                onMessageEventRef.current?.(event);
                scheduleRefreshes(
                  'automations',
                  'sessions',
                  'messages',
                  'files',
                  'blackboard',
                  'list',
                );
                break;
              case 'member.updated':
                scheduleRefreshes('members', 'list');
                break;
              case 'space.deleted':
                clearBatchTimer();
                void cache.refreshList();
                onSpaceDeletedRef.current?.();
                return;
            }
          }
          // 正常 EOF（如后端 60s 空闲关闭），短暂停顿后自动重连
          failures = 0;
          await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
        } catch (error) {
          if (abort.signal.aborted) return;
          if (error instanceof ApiError && error.code === 'STREAM_STOP') {
            return;
          }
          failures += 1;
          if (failures >= MAX_CONSECUTIVE_ERRORS) return;
          await sleepWithAbort(RECONNECT_DELAY_MS * failures, abort.signal);
        }
      }
    }

    void run();
    return () => {
      clearBatchTimer();
      abort.abort();
    };
  }, [cache, initialSeq, spaceId]);
}
