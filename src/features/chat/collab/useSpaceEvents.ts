import { useEffect, useRef } from 'react';
import { ApiError } from '@/api/client';
import { spaceApi, type SpaceStreamEvent } from '@/api/spaces';
import { useSpaceCache } from './queries';

const RECONNECT_DELAY_MS = 1_500;
const MAX_CONSECUTIVE_ERRORS = 6;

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
    seqRef.current = initialSeq;
    const abort = new AbortController();

    async function run() {
      let failures = 0;
      while (!abort.signal.aborted) {
        try {
          for await (const event of spaceApi.observeEvents(
            spaceId!,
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
                if (!cache.hasContiguousMessageSeq(spaceId!, event.seq)) {
                  void cache.refreshMessages(spaceId!);
                }
                void cache.refreshSessions(spaceId!);
                void cache.refreshBlackboard(spaceId!);
                void cache.refreshList();
                break;
              case 'message.withdrawn':
                onMessageEventRef.current?.(event);
                void cache.refreshMessages(spaceId!);
                void cache.refreshList();
                break;
              case 'run.snapshot':
              case 'run.state':
              case 'run.interrupt':
                onMessageEventRef.current?.(event);
                void cache.refreshRuns(spaceId!);
                void cache.refreshSessions(spaceId!);
                void cache.refreshMessages(spaceId!);
                void cache.refreshBlackboard(spaceId!);
                void cache.refreshList();
                break;
              case 'session.updated':
                void cache.refreshSessions(spaceId!);
                void cache.refreshMembers(spaceId!);
                void cache.refreshMessages(spaceId!);
                void cache.refreshBlackboard(spaceId!);
                break;
              case 'file.updated':
                void cache.refreshFiles(spaceId!);
                void cache.refreshBlackboard(spaceId!);
                break;
              case 'blackboard.updated':
                void cache.refreshBlackboard(spaceId!);
                break;
              case 'automation.dispatch':
                onMessageEventRef.current?.(event);
                void cache.refreshAutomations(spaceId!);
                void cache.refreshSessions(spaceId!);
                void cache.refreshMessages(spaceId!);
                void cache.refreshFiles(spaceId!);
                void cache.refreshBlackboard(spaceId!);
                void cache.refreshList();
                break;
              case 'member.updated':
                void cache.refreshMembers(spaceId!);
                void cache.refreshList();
                break;
              case 'space.deleted':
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
    return () => abort.abort();
  }, [cache, initialSeq, spaceId]);
}
