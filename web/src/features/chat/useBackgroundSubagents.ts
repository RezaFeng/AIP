import { useEffect, useMemo, useRef } from 'react';
import {
  terminalStates,
  type InterruptKind,
  type RunState,
  type SubagentThreadSummary,
} from '@/api/chat';
import { useChatCache } from './queries';

const POLL_INTERVAL_MS = 3_000;

interface ThreadSnapshot {
  runId: string;
  state: RunState;
  interruptKind: InterruptKind | null;
  deliverableCount: number;
}

/**
 * 轻量轮询当前对话中未被主运行多路复用流覆盖的活动子智能体（如后台脱钩运行或页面刷新后的直聊运行）。
 * 不再为每个子代理各自维持 SSE 长连接，避免打满浏览器 HTTP/1.1 同源 6 连接池导致详情接口排队卡死。
 */
export function useBackgroundSubagents(
  sessionId: string | undefined,
  serverThreads: SubagentThreadSummary[] | undefined,
  activeMultiplexedRunIds: ReadonlySet<string>,
) {
  const cache = useChatCache();
  const prevSnapshotsRef = useRef<Map<string, ThreadSnapshot>>(new Map());
  const sessionRef = useRef<string | undefined>(sessionId);

  const hasTargets = useMemo(() => {
    if (!sessionId || !serverThreads?.length) return false;
    return serverThreads.some(
      (t) => !terminalStates.has(t.latest_state) && !activeMultiplexedRunIds.has(t.latest_run_id),
    );
  }, [activeMultiplexedRunIds, serverThreads, sessionId]);

  useEffect(() => {
    if (sessionRef.current !== sessionId) {
      prevSnapshotsRef.current.clear();
      sessionRef.current = sessionId;
    }
    if (!sessionId || !serverThreads) return;

    const prevMap = prevSnapshotsRef.current;
    const nextMap = new Map<string, ThreadSnapshot>();
    let shouldRefreshSideEffects = false;

    for (const thread of serverThreads) {
      const next: ThreadSnapshot = {
        runId: thread.latest_run_id,
        state: thread.latest_state,
        interruptKind: thread.interrupt_kind ?? null,
        deliverableCount: thread.latest_deliverables?.length ?? 0,
      };
      const prev = prevMap.get(thread.thread_id);
      if (prev) {
        const transitionedToTerminal =
          !terminalStates.has(prev.state) && terminalStates.has(next.state);
        const deliverablesChanged =
          prev.runId === next.runId && prev.deliverableCount !== next.deliverableCount;
        if (transitionedToTerminal || deliverablesChanged) {
          shouldRefreshSideEffects = true;
        }
      }
      nextMap.set(thread.thread_id, next);
    }

    prevSnapshotsRef.current = nextMap;

    if (shouldRefreshSideEffects) {
      void Promise.all([
        cache.refreshSession(sessionId),
        cache.refreshFiles(sessionId),
        cache.refreshBlackboard(sessionId),
        cache.refreshConversations(),
      ]);
    }
  }, [cache, serverThreads, sessionId]);

  useEffect(() => {
    if (!sessionId || !hasTargets) return;

    let disposed = false;
    let inFlight = false;

    const poll = () => {
      if (disposed || inFlight || document.hidden) return;
      inFlight = true;
      void Promise.all([cache.refreshSubagents(sessionId), cache.refreshBlackboard(sessionId)])
        .catch(() => undefined)
        .finally(() => {
          inFlight = false;
        });
    };

    const timer = setInterval(poll, POLL_INTERVAL_MS);
    return () => {
      disposed = true;
      clearInterval(timer);
    };
  }, [cache, hasTargets, sessionId]);
}
