import { EventType } from '@ag-ui/core';
import { useEffect, useMemo, useRef } from 'react';
import { runApi, terminalStates, type RunState, type SubagentThreadSummary } from '@/api/chat';
import { ApiError } from '@/api/client';
import { useChatCache } from './queries';
import { isSystemWaitInterruptEvent, isTerminalFrame } from './reply';

const DENIED_STATUSES = new Set([401, 403, 404]);
const MAX_RECONNECT_ATTEMPTS = 6;
const BASE_RETRY_DELAY_MS = 3_000;
const MAX_RETRY_DELAY_MS = 15_000;

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      resolve();
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

interface WatchCallbacks {
  onTerminal: () => Promise<unknown>;
  onStateChange: () => void;
  onResource: () => void;
}

async function watchBackgroundRun(
  runId: string,
  initialState: RunState,
  signal: AbortSignal,
  callbacks: WatchCallbacks,
) {
  let lastState: RunState = initialState;
  let cursor = 0;
  let consecutiveErrors = 0;

  while (!signal.aborted && consecutiveErrors <= MAX_RECONNECT_ATTEMPTS) {
    let hadError = false;
    const startedAt = Date.now();
    try {
      for await (const event of runApi.observe(runId, cursor, signal, false)) {
        if (signal.aborted) return;
        consecutiveErrors = 0;
        if (event.kind === 'frame') {
          if (event.frame.sequence > cursor) cursor = event.frame.sequence;
          if (
            event.frame.event.type === EventType.CUSTOM &&
            event.frame.event.name === 'y-point.artifact.available'
          ) {
            callbacks.onResource();
          }
          if (isTerminalFrame(event.frame)) {
            await callbacks.onTerminal();
            return;
          }
          if (
            event.frame.event.type === EventType.RUN_FINISHED &&
            event.frame.event.outcome?.type === 'interrupt' &&
            !isSystemWaitInterruptEvent(event.frame.event) &&
            lastState !== 'interrupted'
          ) {
            lastState = 'interrupted';
            callbacks.onStateChange();
          }
        } else if (event.kind === 'run-state') {
          if (terminalStates.has(event.run.state)) {
            await callbacks.onTerminal();
            return;
          }
          if (event.run.state !== lastState) {
            lastState = event.run.state;
            callbacks.onStateChange();
          }
        } else if (event.kind === 'resource') {
          callbacks.onResource();
        }
      }
    } catch (error) {
      if (signal.aborted) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        return;
      }
      hadError = true;
    }

    if (signal.aborted) return;
    const latest = await runApi.get(runId, signal).catch(() => null);
    if (signal.aborted) return;
    if (latest?.state && terminalStates.has(latest.state)) {
      await callbacks.onTerminal();
      return;
    }
    if (latest?.state && latest.state !== lastState) {
      lastState = latest.state;
      callbacks.onStateChange();
    }

    const lastedMs = Date.now() - startedAt;
    if (!hadError && lastedMs >= 5_000) {
      consecutiveErrors = 0;
      await sleepWithAbort(1_500, signal);
      continue;
    }

    consecutiveErrors += 1;
    if (consecutiveErrors > MAX_RECONNECT_ATTEMPTS) return;
    const delayMs = Math.min(
      MAX_RETRY_DELAY_MS,
      BASE_RETRY_DELAY_MS * 2 ** (consecutiveErrors - 1),
    );
    await sleepWithAbort(delayMs, signal);
  }
}

/**
 * 轻量监听当前对话中未被主运行多路复用流覆盖的活动子智能体（如后台脱钩运行或页面刷新后的直聊运行），
 * 状态切换至待确认/取消中或到达终态时自动刷新协作成员、会话文件与会话状态。
 */
export function useBackgroundSubagents(
  sessionId: string | undefined,
  serverThreads: SubagentThreadSummary[] | undefined,
  activeMultiplexedRunIds: ReadonlySet<string>,
) {
  const cache = useChatCache();
  const watchersRef = useRef<Map<string, AbortController>>(new Map());
  const sessionRef = useRef<string | undefined>(sessionId);

  const targets = useMemo(() => {
    if (!sessionId || !serverThreads?.length) return [];
    return serverThreads
      .filter(
        (t) => !terminalStates.has(t.latest_state) && !activeMultiplexedRunIds.has(t.latest_run_id),
      )
      .map((t) => ({ runId: t.latest_run_id, initialState: t.latest_state }));
  }, [activeMultiplexedRunIds, serverThreads, sessionId]);

  const targetKey = useMemo(
    () =>
      targets
        .map((t) => t.runId)
        .sort()
        .join(','),
    [targets],
  );

  const initialStateRef = useRef<Map<string, RunState>>(new Map());
  useEffect(() => {
    const nextMap = new Map<string, RunState>();
    for (const item of targets) nextMap.set(item.runId, item.initialState);
    initialStateRef.current = nextMap;
  }, [targets]);

  useEffect(() => {
    const watchers = watchersRef.current;
    if (sessionRef.current !== sessionId) {
      for (const abort of watchers.values()) abort.abort();
      watchers.clear();
      sessionRef.current = sessionId;
    }

    const desiredIds = new Set(targetKey ? targetKey.split(',') : []);

    for (const [runId, abort] of Array.from(watchers.entries())) {
      if (!desiredIds.has(runId)) {
        abort.abort();
        watchers.delete(runId);
      }
    }

    if (!sessionId || desiredIds.size === 0) return;

    for (const runId of desiredIds) {
      if (watchers.has(runId)) continue;
      const abort = new AbortController();
      watchers.set(runId, abort);
      const initialState = initialStateRef.current.get(runId) ?? 'running';
      void watchBackgroundRun(runId, initialState, abort.signal, {
        onTerminal: () =>
          Promise.all([cache.refreshSession(sessionId), cache.refreshConversations()]),
        onStateChange: () => {
          void cache.refreshSubagents(sessionId);
          void cache.refreshBlackboard(sessionId);
        },
        onResource: () => {
          void cache.refreshFiles(sessionId);
          void cache.refreshBlackboard(sessionId);
          void cache.refreshSession(sessionId);
        },
      }).finally(() => {
        if (watchers.get(runId) === abort) {
          watchers.delete(runId);
        }
      });
    }
  }, [cache, sessionId, targetKey]);

  useEffect(() => {
    const watchers = watchersRef.current;
    return () => {
      for (const abort of watchers.values()) abort.abort();
      watchers.clear();
    };
  }, []);
}
