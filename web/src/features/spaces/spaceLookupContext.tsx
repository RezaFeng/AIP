import {
  createContext,
  useCallback,
  useContext,
  useLayoutEffect,
  useMemo,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from 'react';
import type { FileRef } from '@/api/chat';
import type {
  SpaceAutomation,
  SpaceFile,
  SpaceMember,
  SpaceMessage,
  SpaceRunSummary,
  SpaceSession,
} from '@/api/spaces';
import { spaceFileToRef } from './SpaceFilesPanel';

export interface SpaceLookupSnapshot {
  highlightedSeq: number | null;
  filesByArtifactId: Map<string, SpaceFile>;
  fallbackFilesByArtifactId: Map<string, FileRef>;
  membersByUserId: Map<number, SpaceMember>;
  messagesBySeq: Map<number, SpaceMessage>;
  sessionsById: Map<string, SpaceSession>;
  runsById: Map<string, SpaceRunSummary>;
  automationsById: Map<string, SpaceAutomation>;
}

type Listener = () => void;

const EMPTY_FILE_REFS: FileRef[] = [];

const EMPTY_SPACE_LOOKUP_SNAPSHOT: SpaceLookupSnapshot = {
  highlightedSeq: null,
  filesByArtifactId: new Map(),
  fallbackFilesByArtifactId: new Map(),
  membersByUserId: new Map(),
  messagesBySeq: new Map(),
  sessionsById: new Map(),
  runsById: new Map(),
  automationsById: new Map(),
};

function noopUnsubscribe(): void {
  // no-op
}

function addKeyedListener<K>(map: Map<K, Set<Listener>>, key: K, listener: Listener): () => void {
  let set = map.get(key);
  if (!set) {
    set = new Set();
    map.set(key, set);
  }
  set.add(listener);
  return () => {
    const current = map.get(key);
    if (!current) return;
    current.delete(listener);
    if (current.size === 0) map.delete(key);
  };
}

function notifyKeyed<K>(map: Map<K, Set<Listener>>, key: K): void {
  const set = map.get(key);
  if (!set) return;
  for (const listener of set) {
    listener();
  }
}

function notifySet(set: Set<Listener>): void {
  for (const listener of set) {
    listener();
  }
}

function collectChangedKeys<K, V>(prev: Map<K, V>, next: Map<K, V>, out: Set<K>): void {
  for (const [key, prevVal] of prev) {
    if (!Object.is(prevVal, next.get(key))) {
      out.add(key);
    }
  }
  for (const [key, nextVal] of next) {
    if (!prev.has(key) && nextVal !== undefined) {
      out.add(key);
    }
  }
}

function countQueuedAhead(run: SpaceRunSummary, runsById: Map<string, SpaceRunSummary>): number {
  if (run.state !== 'queued') return 0;
  const createdMs = Date.parse(run.created_at);
  let aheadTotal = 0;
  for (const other of runsById.values()) {
    if (other.run_id === run.run_id) continue;
    const sameScope = run.session_id
      ? other.session_id === run.session_id
      : run.is_space_assistant
        ? other.is_space_assistant
        : other.agent_id === run.agent_id;
    if (!sameScope) continue;
    if (other.state === 'running' || other.state === 'interrupted') {
      aheadTotal += 1;
    } else if (other.state === 'queued') {
      const otherMs = Date.parse(other.created_at);
      if (Number.isFinite(otherMs) && Number.isFinite(createdMs) && otherMs < createdMs) {
        aheadTotal += 1;
      }
    }
  }
  return aheadTotal;
}

export interface SpaceLookupStore {
  getSnapshot: () => SpaceLookupSnapshot;
  setSnapshot: (next: SpaceLookupSnapshot) => void;
  subscribeHighlight: (seq: number, listener: Listener) => () => void;
  subscribeMember: (userId: number, listener: Listener) => () => void;
  subscribeMessage: (seq: number, listener: Listener) => () => void;
  subscribeRun: (runId: string, listener: Listener) => () => void;
  subscribeRunsMap: (listener: Listener) => () => void;
  subscribeSessionArchived: (sessionId: string, listener: Listener) => () => void;
  subscribeAutomation: (id: string, listener: Listener) => () => void;
  subscribeFiles: (idsKey: string, includeFallback: boolean, listener: Listener) => () => void;
  getFileVersion: (idsKey: string, includeFallback: boolean) => number;
  resolveFileRefs: (idsKey: string, includeFallback: boolean) => FileRef[];
}

function createSpaceLookupStore(initial: SpaceLookupSnapshot): SpaceLookupStore {
  let snapshot = initial;
  const highlightListeners = new Map<number, Set<Listener>>();
  const memberListeners = new Map<number, Set<Listener>>();
  const messageListeners = new Map<number, Set<Listener>>();
  const runListeners = new Map<string, Set<Listener>>();
  const runsMapListeners = new Set<Listener>();
  const sessionArchivedListeners = new Map<string, Set<Listener>>();
  const automationListeners = new Map<string, Set<Listener>>();
  const fileListeners = new Map<string, Set<Listener>>();
  const fallbackFileListeners = new Map<string, Set<Listener>>();
  const fileVersions = new Map<string, number>();
  const fallbackFileVersions = new Map<string, number>();

  const bumpVersion = (versions: Map<string, number>, key: string) => {
    versions.set(key, (versions.get(key) ?? 0) + 1);
  };

  const setSnapshot = (next: SpaceLookupSnapshot) => {
    const prev = snapshot;
    snapshot = next;

    if (prev.highlightedSeq !== next.highlightedSeq) {
      if (prev.highlightedSeq !== null) notifyKeyed(highlightListeners, prev.highlightedSeq);
      if (next.highlightedSeq !== null) notifyKeyed(highlightListeners, next.highlightedSeq);
    }

    if (prev.membersByUserId !== next.membersByUserId && memberListeners.size > 0) {
      const changed = new Set<number>();
      for (const userId of memberListeners.keys()) {
        if (!Object.is(prev.membersByUserId.get(userId), next.membersByUserId.get(userId))) {
          changed.add(userId);
        }
      }
      for (const userId of changed) notifyKeyed(memberListeners, userId);
    }

    if (prev.messagesBySeq !== next.messagesBySeq && messageListeners.size > 0) {
      const changed = new Set<number>();
      for (const seq of messageListeners.keys()) {
        if (!Object.is(prev.messagesBySeq.get(seq), next.messagesBySeq.get(seq))) {
          changed.add(seq);
        }
      }
      for (const seq of changed) notifyKeyed(messageListeners, seq);
    }

    if (prev.runsById !== next.runsById) {
      if (runListeners.size > 0) {
        const changed = new Set<string>();
        for (const runId of runListeners.keys()) {
          if (!Object.is(prev.runsById.get(runId), next.runsById.get(runId))) {
            changed.add(runId);
          }
        }
        for (const runId of changed) notifyKeyed(runListeners, runId);
      }
      if (runsMapListeners.size > 0) {
        notifySet(runsMapListeners);
      }
    }

    if (prev.sessionsById !== next.sessionsById && sessionArchivedListeners.size > 0) {
      const changed = new Set<string>();
      for (const sessionId of sessionArchivedListeners.keys()) {
        const prevArchived = Boolean(prev.sessionsById.get(sessionId)?.archived);
        const nextArchived = Boolean(next.sessionsById.get(sessionId)?.archived);
        if (prevArchived !== nextArchived) changed.add(sessionId);
      }
      for (const sessionId of changed) notifyKeyed(sessionArchivedListeners, sessionId);
    }

    if (prev.automationsById !== next.automationsById && automationListeners.size > 0) {
      const changed = new Set<string>();
      for (const id of automationListeners.keys()) {
        if (!Object.is(prev.automationsById.get(id), next.automationsById.get(id))) {
          changed.add(id);
        }
      }
      for (const id of changed) notifyKeyed(automationListeners, id);
    }

    if (prev.filesByArtifactId !== next.filesByArtifactId) {
      const changedFiles = new Set<string>();
      collectChangedKeys(prev.filesByArtifactId, next.filesByArtifactId, changedFiles);
      for (const id of changedFiles) {
        bumpVersion(fileVersions, id);
        notifyKeyed(fileListeners, id);
      }
    }

    if (prev.fallbackFilesByArtifactId !== next.fallbackFilesByArtifactId) {
      const changedFallback = new Set<string>();
      collectChangedKeys(
        prev.fallbackFilesByArtifactId,
        next.fallbackFilesByArtifactId,
        changedFallback,
      );
      for (const id of changedFallback) {
        bumpVersion(fallbackFileVersions, id);
        notifyKeyed(fallbackFileListeners, id);
      }
    }
  };

  return {
    getSnapshot: () => snapshot,
    setSnapshot,
    subscribeHighlight: (seq, listener) => addKeyedListener(highlightListeners, seq, listener),
    subscribeMember: (userId, listener) => addKeyedListener(memberListeners, userId, listener),
    subscribeMessage: (seq, listener) => addKeyedListener(messageListeners, seq, listener),
    subscribeRun: (runId, listener) => addKeyedListener(runListeners, runId, listener),
    subscribeRunsMap: (listener) => {
      runsMapListeners.add(listener);
      return () => {
        runsMapListeners.delete(listener);
      };
    },
    subscribeSessionArchived: (sessionId, listener) =>
      addKeyedListener(sessionArchivedListeners, sessionId, listener),
    subscribeAutomation: (id, listener) => addKeyedListener(automationListeners, id, listener),
    subscribeFiles: (idsKey, includeFallback, listener) => {
      const ids = idsKey.split('\0');
      const unsubscribes: Array<() => void> = [];
      for (const id of ids) {
        unsubscribes.push(addKeyedListener(fileListeners, id, listener));
        if (includeFallback) {
          unsubscribes.push(addKeyedListener(fallbackFileListeners, id, listener));
        }
      }
      return () => {
        for (const unsub of unsubscribes) unsub();
      };
    },
    getFileVersion: (idsKey, includeFallback) => {
      const ids = idsKey.split('\0');
      let sum = 0;
      for (const id of ids) {
        sum += fileVersions.get(id) ?? 0;
        if (includeFallback) {
          sum += fallbackFileVersions.get(id) ?? 0;
        }
      }
      return sum;
    },
    resolveFileRefs: (idsKey, includeFallback) => {
      const ids = idsKey.split('\0');
      const refs: FileRef[] = [];
      for (const id of ids) {
        const file = snapshot.filesByArtifactId.get(id);
        if (file) {
          refs.push(spaceFileToRef(file));
          continue;
        }
        if (includeFallback) {
          const fallback = snapshot.fallbackFilesByArtifactId.get(id);
          if (fallback) refs.push(fallback);
        }
      }
      return refs;
    },
  };
}

const FALLBACK_STORE = createSpaceLookupStore(EMPTY_SPACE_LOOKUP_SNAPSHOT);

const SpaceLookupStoreContext = createContext<SpaceLookupStore>(FALLBACK_STORE);

export interface SpaceLookupProviderProps extends SpaceLookupSnapshot {
  children: ReactNode;
}

/** 协作群易变查询字典订阅容器：同步更新 store，仅通知订阅值实际变化的监听器。 */
export function SpaceLookupProvider({
  highlightedSeq,
  filesByArtifactId,
  fallbackFilesByArtifactId,
  membersByUserId,
  messagesBySeq,
  sessionsById,
  runsById,
  automationsById,
  children,
}: SpaceLookupProviderProps) {
  const [store] = useState(() =>
    createSpaceLookupStore({
      highlightedSeq,
      filesByArtifactId,
      fallbackFilesByArtifactId,
      membersByUserId,
      messagesBySeq,
      sessionsById,
      runsById,
      automationsById,
    }),
  );

  useLayoutEffect(() => {
    store.setSnapshot({
      highlightedSeq,
      filesByArtifactId,
      fallbackFilesByArtifactId,
      membersByUserId,
      messagesBySeq,
      sessionsById,
      runsById,
      automationsById,
    });
  }, [
    automationsById,
    fallbackFilesByArtifactId,
    filesByArtifactId,
    highlightedSeq,
    membersByUserId,
    messagesBySeq,
    runsById,
    sessionsById,
    store,
  ]);

  return (
    <SpaceLookupStoreContext.Provider value={store}>{children}</SpaceLookupStoreContext.Provider>
  );
}

export function useIsSpaceSeqHighlighted(seq: number | null | undefined): boolean {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      seq !== null && seq !== undefined
        ? store.subscribeHighlight(seq, onStoreChange)
        : noopUnsubscribe,
    [seq, store],
  );
  return useSyncExternalStore(
    subscribe,
    () => seq !== null && seq !== undefined && store.getSnapshot().highlightedSeq === seq,
    () => false,
  );
}

export function useSpaceMember(userId: number | null | undefined): SpaceMember | undefined {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      userId !== null && userId !== undefined
        ? store.subscribeMember(userId, onStoreChange)
        : noopUnsubscribe,
    [store, userId],
  );
  return useSyncExternalStore(
    subscribe,
    () =>
      userId !== null && userId !== undefined
        ? store.getSnapshot().membersByUserId.get(userId)
        : undefined,
    () => undefined,
  );
}

export function useSpaceMessageBySeq(seq: number | null | undefined): SpaceMessage | undefined {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      seq !== null && seq !== undefined
        ? store.subscribeMessage(seq, onStoreChange)
        : noopUnsubscribe,
    [seq, store],
  );
  return useSyncExternalStore(
    subscribe,
    () =>
      seq !== null && seq !== undefined ? store.getSnapshot().messagesBySeq.get(seq) : undefined,
    () => undefined,
  );
}

export function useSpaceRunById(runId: string | null | undefined): SpaceRunSummary | undefined {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      runId ? store.subscribeRun(runId, onStoreChange) : noopUnsubscribe,
    [runId, store],
  );
  return useSyncExternalStore(
    subscribe,
    () => (runId ? store.getSnapshot().runsById.get(runId) : undefined),
    () => undefined,
  );
}

export function useSpaceSessionArchived(sessionId: string | null | undefined): boolean {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      sessionId ? store.subscribeSessionArchived(sessionId, onStoreChange) : noopUnsubscribe,
    [sessionId, store],
  );
  return useSyncExternalStore(
    subscribe,
    () => (sessionId ? Boolean(store.getSnapshot().sessionsById.get(sessionId)?.archived) : false),
    () => false,
  );
}

export function useSpaceFileRefs(
  artifactIds: string[] | undefined,
  includeFallback = false,
): FileRef[] {
  const store = useContext(SpaceLookupStoreContext);
  const key = artifactIds && artifactIds.length > 0 ? artifactIds.join('\0') : '';
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      key ? store.subscribeFiles(key, includeFallback, onStoreChange) : noopUnsubscribe,
    [includeFallback, key, store],
  );
  const version = useSyncExternalStore(
    subscribe,
    () => (key ? store.getFileVersion(key, includeFallback) : 0),
    () => 0,
  );
  return useMemo(
    () => (key && version >= 0 ? store.resolveFileRefs(key, includeFallback) : EMPTY_FILE_REFS),
    [includeFallback, key, store, version],
  );
}

export function useSpaceQueuedAheadCount(run: SpaceRunSummary | undefined): number {
  const store = useContext(SpaceLookupStoreContext);
  const isQueued = run?.state === 'queued';
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      isQueued ? store.subscribeRunsMap(onStoreChange) : noopUnsubscribe,
    [isQueued, store],
  );
  return useSyncExternalStore(
    subscribe,
    () => (run && isQueued ? countQueuedAhead(run, store.getSnapshot().runsById) : 0),
    () => 0,
  );
}

export function useSpaceAutomationById(id: string | null | undefined): SpaceAutomation | undefined {
  const store = useContext(SpaceLookupStoreContext);
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      id ? store.subscribeAutomation(id, onStoreChange) : noopUnsubscribe,
    [id, store],
  );
  return useSyncExternalStore(
    subscribe,
    () => (id ? store.getSnapshot().automationsById.get(id) : undefined),
    () => undefined,
  );
}
