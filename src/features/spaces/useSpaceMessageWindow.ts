import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type RefObject,
} from 'react';
import { toast } from 'sonner';
import { spaceApi, type SpaceMessage } from '@/api/spaces';
import { useSpaceCache, useSpaceMessages } from './queries';

export const SPACE_WINDOW_PAGE_SIZE = 50;
export const SPACE_MAX_WINDOW_MESSAGES = 120;
const HIGHLIGHT_DURATION_MS = 2600;

interface WindowSliceState {
  items: SpaceMessage[];
  hasOlder: boolean;
  hasNewer: boolean;
}

interface MessagePatch {
  withdrawn?: boolean;
  sessionId?: string | null;
  payloadPatch?: Record<string, unknown>;
}

type PendingScrollOp =
  | { kind: 'preserve_anchor'; anchorSeq: number; anchorTop: number; expectSeq?: number }
  | { kind: 'jump_bottom' }
  | { kind: 'locate_seq'; targetSeq: number; token: number };

interface UseSpaceMessageWindowOptions {
  spaceId: string;
  spaceLastSeq?: number;
  viewportRef: RefObject<HTMLDivElement | null>;
}

function mergeBySeqAsc(lists: SpaceMessage[][]): SpaceMessage[] {
  const bySeq = new Map<number, SpaceMessage>();
  for (const list of lists) {
    for (const msg of list) {
      bySeq.set(msg.seq, msg);
    }
  }
  return Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq);
}

function applyMessagePatches(
  items: SpaceMessage[],
  patchesBySeq: Record<number, MessagePatch>,
  withdrawnIds: Record<string, true>,
): SpaceMessage[] {
  const hasSeqPatches = Object.keys(patchesBySeq).length > 0;
  const hasWithdrawnIds = Object.keys(withdrawnIds).length > 0;
  if (!hasSeqPatches && !hasWithdrawnIds) return items;

  return items.map((msg) => {
    const patch = patchesBySeq[msg.seq];
    const isWithdrawnById = Boolean(withdrawnIds[msg.id]);
    if (!patch && !isWithdrawnById) return msg;

    const withdrawn = Boolean(msg.withdrawn || patch?.withdrawn || isWithdrawnById);
    const nextPayload = patch?.payloadPatch
      ? { ...(msg.payload ?? {}), ...patch.payloadPatch }
      : msg.payload;

    return {
      ...msg,
      withdrawn,
      content: withdrawn ? '已撤回该消息' : msg.content,
      session_id: patch?.sessionId !== undefined ? patch.sessionId : msg.session_id,
      payload: nextPayload,
    };
  });
}

function findAnchorElement(
  viewport: HTMLElement | null,
  preferEdge: 'top' | 'bottom',
): { anchorSeq: number; anchorTop: number } | null {
  if (!viewport) return null;
  const nodes = Array.from(viewport.querySelectorAll<HTMLElement>('[data-space-seq]'));
  if (nodes.length === 0) return null;

  const vpRect = viewport.getBoundingClientRect();
  let chosen: HTMLElement | null = null;

  if (preferEdge === 'top') {
    chosen =
      nodes.find((el) => el.getBoundingClientRect().bottom >= vpRect.top + 4) ?? nodes[0] ?? null;
  } else {
    for (let i = nodes.length - 1; i >= 0; i -= 1) {
      const rect = nodes[i].getBoundingClientRect();
      if (rect.top <= vpRect.bottom - 4) {
        chosen = nodes[i];
        break;
      }
    }
    if (!chosen) chosen = nodes[nodes.length - 1] ?? null;
  }

  if (!chosen) return null;
  const seq = Number(chosen.dataset.spaceSeq);
  if (!Number.isFinite(seq)) return null;
  return { anchorSeq: seq, anchorTop: chosen.getBoundingClientRect().top };
}

function scrollIntoViewAndWait(viewport: HTMLElement | null, target: HTMLElement): Promise<void> {
  return new Promise((resolve) => {
    const scrollResult: unknown = target.scrollIntoView({ behavior: 'smooth', block: 'center' });
    if (
      scrollResult !== null &&
      typeof scrollResult === 'object' &&
      'then' in scrollResult &&
      typeof (scrollResult as Promise<unknown>).then === 'function'
    ) {
      void (scrollResult as Promise<unknown>).then(
        () => resolve(),
        () => resolve(),
      );
      return;
    }

    let settled = false;
    let timer = 0;
    const finish = () => {
      if (settled) return;
      settled = true;
      window.clearTimeout(timer);
      viewport?.removeEventListener('scrollend', finish);
      resolve();
    };

    timer = window.setTimeout(finish, 450);
    if (viewport && 'onscrollend' in window) {
      viewport.addEventListener('scrollend', finish, { once: true });
    }
  });
}

/** 协作群长历史有界消息窗口：首屏仅拉最新 50 条，上下滑动与 around_seq 跳查始终保持 DOM <= 120 条。 */
export function useSpaceMessageWindow({
  spaceId,
  spaceLastSeq = 0,
  viewportRef,
}: UseSpaceMessageWindowOptions) {
  const cache = useSpaceCache();
  const tailQuery = useSpaceMessages(spaceId);

  const [slice, setSlice] = useState<WindowSliceState | null>(null);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [loadingNewer, setLoadingNewer] = useState(false);
  const [locating, setLocating] = useState(false);
  const [highlightedSeq, setHighlightedSeq] = useState<number | null>(null);
  const [patchesBySeq, setPatchesBySeq] = useState<Record<number, MessagePatch>>({});
  const [withdrawnIds, setWithdrawnIds] = useState<Record<string, true>>({});

  const pendingScrollRef = useRef<PendingScrollOp | null>(null);
  const locateTokenRef = useRef(0);
  const highlightTimerRef = useRef<number | null>(null);
  const loadingOlderRef = useRef(false);
  const loadingNewerRef = useRef(false);
  const suppressAutoLoadUntilRef = useRef(0);

  useEffect(
    () => () => {
      locateTokenRef.current += 1;
      if (highlightTimerRef.current !== null) {
        window.clearTimeout(highlightTimerRef.current);
      }
    },
    [],
  );

  const resolvedWindow = useMemo<WindowSliceState>(() => {
    const tailItems = tailQuery.data?.items ?? [];
    const tailHasMore = Boolean(tailQuery.data?.has_more);

    if (slice === null) {
      return {
        items: applyMessagePatches(tailItems, patchesBySeq, withdrawnIds),
        hasOlder: tailHasMore,
        hasNewer: false,
      };
    }

    let items = slice.items;
    let hasOlder = slice.hasOlder;
    if (!slice.hasNewer && tailItems.length > 0) {
      const merged = mergeBySeqAsc([slice.items, tailItems]);
      if (merged.length > SPACE_MAX_WINDOW_MESSAGES) {
        items = merged.slice(-SPACE_MAX_WINDOW_MESSAGES);
        hasOlder = true;
      } else {
        items = merged;
      }
    }

    return {
      items: applyMessagePatches(items, patchesBySeq, withdrawnIds),
      hasOlder,
      hasNewer: slice.hasNewer,
    };
  }, [patchesBySeq, slice, tailQuery.data, withdrawnIds]);

  const messages = resolvedWindow.items;
  const hasOlder = resolvedWindow.hasOlder;
  const hasNewer = resolvedWindow.hasNewer;

  const messagesRef = useRef(messages);
  const hasOlderRef = useRef(hasOlder);
  const hasNewerRef = useRef(hasNewer);
  useLayoutEffect(() => {
    messagesRef.current = messages;
    hasOlderRef.current = hasOlder;
    hasNewerRef.current = hasNewer;
  }, [hasNewer, hasOlder, messages]);

  const highlightElement = useCallback(
    (seq: number, token: number) => {
      const viewport = viewportRef.current;
      const target = viewport?.querySelector<HTMLElement>(`[data-space-seq="${seq}"]`);
      if (!target) return;

      void scrollIntoViewAndWait(viewport, target).then(() => {
        if (locateTokenRef.current !== token) return;
        suppressAutoLoadUntilRef.current = Date.now() + 300;
        setHighlightedSeq(seq);
        if (highlightTimerRef.current !== null) {
          window.clearTimeout(highlightTimerRef.current);
        }
        highlightTimerRef.current = window.setTimeout(() => {
          if (locateTokenRef.current === token) {
            setHighlightedSeq(null);
          }
        }, HIGHLIGHT_DURATION_MS);
      });
    },
    [viewportRef],
  );

  useEffect(() => {
    const pending = pendingScrollRef.current;
    const viewport = viewportRef.current;
    if (!pending || !viewport) return;

    const tryFlush = (): boolean => {
      const current = pendingScrollRef.current;
      const vp = viewportRef.current;
      if (!current || !vp) return true;

      if (current.kind === 'preserve_anchor') {
        if (
          current.expectSeq !== undefined &&
          !vp.querySelector(`[data-space-seq="${current.expectSeq}"]`)
        ) {
          return false;
        }
        const el = vp.querySelector<HTMLElement>(`[data-space-seq="${current.anchorSeq}"]`);
        if (el) {
          const delta = el.getBoundingClientRect().top - current.anchorTop;
          if (Math.abs(delta) > 0.5) {
            vp.scrollTop += delta;
          }
        }
        pendingScrollRef.current = null;
        return true;
      }

      if (current.kind === 'jump_bottom') {
        const latestSeq = messagesRef.current.at(-1)?.seq;
        if (latestSeq !== undefined && !vp.querySelector(`[data-space-seq="${latestSeq}"]`)) {
          return false;
        }
        pendingScrollRef.current = null;
        vp.scrollTop = vp.scrollHeight;
        return true;
      }

      if (current.kind === 'locate_seq') {
        const target = vp.querySelector<HTMLElement>(`[data-space-seq="${current.targetSeq}"]`);
        if (!target) return false;
        pendingScrollRef.current = null;
        highlightElement(current.targetSeq, current.token);
        return true;
      }

      return true;
    };

    if (tryFlush()) return;

    const observer = new MutationObserver(() => {
      if (tryFlush()) {
        observer.disconnect();
        window.clearTimeout(fallbackTimer);
      }
    });
    const listContainer = viewport.querySelector('[data-space-seq]')?.parentElement;
    if (listContainer) {
      observer.observe(listContainer, { childList: true, subtree: false });
    } else {
      observer.observe(viewport, { childList: true, subtree: true });
    }
    const fallbackTimer = window.setTimeout(() => {
      tryFlush();
      observer.disconnect();
    }, 1500);

    return () => {
      observer.disconnect();
      window.clearTimeout(fallbackTimer);
    };
  }, [highlightElement, messages, viewportRef]);

  const loadOlder = useCallback(async () => {
    const current = messagesRef.current;
    if (loadingOlderRef.current || !hasOlderRef.current || current.length === 0) return;

    const oldestSeq = current[0]?.seq;
    if (!oldestSeq) return;

    loadingOlderRef.current = true;
    setLoadingOlder(true);
    const anchor = findAnchorElement(viewportRef.current, 'top');
    try {
      const page = await spaceApi.messages(spaceId, {
        before_seq: oldestSeq,
        limit: SPACE_WINDOW_PAGE_SIZE,
      });
      const combined = mergeBySeqAsc([page.items, current]);
      const overflow = combined.length > SPACE_MAX_WINDOW_MESSAGES;
      const nextItems = overflow ? combined.slice(0, SPACE_MAX_WINDOW_MESSAGES) : combined;
      if (anchor) {
        pendingScrollRef.current = {
          kind: 'preserve_anchor',
          anchorSeq: anchor.anchorSeq,
          anchorTop: anchor.anchorTop,
          expectSeq: nextItems[0]?.seq,
        };
      }
      setSlice({
        items: nextItems,
        hasOlder: page.has_more,
        hasNewer: hasNewerRef.current || overflow,
      });
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '加载更早消息失败');
    } finally {
      loadingOlderRef.current = false;
      setLoadingOlder(false);
    }
  }, [spaceId, viewportRef]);

  const loadNewer = useCallback(async () => {
    const current = messagesRef.current;
    if (loadingNewerRef.current || !hasNewerRef.current || current.length === 0) return;

    const newestSeq = current[current.length - 1]?.seq;
    if (!newestSeq) return;

    loadingNewerRef.current = true;
    setLoadingNewer(true);
    const anchor = findAnchorElement(viewportRef.current, 'bottom');
    try {
      const page = await spaceApi.messages(spaceId, {
        after_seq: newestSeq,
        limit: SPACE_WINDOW_PAGE_SIZE,
      });
      const combined = mergeBySeqAsc([current, page.items]);
      const overflow = combined.length > SPACE_MAX_WINDOW_MESSAGES;
      const nextItems = overflow ? combined.slice(-SPACE_MAX_WINDOW_MESSAGES) : combined;
      if (anchor) {
        pendingScrollRef.current = {
          kind: 'preserve_anchor',
          anchorSeq: anchor.anchorSeq,
          anchorTop: anchor.anchorTop,
          expectSeq: nextItems.at(-1)?.seq,
        };
      }
      setSlice({
        items: nextItems,
        hasOlder: hasOlderRef.current || overflow,
        hasNewer: page.has_more,
      });
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '加载后续消息失败');
    } finally {
      loadingNewerRef.current = false;
      setLoadingNewer(false);
    }
  }, [spaceId, viewportRef]);

  const jumpToLatest = useCallback(() => {
    locateTokenRef.current += 1;
    suppressAutoLoadUntilRef.current = Date.now() + 900;
    pendingScrollRef.current = { kind: 'jump_bottom' };
    setHighlightedSeq(null);
    setSlice(null);
    void cache.refreshMessages(spaceId);
  }, [cache, spaceId]);

  const locateMessage = useCallback(
    async (seq: number) => {
      const token = ++locateTokenRef.current;
      suppressAutoLoadUntilRef.current = Date.now() + 1500;
      const current = messagesRef.current;
      if (current.some((m) => m.seq === seq)) {
        highlightElement(seq, token);
        return;
      }

      setLocating(true);
      try {
        const page = await spaceApi.messages(spaceId, {
          around_seq: seq,
          limit: SPACE_WINDOW_PAGE_SIZE,
        });
        if (locateTokenRef.current !== token) return;
        if (page.items.length === 0) {
          toast.info('目标消息不存在或已被清理');
          return;
        }
        const half = Math.max(1, Math.floor(SPACE_WINDOW_PAGE_SIZE / 2));
        const upperLimit = Math.max(1, SPACE_WINDOW_PAGE_SIZE - half);
        const beforeCount = page.items.filter((m) => m.seq <= seq).length;
        const afterCount = page.items.filter((m) => m.seq > seq).length;
        const tailSeq = page.items[page.items.length - 1]?.seq ?? 0;
        const computedHasNewer =
          (page.has_more && afterCount >= upperLimit) ||
          (spaceLastSeq > 0 && tailSeq < spaceLastSeq);
        const computedHasOlder = page.has_more && beforeCount >= half;

        const targetInItems = page.items.some((m) => m.seq === seq);
        if (!targetInItems) {
          toast.info(`未找到 #${seq}，已定位至附近上下文`);
        }

        const targetToHighlight = targetInItems
          ? seq
          : (page.items.find((m) => m.seq >= seq) ?? page.items[page.items.length - 1]).seq;

        suppressAutoLoadUntilRef.current = Date.now() + 1500;
        pendingScrollRef.current = {
          kind: 'locate_seq',
          targetSeq: targetToHighlight,
          token,
        };
        setSlice({
          items: page.items,
          hasOlder: computedHasOlder,
          hasNewer: computedHasNewer,
        });
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '定位消息失败');
      } finally {
        if (locateTokenRef.current === token) {
          setLocating(false);
        }
      }
    },
    [highlightElement, spaceId, spaceLastSeq],
  );

  const handleViewportScroll = useCallback(
    (viewport: HTMLElement) => {
      if (pendingScrollRef.current !== null || Date.now() < suppressAutoLoadUntilRef.current) {
        return;
      }
      if (viewport.scrollTop < 120 && hasOlderRef.current && !loadingOlderRef.current) {
        void loadOlder();
      }
      const distanceFromBottom = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
      if (distanceFromBottom < 120 && hasNewerRef.current && !loadingNewerRef.current) {
        void loadNewer();
      }
    },
    [loadNewer, loadOlder],
  );

  const patchWithdrawn = useCallback((messageId: string, seq?: number) => {
    setWithdrawnIds((prev) => ({ ...prev, [messageId]: true }));
    if (seq !== undefined) {
      setPatchesBySeq((prev) => ({
        ...prev,
        [seq]: { ...prev[seq], withdrawn: true },
      }));
    }
  }, []);

  const patchRunAutoSensed = useCallback(
    (
      seq: number,
      update: { autoSensed?: boolean; topicTitle?: string; sessionId?: string | null },
    ) => {
      const payloadPatch: Record<string, unknown> = {};
      if (update.autoSensed !== undefined) payloadPatch.auto_sensed = update.autoSensed;
      if (update.topicTitle !== undefined) payloadPatch.topic_title = update.topicTitle;
      setPatchesBySeq((prev) => ({
        ...prev,
        [seq]: {
          ...prev[seq],
          ...(update.sessionId !== undefined ? { sessionId: update.sessionId } : {}),
          ...(Object.keys(payloadPatch).length > 0
            ? { payloadPatch: { ...(prev[seq]?.payloadPatch ?? {}), ...payloadPatch } }
            : {}),
        },
      }));
    },
    [],
  );

  return useMemo(
    () => ({
      messages,
      isPending: tailQuery.isPending,
      hasOlder,
      hasNewer,
      loadingOlder,
      loadingNewer,
      locating,
      highlightedSeq,
      loadOlder,
      loadNewer,
      jumpToLatest,
      locateMessage,
      handleViewportScroll,
      patchWithdrawn,
      patchRunAutoSensed,
    }),
    [
      handleViewportScroll,
      hasNewer,
      hasOlder,
      highlightedSeq,
      jumpToLatest,
      loadNewer,
      loadOlder,
      locateMessage,
      loadingNewer,
      loadingOlder,
      locating,
      messages,
      patchRunAutoSensed,
      patchWithdrawn,
      tailQuery.isPending,
    ],
  );
}
