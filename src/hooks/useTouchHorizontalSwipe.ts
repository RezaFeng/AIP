import { useCallback, useRef, type TouchEvent } from 'react';

export interface TouchHorizontalSwipeOptions {
  enabled?: boolean;
  onSwipeLeft?: () => void;
  onSwipeRight?: () => void;
}

export interface TouchHorizontalSwipeHandlers {
  onTouchStart: (event: TouchEvent<HTMLElement>) => void;
  onTouchEnd: (event: TouchEvent<HTMLElement>) => void;
  onTouchCancel: () => void;
}

interface TouchOrigin {
  id: number;
  x: number;
  y: number;
  time: number;
  target: Element | null;
}

const EDGE_DEAD_ZONE_PX = 16;
const MAX_VERTICAL_DRIFT_PX = 56;
const DIRECTION_RATIO = 1.8;
const MIN_DISTANCE_PX = 48;
const MIN_FLICK_DISTANCE_PX = 30;
const MIN_FLICK_VELOCITY = 0.45;
const SCROLL_EPSILON_PX = 2;

const OVERLAY_SELECTOR =
  '[role="dialog"], [role="alertdialog"], [data-slot="sheet-content"], [data-slot="combobox-content"][data-open], [data-slot="dropdown-menu-content"], [data-slot="popover-content"], [data-slot="context-menu-content"]';

const IGNORE_TARGET_SELECTOR =
  'input, textarea, select, [contenteditable="true"], pre, code, table, [data-streamdown="table-wrapper"], [data-swipe-ignore], [data-base-ui-swipe-ignore], [role="tablist"], [role="slider"]';

function hasActiveOverlay(): boolean {
  return document.querySelector(OVERLAY_SELECTOR) !== null;
}

function hasExpandedSelection(): boolean {
  const selection = window.getSelection();
  return Boolean(selection && !selection.isCollapsed);
}

function canScrollHorizontallyInDirection(
  target: Element | null,
  boundary: HTMLElement,
  dx: number,
): boolean {
  let node: Element | null = target;
  while (node) {
    if (node instanceof HTMLElement && node.scrollWidth > node.clientWidth + SCROLL_EPSILON_PX) {
      const overflowX = window.getComputedStyle(node).overflowX;
      if (overflowX === 'auto' || overflowX === 'scroll') {
        const canScrollLeft =
          dx < 0 && node.scrollLeft + node.clientWidth < node.scrollWidth - SCROLL_EPSILON_PX;
        const canScrollRight = dx > 0 && node.scrollLeft > SCROLL_EPSILON_PX;
        if (canScrollLeft || canScrollRight) {
          return true;
        }
      }
    }
    if (node === boundary) {
      break;
    }
    node = node.parentElement;
  }
  return false;
}

export function useTouchHorizontalSwipe({
  enabled = true,
  onSwipeLeft,
  onSwipeRight,
}: TouchHorizontalSwipeOptions): TouchHorizontalSwipeHandlers {
  const originRef = useRef<TouchOrigin | null>(null);

  const onTouchCancel = useCallback(() => {
    originRef.current = null;
  }, []);

  const onTouchStart = useCallback(
    (event: TouchEvent<HTMLElement>) => {
      if (!enabled || event.touches.length !== 1) {
        originRef.current = null;
        return;
      }

      const touch = event.touches[0];
      const startX = touch.clientX;
      if (startX < EDGE_DEAD_ZONE_PX || startX > window.innerWidth - EDGE_DEAD_ZONE_PX) {
        originRef.current = null;
        return;
      }

      if (hasActiveOverlay() || hasExpandedSelection()) {
        originRef.current = null;
        return;
      }

      const target = event.target instanceof Element ? event.target : null;
      if (target && target.closest(IGNORE_TARGET_SELECTOR)) {
        originRef.current = null;
        return;
      }

      originRef.current = {
        id: touch.identifier,
        x: startX,
        y: touch.clientY,
        time: Date.now(),
        target,
      };
    },
    [enabled],
  );

  const onTouchEnd = useCallback(
    (event: TouchEvent<HTMLElement>) => {
      const origin = originRef.current;
      originRef.current = null;

      if (!enabled || !origin || event.touches.length > 0) {
        return;
      }

      const touch = Array.from(event.changedTouches).find((item) => item.identifier === origin.id);
      if (!touch) {
        return;
      }

      if (hasActiveOverlay() || hasExpandedSelection()) {
        return;
      }

      const dx = touch.clientX - origin.x;
      const dy = touch.clientY - origin.y;
      const absDx = Math.abs(dx);
      const absDy = Math.abs(dy);
      const dt = Math.max(1, Date.now() - origin.time);
      const vx = absDx / dt;

      if (
        absDy > MAX_VERTICAL_DRIFT_PX ||
        absDx <= DIRECTION_RATIO * absDy ||
        (absDx < MIN_DISTANCE_PX && (absDx < MIN_FLICK_DISTANCE_PX || vx < MIN_FLICK_VELOCITY))
      ) {
        return;
      }

      if (canScrollHorizontallyInDirection(origin.target, event.currentTarget, dx)) {
        return;
      }

      if (dx < 0 && onSwipeLeft) {
        event.stopPropagation();
        onSwipeLeft();
      } else if (dx > 0 && onSwipeRight) {
        event.stopPropagation();
        onSwipeRight();
      }
    },
    [enabled, onSwipeLeft, onSwipeRight],
  );

  return { onTouchStart, onTouchEnd, onTouchCancel };
}
