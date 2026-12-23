import {
  shift,
  toCssTiming,
  transition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { useCallback, useRef } from 'react';

/** 表单字段校验失败时的轻微水平提示抖动；复用 Animate UI 节奏令牌与原生 WAAPI，开启减少动效时自动跳过。 */
export function useShake<T extends HTMLElement>() {
  const scope = useRef<T>(null);
  const animRef = useRef<Animation | null>(null);
  const reduce = useShouldReduceMotion();
  const timing = useTempoTransition(transition.shake);

  const shake = useCallback(() => {
    const el = scope.current;
    if (reduce || !el || typeof el.animate !== 'function') return;
    animRef.current?.cancel();
    const s = shift.shake;
    animRef.current = el.animate(
      [
        { transform: 'translateX(0px)' },
        { transform: `translateX(${-s}px)` },
        { transform: `translateX(${s}px)` },
        { transform: `translateX(${-0.66 * s}px)` },
        { transform: `translateX(${0.66 * s}px)` },
        { transform: `translateX(${-0.33 * s}px)` },
        { transform: `translateX(${0.33 * s}px)` },
        { transform: 'translateX(0px)' },
      ],
      toCssTiming(timing),
    );
  }, [reduce, timing]);

  return [scope, shake] as const;
}
