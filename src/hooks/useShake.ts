import { useCallback } from 'react';
import { useAnimate } from 'motion/react';
import {
  shift,
  transition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';

/** 表单字段校验失败时的轻微水平提示抖动；开启减少动效时自动跳过。 */
export function useShake<T extends HTMLElement>() {
  const [scope, animate] = useAnimate<T>();
  const reduce = useShouldReduceMotion();
  const timing = useTempoTransition(transition.shake);

  const shake = useCallback(() => {
    if (reduce || !scope.current) return;
    const s = shift.shake;
    void animate(
      scope.current,
      { x: [0, -s, s, -0.66 * s, 0.66 * s, -0.33 * s, 0.33 * s, 0] },
      timing,
    );
  }, [reduce, animate, scope, timing]);

  return [scope, shake] as const;
}
