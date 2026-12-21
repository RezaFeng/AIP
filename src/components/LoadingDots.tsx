import { useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { motion } from 'motion/react';

const DOT_INDICES = [0, 1, 2] as const;
const DOT_BASE_TRANSITION = {
  duration: 1.2,
  repeat: Infinity,
  delay: 0.16,
  ease: [0.45, 0, 0.55, 1] as const,
};

/** 三个圆点依次起伏，形成从左到右的波动，表示“仍在进行”；开启减少动效时仅保留透明度呼吸。 */
export function LoadingDots() {
  const reduce = useShouldReduceMotion();
  const baseTransition = useTempoTransition(DOT_BASE_TRANSITION);
  const stepDelay = baseTransition.delay ?? DOT_BASE_TRANSITION.delay;

  return (
    <span className="inline-flex h-[1em] items-end gap-[3px] pb-[0.15em]" aria-hidden>
      {DOT_INDICES.map((idx) => (
        <motion.i
          key={idx}
          className="size-1 rounded-full bg-current"
          animate={
            reduce ? { opacity: [0.35, 1, 0.35] } : { opacity: [0.4, 1, 0.4], y: [0, -4, 0] }
          }
          transition={{
            ...baseTransition,
            delay: idx * stepDelay,
          }}
        />
      ))}
    </span>
  );
}
