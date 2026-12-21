import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { AnimatePresence, motion } from 'motion/react';
import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';

interface Props {
  /** 控制入退场唯一键；为空时不渲染。 */
  dockKey?: string;
  className?: string;
  dataAttr?: string;
  children?: ReactNode;
}

/** 统一的人工中断审批停靠容器（spring.pop 合成层入退场动画，自动尊重减少动效）。 */
export function ApprovalDock({ dockKey, className, dataAttr, children }: Props) {
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);

  return (
    <AnimatePresence initial={false}>
      {dockKey && (
        <motion.div
          key={dockKey}
          data-space-approval-dock={dataAttr}
          initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
          animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
          exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
          transition={popTransition}
          className={cn('relative z-10 mb-2 origin-bottom', className)}
        >
          {children}
        </motion.div>
      )}
    </AnimatePresence>
  );
}
