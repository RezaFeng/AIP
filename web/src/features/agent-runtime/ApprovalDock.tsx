import { Effect } from '@animate-ui/react/primitives/effects/effect';
import { spring, useTempoTransition } from '@animate-ui/react/utils/motion';
import { AnimatePresence } from 'motion/react';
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
  const popTransition = useTempoTransition(spring.pop);

  return (
    <AnimatePresence initial={false}>
      {dockKey && (
        <Effect
          key={dockKey}
          data-space-approval-dock={dataAttr}
          slide={{ direction: 'up', offset: 10 }}
          fade
          zoom={{ initialScale: 0.985 }}
          transition={popTransition}
          className={cn('relative z-10 mb-2 origin-bottom', className)}
        >
          {children}
        </Effect>
      )}
    </AnimatePresence>
  );
}
