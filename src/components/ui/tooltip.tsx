'use client';

import * as React from 'react';
import {
  Tooltip as TooltipPrimitive,
  TooltipArrow as TooltipArrowPrimitive,
  TooltipContent as TooltipContentPrimitive,
  TooltipProvider as TooltipProviderPrimitive,
  TooltipTrigger as TooltipTriggerPrimitive,
} from '@animate-ui/react/primitives/tooltip';
import { cn } from '@/lib/utils';

function TooltipProvider({
  openDelay = 280,
  closeDelay = 200,
  ...props
}: React.ComponentProps<typeof TooltipProviderPrimitive>) {
  return (
    <TooltipProviderPrimitive
      data-slot="tooltip-provider"
      openDelay={openDelay}
      closeDelay={closeDelay}
      {...props}
    />
  );
}

function Tooltip({
  side = 'top',
  sideOffset = 6,
  ...props
}: React.ComponentProps<typeof TooltipPrimitive>) {
  return <TooltipPrimitive data-slot="tooltip" side={side} sideOffset={sideOffset} {...props} />;
}

function TooltipTrigger({ ...props }: React.ComponentProps<typeof TooltipTriggerPrimitive>) {
  return <TooltipTriggerPrimitive data-slot="tooltip-trigger" {...props} />;
}

function TooltipContent({
  className,
  children,
  ...props
}: Omit<
  Extract<React.ComponentProps<typeof TooltipContentPrimitive>, { asChild?: false }>,
  'children' | 'asChild'
> & {
  children?: React.ReactNode;
}) {
  return (
    <TooltipContentPrimitive
      className={cn(
        'z-50 w-fit rounded-md bg-foreground px-3 py-1.5 text-xs text-balance text-background shadow-md',
        className,
      )}
      {...props}
    >
      {children}
      <TooltipArrowPrimitive className="fill-foreground" width={10} height={5} tipRadius={1} />
    </TooltipContentPrimitive>
  );
}

export { Tooltip, TooltipTrigger, TooltipContent, TooltipProvider };
