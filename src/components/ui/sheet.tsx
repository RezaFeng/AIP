'use client';

import * as React from 'react';
import { Drawer as SheetPrimitive } from '@animate-ui/react/primitives/base-ui/drawer';
import { XIcon } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

type SheetSide = 'top' | 'right' | 'bottom' | 'left';

type SheetSwipeDirection = NonNullable<SheetPrimitive.Root.Props['swipeDirection']>;

function sideToSwipeDirection(side: SheetSide): SheetSwipeDirection {
  switch (side) {
    case 'right':
      return 'right';
    case 'left':
      return 'left';
    case 'top':
      return 'up';
    case 'bottom':
      return 'down';
  }
}

interface SheetSideContextValue {
  rootSide: SheetSide | undefined;
  setSide: (side: SheetSide) => void;
}

const SheetSideContext = React.createContext<SheetSideContextValue | null>(null);

function Sheet({
  side,
  swipeDirection,
  onOpenChange,
  ...props
}: SheetPrimitive.Root.Props & {
  side?: SheetSide;
}) {
  const [contentSide, setContentSide] = React.useState<SheetSide | null>(null);
  const effectiveSide: SheetSide = contentSide ?? side ?? 'right';
  const contextValue = React.useMemo<SheetSideContextValue>(
    () => ({ rootSide: side, setSide: setContentSide }),
    [side],
  );

  return (
    <SheetSideContext.Provider value={contextValue}>
      <SheetPrimitive.Root
        swipeDirection={swipeDirection ?? sideToSwipeDirection(effectiveSide)}
        onOpenChange={(next, details) => {
          // 下拉选框打开时按 Escape 只关闭选框本身，避免连带关掉整个抽屉
          if (
            !next &&
            details?.reason === 'escape-key' &&
            document.querySelector('[data-slot="combobox-content"][data-open]')
          ) {
            details.cancel();
            return;
          }
          onOpenChange?.(next, details);
        }}
        {...props}
      />
    </SheetSideContext.Provider>
  );
}

function SheetTrigger({ ...props }: SheetPrimitive.Trigger.Props) {
  return <SheetPrimitive.Trigger data-slot="sheet-trigger" {...props} />;
}

function SheetClose({ ...props }: SheetPrimitive.Close.Props) {
  return <SheetPrimitive.Close data-slot="sheet-close" {...props} />;
}

function SheetPortal({ ...props }: SheetPrimitive.Portal.Props) {
  return <SheetPrimitive.Portal data-slot="sheet-portal" {...props} />;
}

function SheetOverlay({ className, ...props }: SheetPrimitive.Backdrop.Props) {
  return (
    <SheetPrimitive.Backdrop
      data-slot="sheet-overlay"
      className={cn(
        'fixed inset-0 z-40 bg-black/10 supports-backdrop-filter:backdrop-blur-xs',
        className,
      )}
      {...props}
    />
  );
}

function SheetSwipeArea({ ...props }: SheetPrimitive.SwipeArea.Props) {
  return <SheetPrimitive.SwipeArea data-slot="sheet-swipe-area" {...props} />;
}

function SheetContent({
  className,
  children,
  side,
  showCloseButton = true,
  initialFocus,
  ref,
  ...props
}: SheetPrimitive.Popup.Props & {
  side?: SheetSide;
  showCloseButton?: boolean;
}) {
  const sideCtx = React.useContext(SheetSideContext);
  const resolvedSide: SheetSide = side ?? sideCtx?.rootSide ?? 'right';

  React.useLayoutEffect(() => {
    if (side !== undefined) {
      sideCtx?.setSide(side);
    }
  }, [side, sideCtx]);

  const popupRef = React.useRef<HTMLDivElement>(null);
  const mergedRef = React.useCallback(
    (node: HTMLDivElement | null) => {
      popupRef.current = node;
      if (typeof ref === 'function') ref(node);
      else if (ref) ref.current = node;
    },
    [ref],
  );

  return (
    <SheetPortal>
      <SheetOverlay />
      <SheetPrimitive.Viewport className="fixed inset-0 z-40">
        <SheetPrimitive.Popup
          ref={mergedRef}
          data-slot="sheet-content"
          data-side={resolvedSide}
          // 默认聚焦抽屉容器本身，避免跳过禁用输入框后把焦点落到首个 FieldLabel「?」图标上误弹 Tooltip
          initialFocus={initialFocus ?? popupRef}
          className={cn(
            'fixed z-40 flex flex-col gap-4 bg-popover bg-clip-padding text-sm text-popover-foreground shadow-[var(--nw-drawer-shadow)] outline-none',
            resolvedSide === 'right' && 'inset-y-0 right-0 h-full w-3/4 border-l sm:max-w-sm',
            resolvedSide === 'left' && 'inset-y-0 left-0 h-full w-3/4 border-r sm:max-w-sm',
            resolvedSide === 'top' && 'inset-x-0 top-0 h-auto border-b',
            resolvedSide === 'bottom' && 'inset-x-0 bottom-0 h-auto border-t',
            className,
          )}
          {...props}
        >
          <SheetPrimitive.Content className="contents">{children}</SheetPrimitive.Content>
          {showCloseButton && (
            <SheetPrimitive.Close
              data-slot="sheet-close"
              render={<Button variant="ghost" className="absolute top-3 right-3" size="icon-sm" />}
            >
              <XIcon />
              <span className="sr-only">关闭</span>
            </SheetPrimitive.Close>
          )}
        </SheetPrimitive.Popup>
      </SheetPrimitive.Viewport>
    </SheetPortal>
  );
}

function SheetHeader({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="sheet-header"
      className={cn('flex flex-col gap-1 border-b border-border px-6 py-4', className)}
      {...props}
    />
  );
}

function SheetFooter({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="sheet-footer"
      className={cn('mt-auto flex flex-col gap-2 border-t border-border px-6 py-4', className)}
      {...props}
    />
  );
}

function SheetTitle({ className, ...props }: SheetPrimitive.Title.Props) {
  return (
    <SheetPrimitive.Title
      data-slot="sheet-title"
      className={cn('text-base font-medium text-foreground', className)}
      {...props}
    />
  );
}

function SheetDescription({ className, ...props }: SheetPrimitive.Description.Props) {
  return (
    <SheetPrimitive.Description
      data-slot="sheet-description"
      className={cn('text-sm text-muted-foreground', className)}
      {...props}
    />
  );
}

export {
  Sheet,
  SheetTrigger,
  SheetClose,
  SheetContent,
  SheetHeader,
  SheetFooter,
  SheetTitle,
  SheetDescription,
  SheetSwipeArea,
};
