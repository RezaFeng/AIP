'use client';

import * as React from 'react';
import {
  Tabs as TabsPrimitive,
  TabsContent as TabsContentPrimitive,
  TabsContents as TabsContentsPrimitive,
  TabsHighlight as TabsHighlightPrimitive,
  TabsHighlightItem as TabsHighlightItemPrimitive,
  TabsList as TabsListPrimitive,
  TabsTrigger as TabsTriggerPrimitive,
} from '@animate-ui/react/primitives/tabs';
import { cva, type VariantProps } from 'class-variance-authority';
import { cn } from '@/lib/utils';

const TabsListContext = React.createContext<{
  variant: 'default' | 'line';
}>({ variant: 'default' });

function Tabs({
  className,
  orientation = 'horizontal',
  ...props
}: React.ComponentProps<typeof TabsPrimitive>) {
  return (
    <TabsPrimitive
      orientation={orientation}
      className={cn('group/tabs flex gap-2 data-[orientation=horizontal]:flex-col', className)}
      {...props}
    />
  );
}

const tabsListVariants = cva(
  'group/tabs-list inline-flex w-fit items-center justify-center rounded-lg p-[3px] text-muted-foreground group-data-[orientation=horizontal]/tabs:h-9 group-data-[orientation=vertical]/tabs:h-fit group-data-[orientation=vertical]/tabs:flex-col data-[variant=line]:rounded-none',
  {
    variants: {
      variant: {
        default: 'bg-muted',
        line: 'gap-1 bg-transparent',
      },
    },
    defaultVariants: {
      variant: 'default',
    },
  },
);

function TabsList({
  className,
  variant = 'default',
  children,
  ...props
}: React.ComponentProps<typeof TabsListPrimitive> & VariantProps<typeof tabsListVariants>) {
  const resolvedVariant = variant ?? 'default';

  return (
    <TabsListContext.Provider value={{ variant: resolvedVariant }}>
      <TabsHighlightPrimitive
        className={cn(
          'pointer-events-none',
          resolvedVariant === 'line'
            ? 'inset-x-0 top-auto bottom-0 h-0.5 rounded-full bg-primary'
            : 'inset-0 rounded-md bg-background shadow-xs dark:border dark:border-input dark:bg-input/30',
        )}
      >
        <TabsListPrimitive
          data-variant={resolvedVariant}
          className={cn(tabsListVariants({ variant: resolvedVariant }), className)}
          {...props}
        >
          {children}
        </TabsListPrimitive>
      </TabsHighlightPrimitive>
    </TabsListContext.Provider>
  );
}

function TabsTrigger({
  className,
  value,
  disabled,
  ...props
}: Extract<React.ComponentProps<typeof TabsTriggerPrimitive>, { asChild?: false }>) {
  const { variant } = React.use(TabsListContext);

  return (
    <TabsHighlightItemPrimitive
      value={value}
      disabled={disabled}
      className={cn(
        'inline-flex items-center',
        variant === 'default' ? 'h-full flex-1' : 'flex-none',
      )}
    >
      <TabsTriggerPrimitive
        value={value}
        disabled={disabled}
        className={cn(
          "relative inline-flex h-[calc(100%-1px)] flex-1 cursor-pointer items-center justify-center gap-1.5 rounded-md border border-transparent px-2 py-1 text-sm font-medium whitespace-nowrap text-foreground/60 transition-[color,border-color] group-data-[orientation=vertical]/tabs:w-full group-data-[orientation=vertical]/tabs:justify-start hover:text-foreground focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 focus-visible:outline-1 focus-visible:outline-ring disabled:pointer-events-none disabled:opacity-50 group-data-[variant=line]/tabs-list:bg-transparent data-[state=active]:text-foreground dark:text-muted-foreground dark:hover:text-foreground dark:data-[state=active]:text-foreground [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",
          className,
        )}
        {...props}
      />
    </TabsHighlightItemPrimitive>
  );
}

function TabsContents({ className, ...props }: React.ComponentProps<typeof TabsContentsPrimitive>) {
  return <TabsContentsPrimitive className={cn(className)} {...props} />;
}

function TabsContent({ className, ...props }: React.ComponentProps<typeof TabsContentPrimitive>) {
  return <TabsContentPrimitive className={cn('flex-1 outline-none', className)} {...props} />;
}

export { Tabs, TabsList, TabsTrigger, TabsContents, TabsContent, tabsListVariants };
