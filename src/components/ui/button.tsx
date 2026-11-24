import * as React from 'react';
import { Button as AnimateButton } from '@animate-ui/react/primitives/buttons/button';
import { cva, type VariantProps } from 'class-variance-authority';
import { LoaderCircle } from 'lucide-react';
import type { HTMLMotionProps } from 'motion/react';
import { cn } from '@/lib/utils';

const buttonVariants = cva(
  "inline-flex shrink-0 cursor-pointer items-center justify-center gap-2 rounded-md text-sm font-medium whitespace-nowrap transition-colors outline-none focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 disabled:pointer-events-none disabled:opacity-50 aria-invalid:border-destructive aria-invalid:ring-destructive/20 [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",
  {
    variants: {
      variant: {
        default: 'bg-primary text-primary-foreground hover:bg-primary/90',
        destructive:
          'bg-destructive text-white hover:bg-destructive/90 focus-visible:ring-destructive/20',
        outline:
          'border border-border bg-background shadow-xs hover:bg-accent hover:text-accent-foreground',
        secondary: 'bg-secondary text-secondary-foreground hover:bg-secondary/80',
        ghost: 'hover:bg-accent hover:text-accent-foreground',
        link: 'text-primary underline-offset-4 hover:underline',
      },
      size: {
        default: 'h-9 px-4 py-2 has-[>svg]:px-3',
        xs: "h-6 gap-1 rounded-md px-2 text-xs has-[>svg]:px-1.5 [&_svg:not([class*='size-'])]:size-3",
        sm: 'h-8 gap-1.5 rounded-md px-3 has-[>svg]:px-2.5',
        lg: 'h-10 rounded-md px-6 has-[>svg]:px-4',
        icon: 'size-9',
        'icon-xs': "size-6 rounded-md [&_svg:not([class*='size-'])]:size-3",
        'icon-sm': 'size-8',
        'icon-lg': 'size-10',
      },
    },
    defaultVariants: {
      variant: 'default',
      size: 'default',
    },
  },
);

type ButtonProps = Omit<HTMLMotionProps<'button'>, 'children'> &
  VariantProps<typeof buttonVariants> & {
    asChild?: boolean;
    loading?: boolean;
    hoverScale?: number;
    tapScale?: number;
    children?: React.ReactNode;
  };

function Button({
  className,
  variant = 'default',
  size = 'default',
  asChild = false,
  loading = false,
  disabled,
  children,
  hoverScale = 1,
  tapScale,
  ...props
}: ButtonProps) {
  const isDisabled = Boolean(disabled || loading);
  const shared = {
    'data-slot': 'button',
    'data-variant': variant,
    'data-size': size,
    disabled: isDisabled,
    hoverScale,
    tapScale: tapScale ?? (isDisabled ? 1 : 0.97),
    className: cn(buttonVariants({ variant, size, className })),
    ...props,
  };

  if (asChild && React.isValidElement(children)) {
    return (
      <AnimateButton asChild {...shared}>
        {children}
      </AnimateButton>
    );
  }

  return (
    <AnimateButton {...shared}>
      {loading && (
        <LoaderCircle
          className="size-4 animate-spin motion-reduce:animate-pulse"
          aria-hidden="true"
        />
      )}
      {children}
    </AnimateButton>
  );
}

export { Button, buttonVariants, type ButtonProps };
