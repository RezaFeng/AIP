import type { ComponentPropsWithoutRef, ReactNode } from 'react';
import { cn } from '@/lib/utils';

/** 列表类页面公共外壳：页头 → 标签 → 筛选行 → 内容。 */
export function PageShell({ children, className, ...props }: ComponentPropsWithoutRef<'div'>) {
  return (
    <div
      className={cn('mx-auto flex w-full max-w-[1440px] flex-col gap-5 p-4 md:p-8', className)}
      {...props}
    >
      {children}
    </div>
  );
}

interface HeaderProps {
  title: ReactNode;
  description?: ReactNode;
  actions?: ReactNode;
  className?: string;
}

export function PageHeader({ title, description, actions, className }: HeaderProps) {
  return (
    <header className={cn('flex flex-wrap items-start justify-between gap-4', className)}>
      <div>
        <h1 className="text-xl leading-tight font-semibold tracking-tight text-foreground">
          {title}
        </h1>
        {description && <p className="mt-1.5 text-ui text-muted-foreground">{description}</p>}
      </div>
      {actions && <div className="flex flex-wrap items-center gap-3">{actions}</div>}
    </header>
  );
}

export function PageFilters({ children, className }: { children: ReactNode; className?: string }) {
  return <div className={cn('flex flex-wrap items-center gap-3', className)}>{children}</div>;
}
