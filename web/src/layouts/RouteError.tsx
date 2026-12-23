import { CircleAlert } from 'lucide-react';
import { useRouteError } from 'react-router';
import { Button } from '@/components/ui/button';

/** 路由渲染异常时的兜底页，避免出现框架默认的错误堆栈。 */
export function RouteError() {
  const error = useRouteError() as Error | undefined;
  return (
    <main className="flex min-h-dvh flex-col items-center justify-center gap-4 bg-background px-4 text-center">
      <span className="inline-flex size-12 items-center justify-center rounded-xl bg-[var(--nw-error-bg)] text-[var(--nw-error)]">
        <CircleAlert className="size-6" />
      </span>
      <div className="flex flex-col gap-1.5">
        <h1 className="text-xl font-semibold text-foreground">页面出了点问题</h1>
        <p className="max-w-md text-sm text-muted-foreground">{error?.message ?? '请刷新后重试'}</p>
      </div>
      <Button onClick={() => window.location.reload()}>刷新页面</Button>
    </main>
  );
}
