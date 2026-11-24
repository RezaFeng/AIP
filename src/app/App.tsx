import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { XProvider } from '@ant-design/x';
import { AnimateUIProvider } from '@animate-ui/react/provider';
import { App as AntApp } from 'antd';
import { RouterProvider } from 'react-router';
import { Toaster } from '@/components/ui/sonner';
import { TooltipProvider } from '@/components/ui/tooltip';
import { router } from './router';
import { antdConfig } from './antdConfig';

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
});

export function App() {
  return (
    <AnimateUIProvider tempo={1}>
      <TooltipProvider>
        <XProvider {...antdConfig}>
          <AntApp>
            <QueryClientProvider client={queryClient}>
              <RouterProvider router={router} />
              <Toaster position="top-center" richColors />
            </QueryClientProvider>
          </AntApp>
        </XProvider>
      </TooltipProvider>
    </AnimateUIProvider>
  );
}
