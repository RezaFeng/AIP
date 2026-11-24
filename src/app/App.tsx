import { StyleProvider } from '@ant-design/cssinjs';
import { XProvider } from '@ant-design/x';
import { AnimateUIProvider } from '@animate-ui/react/provider';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { App as AntApp } from 'antd';
import { RouterProvider } from 'react-router';
import { ConfirmDialogHost } from '@/components/ConfirmDialog';
import { Toaster } from '@/components/ui/sonner';
import { TooltipProvider } from '@/components/ui/tooltip';
import { antdConfig } from './antdConfig';
import { router } from './router';

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
});

export function App() {
  return (
    <AnimateUIProvider tempo={0.75}>
      <TooltipProvider>
        <StyleProvider layer>
          <XProvider {...antdConfig}>
            <AntApp>
              <QueryClientProvider client={queryClient}>
                <RouterProvider router={router} />
                <ConfirmDialogHost />
                <Toaster position="top-center" richColors />
              </QueryClientProvider>
            </AntApp>
          </XProvider>
        </StyleProvider>
      </TooltipProvider>
    </AnimateUIProvider>
  );
}
