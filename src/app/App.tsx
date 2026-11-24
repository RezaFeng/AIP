import { AnimateUIProvider } from '@animate-ui/react/provider';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { RouterProvider } from 'react-router';
import { ConfirmDialogHost } from '@/components/ConfirmDialog';
import { Toaster } from '@/components/ui/sonner';
import { TooltipProvider } from '@/components/ui/tooltip';
import { router } from './router';

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
});

export function App() {
  return (
    <AnimateUIProvider tempo={0.75}>
      <TooltipProvider>
        <QueryClientProvider client={queryClient}>
          <RouterProvider router={router} />
          <ConfirmDialogHost />
          <Toaster position="top-center" richColors />
        </QueryClientProvider>
      </TooltipProvider>
    </AnimateUIProvider>
  );
}
