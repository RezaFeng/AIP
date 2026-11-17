import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { XProvider } from '@ant-design/x';
import { App as AntApp } from 'antd';
import { RouterProvider } from 'react-router';
import { router } from './router';
import { antdConfig } from './antdConfig';

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
});

export function App() {
  return (
    <XProvider {...antdConfig}>
      <AntApp>
        <QueryClientProvider client={queryClient}>
          <RouterProvider router={router} />
        </QueryClientProvider>
      </AntApp>
    </XProvider>
  );
}
