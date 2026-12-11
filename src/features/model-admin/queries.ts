import { useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import { modelApi, providerApi, type ConnectionTest, type Provider } from '@/api/models';

const keys = {
  kinds: ['provider-kinds'],
  providers: ['providers'],
  models: ['models'],
  defaults: ['model-defaults'],
  providerTest: (id: number) => ['provider-test', id],
};

export const useProviderKinds = () =>
  useQuery({ queryKey: keys.kinds, queryFn: providerApi.kinds, staleTime: Infinity });

export const useProviders = () => useQuery({ queryKey: keys.providers, queryFn: providerApi.list });

export const useModels = () => useQuery({ queryKey: keys.models, queryFn: modelApi.list });

export const useModelDefaults = () =>
  useQuery({ queryKey: keys.defaults, queryFn: modelApi.defaults });

/** 后端不保存连接状态：进入页面时检测启用的供应商，5 分钟内复用结果。 */
export function useProviderTests(providers: Provider[]) {
  return useQueries({
    queries: providers.map((p) => ({
      queryKey: keys.providerTest(p.id),
      queryFn: () => providerApi.test(p.id),
      enabled: p.status === 1,
      staleTime: 5 * 60_000,
    })),
  });
}

export function useModelAdminCache() {
  const client = useQueryClient();
  return {
    refreshProviders: () => client.invalidateQueries({ queryKey: keys.providers }),
    refreshModels: () =>
      Promise.all([
        client.invalidateQueries({ queryKey: keys.models }),
        client.invalidateQueries({ queryKey: keys.defaults }),
      ]),
    retestProvider: (id: number) => client.invalidateQueries({ queryKey: keys.providerTest(id) }),
    putProviderTest: (id: number, result: ConnectionTest) =>
      client.setQueryData(keys.providerTest(id), result),
  };
}
