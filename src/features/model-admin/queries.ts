import { keepPreviousData, useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  modelApi,
  providerApi,
  type ConnectionTest,
  type Provider,
  type StandardModel,
} from '@/api/models';

const keys = {
  kinds: ['provider-kinds'],
  providers: ['providers'],
  models: ['models'],
  defaults: ['model-defaults'],
  providerTest: (id: number) => ['provider-test', id],
  standardModels: (q: string) => ['standard-models', q] as const,
  standardModelDetail: (id: string) => ['standard-model-detail', id] as const,
};

export const useProviderKinds = () =>
  useQuery({ queryKey: keys.kinds, queryFn: providerApi.kinds, staleTime: Infinity });

export const useProviders = () => useQuery({ queryKey: keys.providers, queryFn: providerApi.list });

export const useModels = () => useQuery({ queryKey: keys.models, queryFn: modelApi.list });

export const useModelDefaults = () =>
  useQuery({ queryKey: keys.defaults, queryFn: modelApi.defaults });

export const useStandardModels = (q: string, enabled = true) =>
  useQuery({
    queryKey: keys.standardModels(q),
    queryFn: ({ signal }) => providerApi.standardModels({ q: q || undefined, limit: 50 }, signal),
    enabled,
    staleTime: 10 * 60_000,
    placeholderData: keepPreviousData,
  });

export const useStandardModelDetail = (canonicalId: string | null) =>
  useQuery({
    queryKey: keys.standardModelDetail(canonicalId ?? ''),
    queryFn: ({ signal }) =>
      providerApi.standardModels({ q: canonicalId ?? undefined, limit: 5 }, signal),
    enabled: Boolean(canonicalId),
    staleTime: Infinity,
    select: (items): StandardModel | null =>
      items.find((item) => item.canonical_id === canonicalId) ?? null,
  });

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
