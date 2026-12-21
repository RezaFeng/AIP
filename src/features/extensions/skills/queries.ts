import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { skillApi } from '@/api/extensions';
import { catalogKeys } from '@/hooks/useCatalogQueries';

/** 与对话页的 AI员工能力列表共用同一份技能列表缓存。 */
export function useSkills() {
  return useQuery({ queryKey: catalogKeys.skills, queryFn: skillApi.list });
}

export function useRefreshSkills() {
  const client = useQueryClient();
  return useCallback(() => client.invalidateQueries({ queryKey: catalogKeys.skills }), [client]);
}
