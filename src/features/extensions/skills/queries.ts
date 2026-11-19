import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { skillApi, type SkillSummary } from '@/api/extensions';
import { chatKeys } from '@/features/chat/queries';
import { unpublishedReason } from './publish';

/** 与对话页的 AI员工能力列表共用同一份技能列表缓存。 */
export function useSkills() {
  return useQuery({ queryKey: chatKeys.skills, queryFn: skillApi.list });
}

export function useRefreshSkills() {
  const client = useQueryClient();
  return useCallback(() => client.invalidateQueries({ queryKey: chatKeys.skills }), [client]);
}

/** 未发布技能的阻断原因，悬停状态时才请求。 */
export function useUnpublishedReason(skill: SkillSummary, enabled: boolean) {
  return useQuery({
    queryKey: [...chatKeys.skills, skill.id, 'unpublished-reason', skill.current_version],
    queryFn: () => unpublishedReason(skill),
    enabled,
  });
}
