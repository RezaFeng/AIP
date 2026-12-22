import { useQuery } from '@tanstack/react-query';
import { replayFinishedRun } from './runStreamEngine';

export const runtimeKeys = {
  replay: (runId: string) => ['runs', runId, 'replay'] as const,
};

/** 历史已结束运行按需回放完整 Reply（含步骤时间线、工具活动详情与子代理），个人与群聊共用缓存。 */
export function useRunReplay(runId: string, enabled: boolean) {
  return useQuery({
    queryKey: runtimeKeys.replay(runId),
    enabled: enabled && Boolean(runId),
    staleTime: Infinity,
    retry: false,
    queryFn: ({ signal }) => replayFinishedRun(runId, signal),
  });
}
