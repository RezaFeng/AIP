import { useQuery } from '@tanstack/react-query';
import { runApi } from '@/api/chat';
import { applyFrame, emptyReply, isTerminalFrame, processSteps } from './reply';

export const runtimeKeys = {
  replay: (runId: string) => ['runs', runId, 'replay'] as const,
};

/** 历史轮次展开“运行过程”时按需回放已持久化的 AG-UI 事件帧。 */
export function useRunReplay(runId: string, enabled: boolean) {
  return useQuery({
    queryKey: runtimeKeys.replay(runId),
    enabled,
    staleTime: Infinity,
    retry: false,
    queryFn: async ({ signal }) => {
      let reply = emptyReply(runId);
      for await (const ev of runApi.observe(runId, 0, signal, false)) {
        if (ev.kind !== 'frame') continue;
        reply = applyFrame(reply, ev.frame);
        if (isTerminalFrame(ev.frame)) break;
      }
      return processSteps(reply);
    },
  });
}
