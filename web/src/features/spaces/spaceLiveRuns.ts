import {
  observeRun,
  stopGroup,
  subscribeRun,
  type RunCallbacks,
} from '@/features/agent-runtime/runObserver';

const MAX_AUTO_OBSERVED_RUNS = 2;

export interface EnsureSpaceRunOptions {
  /** 显式打开任务标签页时设为 true，不受自动观测数量上限约束。 */
  priority?: boolean;
  /** 打开已结束历史任务页时允许单次从游标 0 回放。 */
  replay?: boolean;
  /** 服务端 Run 创建时间戳（ms），避免刷新后计时器从 0 秒重算。 */
  initialStartedAt?: number;
}

const spaceGroup = (spaceId: string) => `space:${spaceId}`;

export function subscribeSpaceRunCallbacks(runId: string, callbacks: RunCallbacks): () => void {
  return subscribeRun(runId, callbacks);
}

/** 确保指定协作任务正在被统一运行观测底座观测（主时间线与任务标签页共用单连接）。 */
export function ensureSpaceRunObserved(
  spaceId: string,
  runId: string,
  options: EnsureSpaceRunOptions = {},
) {
  if (!spaceId || !runId) return;
  observeRun(runId, {
    group: spaceGroup(spaceId),
    maxInGroup: MAX_AUTO_OBSERVED_RUNS,
    evictOldestInGroup: false,
    priority: options.priority,
    replay: options.replay,
    fallbackStartedAt: options.initialStartedAt,
    includeChildren: true,
  });
}

/** 离开或切换协作群时中止该群全部活跃 SSE 连接（保留已收到的快照，切回时可继续）。 */
export function stopSpaceLiveRuns(spaceId: string) {
  stopGroup(spaceGroup(spaceId));
}
