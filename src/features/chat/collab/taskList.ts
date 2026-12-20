import type { TaskListSnapshot } from '@/api/chat';

export interface TaskProgressSummary {
  stepLabel: string;
  detail?: string;
  tone: 'running' | 'success' | 'error' | 'muted';
}

/** 按 revision 单调递增规则合并多来源任务清单快照；同版本或缺失 revision 时保留优先级靠前的非空快照。 */
export function mergeTaskList(
  ...candidates: Array<TaskListSnapshot | null | undefined>
): TaskListSnapshot | undefined {
  let best: TaskListSnapshot | undefined;
  for (const candidate of candidates) {
    if (!candidate?.items?.length) continue;
    if (!best) {
      best = candidate;
      continue;
    }
    const candidateRev = candidate.revision ?? 0;
    const bestRev = best.revision ?? 0;
    if (candidateRev > bestRev) {
      best = candidate;
    }
  }
  return best;
}

/** 提炼任务清单的紧凑步骤进度，供协作空间任务列表卡片展示。 */
export function summarizeTaskProgress(
  taskList: TaskListSnapshot | null | undefined,
  options?: { finished?: boolean },
): TaskProgressSummary | null {
  const items = taskList?.items;
  if (!items || items.length === 0) return null;

  const total = items.length;
  const finished = Boolean(options?.finished);
  const inProgressIdx = items.findIndex((item) => item.status === 'in_progress');
  if (inProgressIdx !== -1) {
    return {
      stepLabel: `步骤 ${inProgressIdx + 1}/${total}`,
      detail: items[inProgressIdx].title,
      tone: finished ? 'muted' : 'running',
    };
  }

  const failedIdx = items.findIndex((item) => item.status === 'failed');
  if (failedIdx !== -1) {
    return {
      stepLabel: `步骤 ${failedIdx + 1}/${total}`,
      detail: items[failedIdx].title,
      tone: 'error',
    };
  }

  let completedCount = 0;
  let skippedCount = 0;
  let cancelledCount = 0;
  let firstPendingTitle: string | undefined;
  for (const item of items) {
    if (item.status === 'completed') completedCount += 1;
    else if (item.status === 'skipped') skippedCount += 1;
    else if (item.status === 'cancelled') cancelledCount += 1;
    else if (item.status === 'pending' && firstPendingTitle === undefined) {
      firstPendingTitle = item.title;
    }
  }

  if (completedCount === total) {
    return {
      stepLabel: `步骤 ${total}/${total}`,
      detail: '已完成全部步骤',
      tone: 'success',
    };
  }

  if (completedCount + skippedCount + cancelledCount === total) {
    return {
      stepLabel: `步骤 ${completedCount}/${total}`,
      detail: '已结束',
      tone: 'muted',
    };
  }

  if (completedCount > 0) {
    return {
      stepLabel: `步骤 ${completedCount}/${total}`,
      detail: firstPendingTitle,
      tone: 'muted',
    };
  }

  return {
    stepLabel: `共 ${total} 步`,
    detail: firstPendingTitle,
    tone: 'muted',
  };
}
