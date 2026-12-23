import type { ThreadMessageLike } from '@assistant-ui/react';
import { terminalStates, type FileRef, type RunState } from '@/api/chat';
import { answerOf, processSteps, type Reply, type Turn } from './reply';
import { isHumanInterrupt } from './subagentStatus';

export type ChatEntry =
  | { kind: 'user'; turn: Turn }
  | { kind: 'assistant'; turn: Turn; reply: Reply; queuedBehindActive?: boolean };

export interface ProcessPartData {
  reply: Reply;
  showWhilePending?: boolean;
}

export interface NoticePartData {
  state: RunState;
  failureCode: string | null;
}

export interface ArtifactsPartData {
  files: FileRef[];
}

export interface QueuedPartData {
  runId: string;
  version?: number;
  initialText: string;
  isHandoff: boolean;
}

function isUnstartedCancelledTurn(turn: Turn): boolean {
  const { reply } = turn;
  return (
    reply.state === 'cancelled' &&
    reply.startedAt === undefined &&
    processSteps(reply).length === 0 &&
    !answerOf(reply).trim() &&
    reply.artifacts.length === 0 &&
    reply.subagents.length === 0
  );
}

/**
 * 构建供 assistant-ui 消费的扁平消息序列：
 * 已完成的历史轮次通过 WeakMap 按 Turn 引用缓存，流式 50ms 刷新时只重算正在生成的那一轮。
 */
export function buildChatEntries(
  turns: Turn[],
  liveReply: Reply | undefined,
  cache?: WeakMap<Turn, readonly [ChatEntry, ChatEntry]>,
  hiddenRunIds?: ReadonlySet<string>,
): ChatEntry[] {
  const entries: ChatEntry[] = [];
  const hasActiveLive = Boolean(liveReply && !terminalStates.has(liveReply.state));
  let hasPriorActive = false;
  let matchedLive = false;

  for (const turn of turns) {
    if (liveReply && turn.runId === liveReply.runId) {
      matchedLive = true;
      const reply: Reply = {
        ...liveReply,
        agentId: liveReply.agentId ?? turn.reply.agentId,
        agentName: liveReply.agentName ?? turn.reply.agentName,
        handoffFromRunId: liveReply.handoffFromRunId ?? turn.reply.handoffFromRunId,
        handoffFromAgentName: liveReply.handoffFromAgentName ?? turn.reply.handoffFromAgentName,
        handoffReason: liveReply.handoffReason ?? turn.reply.handoffReason,
        artifacts: liveReply.artifacts.length > 0 ? liveReply.artifacts : turn.reply.artifacts,
        startedAt: liveReply.startedAt ?? turn.reply.startedAt,
        elapsedMs: liveReply.elapsedMs ?? turn.reply.elapsedMs,
      };
      entries.push(
        { kind: 'user', turn },
        { kind: 'assistant', turn, reply, queuedBehindActive: false },
      );
      if (!terminalStates.has(reply.state)) {
        hasPriorActive = true;
      }
      continue;
    }

    if (hiddenRunIds?.has(turn.runId) || isUnstartedCancelledTurn(turn)) {
      continue;
    }

    if (terminalStates.has(turn.reply.state)) {
      const cached = cache?.get(turn);
      if (cached) {
        entries.push(cached[0], cached[1]);
        continue;
      }
      const pair: readonly [ChatEntry, ChatEntry] = [
        { kind: 'user', turn },
        { kind: 'assistant', turn, reply: turn.reply },
      ];
      cache?.set(turn, pair);
      entries.push(pair[0], pair[1]);
      continue;
    }

    const queuedBehindActive = turn.reply.state === 'queued' && (hasPriorActive || hasActiveLive);
    entries.push(
      { kind: 'user', turn },
      { kind: 'assistant', turn, reply: turn.reply, queuedBehindActive },
    );
    hasPriorActive = true;
  }

  // 兜底：若实时运行已开始但历史列表尚未含该轮（如竞态刷新），仍直接渲染流式回复避免丢失
  if (liveReply && !matchedLive) {
    const syntheticTurn: Turn = {
      runId: liveReply.runId,
      rewindable: false,
      question: {
        id: `live-${liveReply.runId}`,
        content: '',
        attachments: [],
        mentionedAgents: [],
        createTime: '',
      },
      reply: liveReply,
    };
    entries.push({ kind: 'assistant', turn: syntheticTurn, reply: liveReply });
  }
  return entries;
}

/** 将 y-point 的提问/回答条目映射为 assistant-ui ThreadMessageLike。 */
export function convertChatEntry(entry: ChatEntry): ThreadMessageLike {
  if (entry.kind === 'user') {
    const { turn } = entry;
    const createdAt = turn.question.createTime ? new Date(turn.question.createTime) : undefined;
    return {
      id: turn.question.id,
      role: 'user',
      content: [{ type: 'text', text: turn.question.content }],
      createdAt: createdAt && !Number.isNaN(createdAt.getTime()) ? createdAt : undefined,
      metadata: { custom: { turn } },
    };
  }

  const { turn, reply, queuedBehindActive } = entry;
  const finished = terminalStates.has(reply.state);
  const answer = answerOf(reply);
  const steps = processSteps(reply);
  const isQueuedBanner =
    Boolean(queuedBehindActive) && reply.state === 'queued' && steps.length === 0 && !answer.trim();
  const showWhilePending =
    !finished &&
    !isQueuedBanner &&
    !answer.trim() &&
    !isHumanInterrupt(reply.state, reply.interruptKind);
  const parts: NonNullable<Exclude<ThreadMessageLike['content'], string>[number]>[] = [];

  if (
    steps.length > 0 ||
    reply.subagents.length > 0 ||
    showWhilePending ||
    (finished && (reply.elapsedMs !== undefined || Boolean(reply.replayable)))
  ) {
    parts.push({
      type: 'data-turn-process',
      id: `process-${reply.runId}`,
      data: { reply, showWhilePending } satisfies ProcessPartData,
    });
  }
  if (isQueuedBanner) {
    parts.push({
      type: 'data-turn-queued',
      id: `queued-${reply.runId}`,
      data: {
        runId: reply.runId,
        version: reply.version,
        initialText: turn.question.content,
        isHandoff: Boolean(turn.question.handoffFromRunId || reply.handoffFromRunId),
      } satisfies QueuedPartData,
    });
  }
  if (answer.trim()) {
    parts.push({ type: 'text', text: answer });
  }
  if (reply.state === 'cancelled' || reply.state === 'failed' || reply.state === 'timed_out') {
    parts.push({
      type: 'data-turn-notice',
      id: `notice-${reply.runId}`,
      data: { state: reply.state, failureCode: reply.failureCode } satisfies NoticePartData,
    });
  }
  if (reply.artifacts.length > 0) {
    parts.push({
      type: 'data-turn-artifacts',
      id: `artifacts-${reply.runId}`,
      data: { files: reply.artifacts } satisfies ArtifactsPartData,
    });
  }

  const status = !finished
    ? ({ type: 'running' } as const)
    : reply.state === 'cancelled'
      ? ({ type: 'incomplete', reason: 'cancelled' } as const)
      : reply.state === 'failed' || reply.state === 'timed_out'
        ? ({ type: 'incomplete', reason: 'error' } as const)
        : ({ type: 'complete', reason: 'stop' } as const);

  return {
    id: `a-${turn.runId}`,
    role: 'assistant',
    content: parts,
    status,
    metadata: { custom: { turn, reply } },
  };
}
