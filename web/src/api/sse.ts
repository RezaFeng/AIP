import type { AGUIEvent } from '@ag-ui/core';
import type { BlackboardSnapshot, RunStreamEvent, RunSummary } from './chat';

interface SseMessage {
  id?: string;
  event?: string;
  data: string;
}

/** 找到下一个 \r 或 \n 的下标；找不到返回 -1。 */
function findLineBreak(str: string, from: number): number {
  const lf = str.indexOf('\n', from);
  const cr = str.indexOf('\r', from);
  if (lf === -1) return cr;
  if (cr === -1) return lf;
  return cr < lf ? cr : lf;
}

/** 从原生 ReadableStream 解析标准 SSE 事件流（支持多字节跨块、CRLF/CR/LF、注释与多行 data）。 */
export async function* parseSseStream(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<SseMessage> {
  const reader = body.getReader();
  const decoder = new TextDecoder('utf-8');
  let buffer = '';
  let id: string | undefined;
  let event: string | undefined;
  let dataLines: string[] = [];

  const flush = (): SseMessage | undefined => {
    const hasPayload = id !== undefined || event !== undefined || dataLines.length > 0;
    const message: SseMessage | undefined = hasPayload
      ? { id, event, data: dataLines.join('\n') }
      : undefined;
    id = undefined;
    event = undefined;
    dataLines = [];
    return message;
  };

  const processLine = (line: string): SseMessage | undefined => {
    if (line === '') return flush();
    if (line.startsWith(':')) return undefined;
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    const raw = colon === -1 ? '' : line.slice(colon + 1);
    const value = raw.startsWith(' ') ? raw.slice(1) : raw;
    switch (field) {
      case 'id':
        if (!value.includes('\0')) id = value;
        break;
      case 'event':
        event = value;
        break;
      case 'data':
        dataLines.push(value);
        break;
    }
    return undefined;
  };

  try {
    for (;;) {
      const { done, value } = await reader.read();
      buffer += done ? decoder.decode() : decoder.decode(value, { stream: true });
      let offset = 0;
      let lineEnd: number;
      while ((lineEnd = findLineBreak(buffer, offset)) !== -1) {
        if (!done && buffer[lineEnd] === '\r' && lineEnd === buffer.length - 1) break;
        const eol = buffer[lineEnd] === '\r' && buffer[lineEnd + 1] === '\n' ? 2 : 1;
        const line = buffer.slice(offset, lineEnd);
        offset = lineEnd + eol;
        const msg = processLine(line);
        if (msg) yield msg;
      }
      if (offset > 0) buffer = buffer.slice(offset);
      if (done) {
        if (buffer) {
          const msg = processLine(buffer);
          if (msg) yield msg;
        }
        const trailing = flush();
        if (trailing) yield trailing;
        return;
      }
    }
  } finally {
    reader.releaseLock();
  }
}

function parseSequence(id: string | undefined, runId: string): number {
  const prefix = `${runId}:`;
  const raw = String(id ?? '');
  if (!raw.startsWith(prefix)) throw new Error('事件标识不匹配');
  const value = raw.slice(prefix.length);
  if (!/^[1-9]\d*$/.test(value)) throw new Error('事件游标无效');
  const sequence = Number(value);
  if (!Number.isSafeInteger(sequence)) throw new Error('事件游标无效');
  return sequence;
}

/** 解析运行 SSE：支持标准协议帧、run-state / resource 通知以及子代理多路复用事件。 */
export async function* readRunStream(
  body: ReadableStream<Uint8Array>,
  runId: string,
): AsyncGenerator<RunStreamEvent> {
  for await (const msg of parseSseStream(body)) {
    if (!msg.data) continue;
    if (!msg.event || msg.event === 'message') {
      const sequence = parseSequence(msg.id, runId);
      yield { kind: 'frame', frame: { sequence, event: JSON.parse(msg.data) as AGUIEvent } };
      continue;
    }
    if (msg.event === 'y-point.run-state') {
      yield { kind: 'run-state', run: JSON.parse(msg.data) as RunSummary };
      continue;
    }
    if (msg.event === 'y-point.resource') {
      const payload = JSON.parse(msg.data) as { artifactId?: string };
      yield { kind: 'resource', artifactId: payload.artifactId };
      continue;
    }
    if (msg.event === 'y-point.blackboard') {
      yield { kind: 'blackboard', blackboard: JSON.parse(msg.data) as BlackboardSnapshot };
      continue;
    }
    if (msg.event === 'y-point.subagent-state') {
      yield { kind: 'subagent-state', run: JSON.parse(msg.data) as RunSummary };
      continue;
    }
    if (msg.event === 'y-point.subagent-frame') {
      const payload = JSON.parse(msg.data) as {
        runId?: string;
        sequence?: number;
        event?: AGUIEvent;
      };
      if (
        typeof payload.runId === 'string' &&
        typeof payload.sequence === 'number' &&
        payload.event
      ) {
        yield {
          kind: 'subagent-frame',
          runId: payload.runId,
          frame: { sequence: payload.sequence, event: payload.event },
        };
      }
      continue;
    }
    if (msg.event === 'y-point.subagent-resource') {
      const payload = JSON.parse(msg.data) as { runId?: string; artifactId?: string };
      if (typeof payload.runId === 'string') {
        yield { kind: 'subagent-resource', runId: payload.runId, artifactId: payload.artifactId };
      }
    }
  }
}
