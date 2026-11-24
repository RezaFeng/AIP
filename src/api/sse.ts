import type { AGUIEvent } from '@ag-ui/core';
import type { RunFrame } from './chat';

export interface SseMessage {
  id?: string;
  event?: string;
  data: string;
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
      let lineEnd: number;
      while ((lineEnd = buffer.search(/\r\n|\r|\n/)) !== -1) {
        if (!done && buffer[lineEnd] === '\r' && lineEnd === buffer.length - 1) break;
        const eol = buffer[lineEnd] === '\r' && buffer[lineEnd + 1] === '\n' ? 2 : 1;
        const line = buffer.slice(0, lineEnd);
        buffer = buffer.slice(lineEnd + eol);
        const msg = processLine(line);
        if (msg) yield msg;
      }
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

/** 解析 AG-UI SSE：只取标准协议事件（无事件名），游标来自 id「业务运行ID:序号」。 */
export async function* readRunFrames(
  body: ReadableStream<Uint8Array>,
  runId: string,
): AsyncGenerator<RunFrame> {
  for await (const msg of parseSseStream(body)) {
    if (!msg.data || (msg.event && msg.event !== 'message')) continue;
    const sequence = Number(String(msg.id ?? '').slice(runId.length + 1));
    yield { sequence, event: JSON.parse(msg.data) as AGUIEvent };
  }
}
