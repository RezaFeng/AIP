export const TOOL_ACTIVITY_TYPE = 'agent.tool_activity';

export type ToolOperation =
  'read' | 'write' | 'edit' | 'list' | 'search' | 'mkdir' | 'delete' | 'move' | 'command' | 'other';

const KNOWN_OPERATIONS = new Set<string>([
  'read',
  'write',
  'edit',
  'list',
  'search',
  'mkdir',
  'delete',
  'move',
  'command',
  'other',
]);

export interface ToolActivity {
  summary?: string;
  operation?: ToolOperation;
  path?: string;
  diff?: string;
  diffTruncated?: boolean;
  additions?: number;
  deletions?: number;
  content?: string;
  contentTruncated?: boolean;
  pattern?: string;
  searchKind?: string;
  matchCount?: number;
  truncated?: boolean;
  entryCount?: number;
  command?: string;
  exitCode?: number | null;
  lineCount?: number | null;
}

const EXT_LANGUAGES: Record<string, string> = {
  py: 'python',
  ts: 'ts',
  tsx: 'tsx',
  js: 'js',
  jsx: 'jsx',
  json: 'json',
  md: 'markdown',
  yaml: 'yaml',
  yml: 'yaml',
  sh: 'bash',
  sql: 'sql',
  html: 'html',
  css: 'css',
  go: 'go',
  java: 'java',
  rs: 'rust',
  toml: 'toml',
  xml: 'xml',
};

function languageFromPath(path?: string): string {
  if (!path) return 'text';
  const base = path.split('/').pop() ?? '';
  const dot = base.lastIndexOf('.');
  if (dot <= 0 || dot === base.length - 1) return 'text';
  return EXT_LANGUAGES[base.slice(dot + 1).toLowerCase()] ?? 'text';
}

/** 校验并投影后端 ACTIVITY_SNAPSHOT(agent.tool_activity) 的负载。 */
export function parseToolActivity(
  content: unknown,
): { toolCallId: string; activity: ToolActivity } | null {
  if (!content || typeof content !== 'object' || Array.isArray(content)) return null;
  const raw = content as Record<string, unknown>;
  if (typeof raw.toolCallId !== 'string' || !raw.toolCallId) return null;

  const activity: ToolActivity = {};
  if (typeof raw.summary === 'string') activity.summary = raw.summary;
  if (typeof raw.operation === 'string' && KNOWN_OPERATIONS.has(raw.operation)) {
    activity.operation = raw.operation as ToolOperation;
  }
  if (typeof raw.path === 'string') activity.path = raw.path;
  if (typeof raw.diff === 'string') activity.diff = raw.diff;
  if (typeof raw.diffTruncated === 'boolean') activity.diffTruncated = raw.diffTruncated;
  if (typeof raw.additions === 'number') activity.additions = raw.additions;
  if (typeof raw.deletions === 'number') activity.deletions = raw.deletions;
  if (typeof raw.content === 'string') activity.content = raw.content;
  if (typeof raw.contentTruncated === 'boolean') activity.contentTruncated = raw.contentTruncated;
  if (typeof raw.pattern === 'string') activity.pattern = raw.pattern;
  if (typeof raw.searchKind === 'string') activity.searchKind = raw.searchKind;
  if (typeof raw.matchCount === 'number') activity.matchCount = raw.matchCount;
  if (typeof raw.truncated === 'boolean') activity.truncated = raw.truncated;
  if (typeof raw.entryCount === 'number') activity.entryCount = raw.entryCount;
  if (typeof raw.command === 'string') activity.command = raw.command;
  if (typeof raw.exitCode === 'number' || raw.exitCode === null) activity.exitCode = raw.exitCode;
  if (typeof raw.lineCount === 'number' || raw.lineCount === null) {
    activity.lineCount = raw.lineCount;
  }

  return { toolCallId: raw.toolCallId, activity };
}

/** 仅对已知结构化操作采用后端语义摘要，MCP 与其他工具保留目录名称。 */
export function activityTitle(a: ToolActivity | undefined): string | undefined {
  return a?.operation && a.operation !== 'other' ? a.summary : undefined;
}

/** 生成工具调用行下方的单行灰色元信息。 */
export function activityMeta(a: ToolActivity | undefined): string | undefined {
  if (!a) return undefined;
  const parts: string[] = [];

  switch (a.operation) {
    case 'edit':
      if (a.path) parts.push(a.path);
      if (typeof a.additions === 'number' && typeof a.deletions === 'number') {
        parts.push(`+${a.additions} −${a.deletions}`);
      }
      break;
    case 'write':
      if (a.path) parts.push(a.path);
      if (a.contentTruncated) parts.push('内容已截断');
      break;
    case 'read':
    case 'mkdir':
    case 'delete':
      if (a.path) parts.push(a.path);
      break;
    case 'search': {
      const head = a.pattern ? `「${a.pattern}」${a.path ? ` 于 ${a.path}` : ''}` : a.path;
      if (head) parts.push(head);
      if (typeof a.matchCount === 'number') {
        parts.push(`${a.matchCount} 处匹配${a.truncated ? '（已截断）' : ''}`);
      }
      break;
    }
    case 'list':
      if (a.path) parts.push(a.path);
      if (typeof a.entryCount === 'number') parts.push(`${a.entryCount} 项`);
      break;
    case 'command':
      if (a.exitCode !== undefined && a.exitCode !== null) {
        parts.push(`退出码 ${a.exitCode}`);
        if (a.lineCount !== undefined && a.lineCount !== null) {
          parts.push(`输出 ${a.lineCount} 行`);
        }
      }
      break;
    default:
      return undefined;
  }

  return parts.length > 0 ? parts.join(' · ') : undefined;
}

export interface ToolActivityDetail {
  kind: 'diff' | 'content' | 'command';
  language: string;
  code: string;
  truncatedNote?: string;
}

/** 提取可展开查看的执行详情（变更差异、写入内容或执行命令）。 */
export function activityDetail(a: ToolActivity | undefined): ToolActivityDetail | undefined {
  if (!a) return undefined;
  if (a.diff) {
    return {
      kind: 'diff',
      language: 'diff',
      code: a.diff,
      truncatedNote: a.diffTruncated ? '差异过长，仅显示前 8KB' : undefined,
    };
  }
  if (a.content) {
    return {
      kind: 'content',
      language: languageFromPath(a.path),
      code: a.content,
      truncatedNote: a.contentTruncated ? '内容过长，仅显示前 8KB' : undefined,
    };
  }
  if (a.command) {
    return { kind: 'command', language: 'bash', code: a.command };
  }
  return undefined;
}
