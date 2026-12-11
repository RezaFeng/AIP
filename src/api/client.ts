import { useAuthStore } from '@/features/auth/authStore';
import { randomUuid } from '@/utils/id';

const BASE = '/api/v2';

/** 管理台偏移分页统一响应结构。 */
export interface Page<T> {
  items: T[];
  total: number;
  page: number;
  page_size: number;
}

/** 时间线与事件流游标分页统一响应结构。 */
export interface CursorPage<T> {
  items: T[];
  next_cursor: string | null;
  has_more: boolean;
}

export interface ValidationIssue {
  loc?: (string | number)[];
  field?: string;
  code: string;
  message: string;
}

/** RFC 9457 Problem Details 统一错误结构。 */
interface ProblemDetail {
  code?: string;
  title?: string;
  status?: number;
  detail?: string;
  request_id?: string;
  errors?: ValidationIssue[];
  data?: unknown;
}

interface BrowserSessionTokens {
  access_token: string;
  session_id: string;
  expires_in: number;
  token_type?: string;
}

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
    readonly data?: unknown,
    readonly requestId?: string,
    readonly errors?: ValidationIssue[],
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

export interface RequestOptions extends Omit<RequestInit, 'body'> {
  json?: unknown;
  body?: BodyInit;
}

/** 构造 v2 乐观锁请求头。 */
export function ifMatch(version: number): Record<string, string> {
  return { 'If-Match': `"v${version}"` };
}

/** 构造 v2 幂等键请求头（局域网 HTTP 安全）。 */
export function idempotencyKey(key?: string): Record<string, string> {
  return { 'Idempotency-Key': key ?? randomUuid() };
}

const sessionChannel =
  typeof BroadcastChannel === 'undefined' ? null : new BroadcastChannel('nashu:auth');

let sessionGeneration = 0;
let refreshing: Promise<boolean> | null = null;

function clearLocalSession() {
  sessionGeneration += 1;
  refreshing = null;
  useAuthStore.getState().signOut();
}

export function setLocalSession(accessToken: string, sessionId: string) {
  sessionGeneration += 1;
  refreshing = null;
  useAuthStore.getState().setSession(accessToken, sessionId);
  sessionChannel?.postMessage('changed');
}

export function clearAndBroadcastSession() {
  clearLocalSession();
  sessionChannel?.postMessage('changed');
}

if (sessionChannel) {
  sessionChannel.onmessage = () => {
    clearLocalSession();
  };
}

/** 通过浏览器 HttpOnly Refresh Cookie 换发短期 Access Token；并发 401 共享同一次刷新。 */
export function refreshSession(): Promise<boolean> {
  if (!refreshing) {
    const generation = sessionGeneration;
    const currentSessionId = useAuthStore.getState().sessionId;
    const promise = fetch(`${BASE}/auth/sessions/current/refresh`, {
      method: 'POST',
      credentials: 'include',
    })
      .then((res) => unwrap<BrowserSessionTokens>(res))
      .then((tokens) => {
        if (generation !== sessionGeneration) return false;
        if (currentSessionId !== null && currentSessionId !== tokens.session_id) {
          clearLocalSession();
          return false;
        }
        useAuthStore.getState().setSession(tokens.access_token, tokens.session_id);
        return true;
      })
      .catch(() => {
        if (generation === sessionGeneration) clearLocalSession();
        return false;
      })
      .finally(() => {
        if (refreshing === promise) refreshing = null;
      });
    refreshing = promise;
  }
  return refreshing;
}

/** 带鉴权的原始请求：401 时尝试用 HttpOnly Cookie 刷新并重试一次。用于流式与文件下载。 */
export async function authorizedFetch(
  path: string,
  options: RequestOptions = {},
  retry = true,
): Promise<Response> {
  const sentToken = useAuthStore.getState().accessToken;
  const generation = sessionGeneration;
  let response: Response;
  try {
    response = await send(path, options, sentToken);
  } catch {
    throw new ApiError('无法连接服务端', 0);
  }
  if (
    response.status === 401 &&
    retry &&
    generation === sessionGeneration &&
    ((useAuthStore.getState().accessToken !== null &&
      useAuthStore.getState().accessToken !== sentToken) ||
      (await refreshSession()))
  ) {
    return authorizedFetch(path, options, false);
  }
  if (
    response.status === 401 &&
    generation === sessionGeneration &&
    sentToken &&
    sentToken === useAuthStore.getState().accessToken &&
    !path.startsWith('/auth/sessions')
  ) {
    clearLocalSession();
  }
  return response;
}

export async function request<T>(
  path: string,
  options: RequestOptions = {},
  retry = true,
): Promise<T> {
  return unwrap<T>(await authorizedFetch(path, options, retry));
}

/** 解析 v2 响应：204 返回 undefined；失败按 RFC 9457 ProblemDetails 抛出 ApiError。 */
export async function unwrap<T>(response: Response): Promise<T> {
  if (response.status === 204) return undefined as T;
  const text = await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      if (!response.ok) throw new ApiError(text || '请求失败', response.status);
      throw new ApiError('服务端返回了无法读取的响应', response.status);
    }
  }
  if (!response.ok) {
    const problem = (payload && typeof payload === 'object' ? payload : {}) as ProblemDetail;
    throw new ApiError(
      problem.detail || problem.title || '网络异常，请稍后重试',
      response.status,
      problem.code,
      problem.data,
      problem.request_id,
      problem.errors,
    );
  }
  return payload as T;
}

function send(path: string, { json, headers, ...init }: RequestOptions, token: string | null) {
  const merged = new Headers(headers);
  if (json !== undefined && !merged.has('Content-Type')) {
    merged.set('Content-Type', 'application/json');
  }
  if (token) merged.set('Authorization', `Bearer ${token}`);
  return fetch(BASE + path, {
    credentials: 'include',
    ...init,
    body: json === undefined ? init.body : JSON.stringify(json),
    headers: merged,
  });
}
