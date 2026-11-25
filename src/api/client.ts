import { useAuthStore } from '@/features/auth/authStore';

const BASE = '/api/v1';

interface Envelope<T> {
  code: number;
  message: string;
  data?: T;
}

/** 分页接口的返回结构。 */
export interface Page<T> {
  items: T[];
  total: number;
}

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code: number,
    readonly data?: unknown,
  ) {
    super(message);
  }
}

interface RequestOptions extends Omit<RequestInit, 'body'> {
  json?: unknown;
  body?: BodyInit;
}

/** 带鉴权的原始请求：401 时刷新令牌并重试一次。用于流式与文件下载。 */
export async function authorizedFetch(path: string, options: RequestOptions = {}) {
  const response = await send(path, options);
  if (response.status === 401 && (await refreshTokens())) return send(path, options);
  return response;
}

export async function request<T>(path: string, options: RequestOptions = {}): Promise<T> {
  return unwrap<T>(await authorizedFetch(path, options));
}

/** 解析统一响应包装；非成功响应抛出 ApiError（401 时退出登录）。 */
export async function unwrap<T>(response: Response): Promise<T> {
  const envelope = (await response.json().catch(() => null)) as Envelope<T> | null;
  if (!response.ok || !envelope || envelope.code >= 400) {
    if (response.status === 401) useAuthStore.getState().signOut();
    throw new ApiError(
      envelope?.message ?? '网络异常，请稍后重试',
      response.status,
      envelope?.code ?? 0,
      envelope?.data,
    );
  }
  return envelope.data as T;
}

function send(path: string, { json, headers, ...init }: RequestOptions) {
  const token = useAuthStore.getState().tokens?.access_token;
  return fetch(BASE + path, {
    ...init,
    body: json === undefined ? init.body : JSON.stringify(json),
    headers: {
      ...(json === undefined ? {} : { 'Content-Type': 'application/json' }),
      ...(token ? { Authorization: `Bearer ${token}` } : {}),
      ...headers,
    },
  });
}

let refreshing: Promise<boolean> | null = null;

/** 刷新令牌只能使用一次，并发的 401 共享同一次刷新。 */
function refreshTokens(): Promise<boolean> {
  const refreshToken = useAuthStore.getState().tokens?.refresh_token;
  if (!refreshToken) return Promise.resolve(false);
  refreshing ??= fetch(`${BASE}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refresh_token: refreshToken }),
  })
    .then(async (res) => {
      const envelope = (await res.json()) as Envelope<Tokens>;
      if (!res.ok || !envelope.data) return false;
      useAuthStore.getState().setTokens(envelope.data);
      return true;
    })
    .catch(() => false)
    .finally(() => {
      refreshing = null;
    });
  return refreshing;
}

export interface Tokens {
  access_token: string;
  refresh_token: string;
}
