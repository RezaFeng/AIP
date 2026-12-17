import type { AssetOwnerScope } from '@/api/governance';
import type {
  Capability,
  Model,
  ModelAgentReference,
  ModelDefaultSlot,
  ModelKind,
  ProviderAuthType,
} from '@/api/models';
import { formatCompact } from '@/utils/format';

export const modelOwnerScopeLabels: Record<AssetOwnerScope, string> = {
  platform: '平台共享',
  tenant: '本单位',
};

export function modelShareScopeLabel(
  shareScope?: string | null,
  ownerScope?: AssetOwnerScope,
): string {
  switch (shareScope) {
    case 'platform':
      return '全部单位可用';
    case 'scoped':
      return ownerScope === 'platform' ? '指定单位可用' : '指定范围可用';
    case 'tenant':
      return '本单位全员';
    case 'private':
    default:
      return '暂未授权';
  }
}

export const capabilityLabels: Record<Capability, string> = {
  text: '文本',
  vision: '视觉',
  tools: '工具调用',
  streaming: '流式输出',
  structured_output: '结构化输出',
  reasoning: '深度思考',
  embedding: '向量',
  rerank: '重排',
};

export const capabilityOrder = Object.keys(capabilityLabels) as Capability[];

export const modelKindLabels: Record<ModelKind, string> = {
  chat: '对话',
  embedding: '向量',
  rerank: '重排',
};

export const defaultSlotLabels: Record<ModelDefaultSlot, string> = {
  chat_default: '默认对话',
  summary_default: '默认摘要',
  embedding_default: '默认嵌入',
  rerank_default: '默认重排',
};

export const usageFieldLabels: Record<ModelAgentReference['usage_fields'][number], string> = {
  default: '默认模型',
  summary: '摘要模型',
  fallback: '备选模型',
};

export const authTypeLabels: Record<ProviderAuthType, string> = {
  none: '无认证',
  bearer: 'Bearer Token',
  api_key_header: 'API Key 请求头',
  static_headers: '静态自定义请求头',
  oauth2_client_credentials: 'OAuth2 客户端凭据',
  hmac_ak_sk: 'HMAC AK/SK',
};

const failureLabels: Record<string, string> = {
  authentication: '认证失败',
  rate_limit: '请求被限流',
  model_list_unavailable: '无法获取模型列表',
  timeout: '请求超时',
  network: '网络不可达',
  upstream: '上游服务异常',
  invalid_response: '响应格式异常',
  model_not_found: '模型不存在',
  invalid_request: '请求参数无效',
  unsupported_capability: '不支持该能力',
  output_limit: '输出长度受限',
};

export const failureLabel = (failure: string | null | undefined) =>
  (failure && failureLabels[failure]) ?? '连接失败';

/** 模型访问故障：调用时确认，模型暂不可用，修复后重新测试即可恢复。 */
const availabilityFailures: Record<string, string> = {
  model_not_found: '供应商未找到该模型或接口（404），请核对模型 ID、接口地址与部署状态',
  model_authentication: '供应商认证失败（401），请更新 API Key 或认证配置',
  model_access_denied: '当前凭据无权调用该模型（403），请检查 API Key 的模型授权',
};

export const availabilityFailureLabel = (failure: string) =>
  `${availabilityFailures[failure] ?? '模型暂不可用'}，修复后重新测试即可恢复`;

export const effectiveCapabilitiesOf = (
  model: Pick<Model, 'effective_capabilities' | 'native_capabilities'>,
): Capability[] => model.effective_capabilities ?? model.native_capabilities ?? [];

/** 上下文长度：128000 → “128K”，未设置时为“—”。 */
export const formatContextLength = (value: number | null | undefined) =>
  value ? formatCompact(value) : '—';

/**
 * 构造 ModelUpdateIn.capability_overrides 差量补丁：
 * - 全部清空时传 `{}`（恢复全部遵循 Pydantic AI 原生能力）；
 * - 删除单个已有覆写时对该键传 `null`；
 * - 新增或变更覆写传 `true` / `false`。
 */
export function buildCapabilityOverridesPatch(
  next: Record<string, boolean>,
  prev: Record<string, boolean> = {},
): Record<string, boolean | null> {
  const nextKeys = Object.keys(next);
  if (nextKeys.length === 0) return {};

  const patch: Record<string, boolean | null> = {};
  for (const key of nextKeys) {
    patch[key] = Boolean(next[key]);
  }
  for (const key of Object.keys(prev)) {
    if (!(key in next)) {
      patch[key] = null;
    }
  }
  return patch;
}

export function capabilityOverridesEqual(
  a: Record<string, boolean> = {},
  b: Record<string, boolean> = {},
): boolean {
  const keysA = Object.keys(a);
  const keysB = Object.keys(b);
  if (keysA.length !== keysB.length) return false;
  return keysA.every((key) => a[key] === b[key]);
}
