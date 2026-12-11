import type {
  Capability,
  Model,
  ModelDefaultSlot,
  ModelKind,
  ProviderAuthType,
} from '@/api/models';
import { formatCompact } from '@/utils/format';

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

export type ModelType = 'text' | 'reasoning' | 'multimodal' | 'embedding' | 'rerank';

export const modelTypeLabels: Record<ModelType, string> = {
  text: '文本生成',
  reasoning: '深度推理',
  multimodal: '多模态',
  embedding: '向量',
  rerank: '重排',
};

export const effectiveCapabilitiesOf = (
  model: Pick<Model, 'effective_capabilities' | 'verified_capabilities'>,
): Capability[] => model.effective_capabilities ?? model.verified_capabilities ?? [];

/** 列表中的“模型类型”由模态与生效能力推导。 */
export function modelType(
  model: Pick<Model, 'model_kind' | 'effective_capabilities' | 'verified_capabilities'>,
): ModelType {
  if (model.model_kind === 'rerank') return 'rerank';
  if (model.model_kind === 'embedding') return 'embedding';
  const caps = effectiveCapabilitiesOf(model);
  if (caps.includes('embedding')) return 'embedding';
  if (caps.includes('rerank')) return 'rerank';
  if (caps.includes('reasoning')) return 'reasoning';
  if (caps.includes('vision')) return 'multimodal';
  return 'text';
}

export const unverifiedCapabilities = (model: Model) =>
  effectiveCapabilitiesOf(model).filter((c) => !model.verified_capabilities.includes(c));

/** 上下文长度：128000 → “128K”，未设置时为“—”。 */
export const formatContextLength = (value: number | null | undefined) =>
  value ? formatCompact(value) : '—';

/** 后端没有组织授权，启用的模型对全部用户可见。 */
export const availabilityLabel = (model: Model) => (model.status === 1 ? '全部组织' : '尚未分配');

/** 将用户勾选的能力列表映射为 capability_overrides（对比已验证能力）。 */
export function toCapabilityOverrides(
  selected: Capability[],
  verified: Capability[] = [],
): Record<string, boolean> {
  const overrides: Record<string, boolean> = {};
  for (const cap of selected) {
    if (!verified.includes(cap)) overrides[cap] = true;
  }
  for (const cap of verified) {
    if (!selected.includes(cap)) overrides[cap] = false;
  }
  return overrides;
}
