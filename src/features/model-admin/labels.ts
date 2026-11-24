import type { Capability, Model } from '@/api/models';
import { formatCompact } from '@/utils/format';

export const capabilityLabels: Record<Capability, string> = {
  text: '文本',
  vision: '视觉',
  embedding: '向量',
  tools: '工具调用',
  streaming: '流式输出',
  structured_output: '结构化输出',
  reasoning_summary: '推理',
};

export const capabilityOrder = Object.keys(capabilityLabels) as Capability[];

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
};

export const failureLabel = (failure: string | null) =>
  (failure && failureLabels[failure]) ?? '连接失败';

/** 模型访问故障：调用时确认，模型暂不可用，修复后重新测试即可恢复。 */
const availabilityFailures: Record<string, string> = {
  model_not_found: '供应商未找到该模型或接口（404），请核对模型 ID、接口地址与部署状态',
  model_authentication: '供应商认证失败（401），请更新 API Key 或认证配置',
  model_access_denied: '当前凭据无权调用该模型（403），请检查 API Key 的模型授权',
};

export const availabilityFailureLabel = (failure: string) =>
  `${availabilityFailures[failure] ?? '模型暂不可用'}，修复后重新测试即可恢复`;

export type ModelType = 'text' | 'reasoning' | 'multimodal' | 'embedding';

export const modelTypeLabels: Record<ModelType, string> = {
  text: '文本生成',
  reasoning: '深度推理',
  multimodal: '多模态',
  embedding: '向量',
};

/** 列表中的“模型类型”由能力推导，优先级：向量 > 推理 > 多模态 > 文本。 */
export function modelType({ capabilities }: Pick<Model, 'capabilities'>): ModelType {
  if (capabilities.includes('embedding')) return 'embedding';
  if (capabilities.includes('reasoning_summary')) return 'reasoning';
  if (capabilities.includes('vision')) return 'multimodal';
  return 'text';
}

export const unverifiedCapabilities = (model: Model) =>
  model.capabilities.filter((c) => !model.verified_capabilities.includes(c));

/** 上下文长度：128000 → “128K”，未设置时为“—”。 */
export const formatContextLength = (value: number | null) => (value ? formatCompact(value) : '—');

/** 后端没有组织授权，启用的模型对全部用户可见。 */
export const availabilityLabel = (model: Model) => (model.status === 1 ? '全部组织' : '尚未分配');
