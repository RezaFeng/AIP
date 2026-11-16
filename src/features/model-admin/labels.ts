import type { Capability, Model } from '@/api/models';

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

export function formatTokens(value: number | null) {
  if (!value) return '—';
  if (value >= 1_000_000) return `${+(value / 1_000_000).toFixed(1)}M`;
  if (value >= 1000) return `${Math.round(value / 1000)}K`;
  return String(value);
}

export function formatCheckedAt(timestamp: number) {
  const date = new Date(timestamp);
  const time = date.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' });
  if (date.toDateString() === new Date().toDateString()) return `今天 ${time}`;
  return `${date.toLocaleDateString('zh-CN', { month: '2-digit', day: '2-digit' })} ${time}`;
}

/** 后端没有组织授权，启用的模型对全部用户可见。 */
export const availabilityLabel = (model: Model) => (model.status === 1 ? '全部组织' : '尚未分配');
