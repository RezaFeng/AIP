import { modelApi, type Model, type ProbeCapability } from '@/api/models';
import { capabilityLabels, failureLabel } from './labels';

export type TestOutcome =
  | { status: 'testing' }
  | { status: 'passed'; latency: number }
  | { status: 'failed'; reason: string };

/**
 * 一键测试：先做文本连通测试，再逐项验证声明的能力；向量模型走独立的嵌入测试。
 * 智能体只能使用已验证的能力，所以这里的结果直接决定模型在用户端是否可用。
 */
export async function testModel(model: Pick<Model, 'id' | 'capabilities'>): Promise<TestOutcome> {
  if (model.capabilities.includes('embedding')) {
    const result = await modelApi.testEmbedding(model.id);
    return result.available
      ? { status: 'passed', latency: result.latency_ms }
      : { status: 'failed', reason: failureLabel(result.failure) };
  }

  const base = await modelApi.test(model.id);
  if (!base.available) return { status: 'failed', reason: failureLabel(base.failure) };

  const probes = model.capabilities.filter((c): c is ProbeCapability => c !== 'text');
  const results = await Promise.all(probes.map((c) => modelApi.testCapability(model.id, c)));
  const failed = probes.filter((_, i) => !results[i].result.available);
  return failed.length
    ? { status: 'failed', reason: `${failed.map((c) => capabilityLabels[c]).join('、')}未通过` }
    : { status: 'passed', latency: base.latency_ms };
}

export const describeError = (error: unknown): TestOutcome => ({
  status: 'failed',
  reason: (error as Error).message,
});
