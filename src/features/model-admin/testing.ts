import { modelApi, type Model } from '@/api/models';
import { capabilityLabels, failureLabel } from './labels';

export type TestOutcome =
  | { status: 'testing' }
  | { status: 'passed'; latency: number }
  | { status: 'failed'; reason: string };

/**
 * 一键探活：调用 v2 统一探活接口，后端按模型模态自动校验可用性与各项能力。
 */
export async function testModel(model: Pick<Model, 'id'>): Promise<TestOutcome> {
  const probe = await modelApi.probe(model.id, null);
  if (!probe.results.length) {
    return probe.probe_status === 'verified'
      ? { status: 'passed', latency: 0 }
      : { status: 'failed', reason: '未返回探活结果' };
  }
  const failed = probe.results.filter((item) => !item.result.available);
  if (failed.length === probe.results.length) {
    return { status: 'failed', reason: failureLabel(failed[0].result.failure) };
  }
  if (failed.length > 0) {
    return {
      status: 'failed',
      reason: `${failed.map((item) => capabilityLabels[item.capability]).join('、')}未通过`,
    };
  }
  const primary = probe.results.find((item) => item.capability === 'text') ?? probe.results[0];
  return { status: 'passed', latency: primary.result.latency_ms };
}

export const describeError = (error: unknown): TestOutcome => ({
  status: 'failed',
  reason: (error as Error).message,
});
