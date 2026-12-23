import { modelApi, type Model } from '@/api/models';
import { failureLabel } from './labels';

export type TestOutcome =
  | { status: 'testing' }
  | { status: 'passed'; latency: number }
  | { status: 'failed'; reason: string };

/** 一键连通性探测：调用 v2 `POST /models/{id}/probes`，直接消费 `ModelTestOut`。 */
export async function testModel(model: Pick<Model, 'id'>): Promise<TestOutcome> {
  const result = await modelApi.probe(model.id);
  if (!result.available) {
    return { status: 'failed', reason: failureLabel(result.failure ?? null) };
  }
  return { status: 'passed', latency: result.latency_ms };
}

export const describeError = (error: unknown): TestOutcome => ({
  status: 'failed',
  reason: (error as Error).message,
});
