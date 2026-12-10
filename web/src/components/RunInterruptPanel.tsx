import { useCallback, useEffect, useRef, useState } from "react";
import { Alert, Button, Skeleton } from "antd";
import {
  ApiError,
  getRunInterrupt,
  resolveRunInterrupt,
  type AskUserAnswer,
  type InterruptActionDecision,
  type InterruptDecision,
  type RunInterrupt,
  type SessionApprovalScope,
} from "@/lib/api";
import ToolApprovalCard from "./ToolApprovalCard";
import UserQuestionCard from "./UserQuestionCard";

export default function RunInterruptPanel({
  runId,
  refreshKey,
  onResume,
  onRefreshRun,
}: {
  runId: string;
  refreshKey?: number | string;
  onResume?: (
    interruptId: string,
    decision: InterruptDecision,
    decisions?: InterruptActionDecision[],
    scope?: SessionApprovalScope,
    answer?: AskUserAnswer,
  ) => Promise<void>;
  onRefreshRun?: () => void;
}) {
  const [interrupt, setInterrupt] = useState<RunInterrupt | null>(null);
  const [loading, setLoading] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const onRefreshRef = useRef(onRefreshRun);
  onRefreshRef.current = onRefreshRun;

  const loadInterrupt = useCallback(async (signal?: AbortSignal) => {
    setLoading(true);
    try {
      const current = await getRunInterrupt(runId, signal);
      if (!signal?.aborted) {
        setInterrupt(current);
        setError(null);
      }
    } catch (failure) {
      if (signal?.aborted) return;
      if (failure instanceof ApiError && failure.status === 404) {
        setInterrupt(null);
        setError(null);
        onRefreshRef.current?.();
      } else {
        setError(failure instanceof Error ? failure.message : "读取中断详情失败");
      }
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [runId]);

  useEffect(() => {
    const controller = new AbortController();
    void loadInterrupt(controller.signal);
    return () => controller.abort();
  }, [loadInterrupt, refreshKey]);

  async function handleSubmit(payload: {
    decision: InterruptDecision;
    decisions?: InterruptActionDecision[];
    scope?: SessionApprovalScope;
    answer?: AskUserAnswer;
  }) {
    if (!interrupt || submitting) return;
    setSubmitting(true);
    setError(null);
    try {
      if (onResume) {
        await onResume(interrupt.id, payload.decision, payload.decisions, payload.scope ?? "once", payload.answer);
      } else {
        await resolveRunInterrupt(runId, {
          interrupt_id: interrupt.id,
          decision: payload.decision,
          decisions: payload.decisions,
          scope: payload.scope ?? "once",
          answer: payload.answer,
        });
      }
      onRefreshRef.current?.();
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "提交中断结果失败");
      await loadInterrupt();
      onRefreshRef.current?.();
    } finally {
      setSubmitting(false);
    }
  }

  if (loading && !interrupt) {
    return (
      <div className="run-interrupt">
        <Skeleton active paragraph={{ rows: 2 }} />
      </div>
    );
  }

  if (!interrupt) {
    if (!error) return null;
    return (
      <div className="run-interrupt">
        <Alert
          type="warning"
          showIcon
          message={error}
          action={
            <Button size="small" onClick={() => void loadInterrupt()}>
              重试
            </Button>
          }
        />
      </div>
    );
  }

  if (interrupt.kind === "delegation") {
    return null;
  }

  return (
    <>
      {error && <Alert type="error" showIcon message={error} />}
      {interrupt.kind === "user_question" ? (
        <UserQuestionCard interrupt={interrupt} busy={submitting} onSubmit={handleSubmit} />
      ) : (
        <ToolApprovalCard interrupt={interrupt} busy={submitting} onSubmit={handleSubmit} />
      )}
    </>
  );
}
