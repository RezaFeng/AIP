import { useCallback, useState } from "react";
import { Alert, Button, Empty, Skeleton, Tag } from "antd";
import { ApiError, getRunInterrupt, getRunMessages, request, type RunInterrupt, type SessionRun } from "@/lib/api";
import { elapsedLabel } from "@/lib/chat-format";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity from "@/components/RunActivity";
import RunCalls from "@/components/RunCalls";
import RunMetrics from "@/components/RunMetrics";
import RunToolResults from "@/components/RunToolResults";
import { emptyProcess } from "@/lib/ag-ui";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { callLabels, traceTime, type TraceNode } from "./run-view";

function ReadError({ error, retry }: { error: string; retry: () => void }) {
  return <Alert type="warning" showIcon message={error} action={<Button size="small" onClick={retry}>重试</Button>} />;
}

function IoDetails({ run, active }: { run: SessionRun; active: boolean }) {
  const load = useCallback(() => getRunMessages(run.id), [run.id, run.state]);
  const { data, loading, error, refresh } = useResourceQuery(load, []);
  return <>
    {error ? <ReadError error={error} retry={refresh} /> : loading ? <Skeleton active paragraph={{ rows: 2 }} />
      : data.length ? data.map((item, index) => <section className="trace-message" key={item.role + "-" + index}>
        <h4>{item.role === "user" ? "用户输入" : "已保存的回答"}</h4>
        {item.role === "user" ? <p className="trace-input">{item.content}</p> : <MessageContent text={item.content} runId={run.id} />}
        <MessageFiles files={item.attachments} />
        <MessageFiles files={item.artifacts} generated />
      </section>) : <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无已保存的输入或回答" />}
    <RunToolResults runId={run.id} active={active} allArtifacts />
  </>;
}

const interruptStates: Record<RunInterrupt["state"], string> = {
  pending: "待确认", expired: "已过期", cancelled: "已取消", resolved: "已处理",
};

function InterruptDetails({ run }: { run: SessionRun }) {
  const load = useCallback(() => getRunInterrupt(run.id).catch(failure => {
    if (failure instanceof ApiError && failure.status === 404) return null;
    throw failure;
  }), [run.id, run.state]);
  const { data, error, loading, refresh } = useResourceQuery(load, null);
  if (error) return <ReadError error={error} retry={refresh} />;
  if (loading) return <Skeleton active paragraph={{ rows: 2 }} />;
  if (!data) return <p>当前无可读取的中断记录。</p>;
  if (data.kind === "user_question" && data.payload.question) {
    const question = data.payload.question;
    const answer = data.resolution?.answer;
    return <>
      <p>用户确认 · {interruptStates[data.state]}</p>
      <dl className="trace-detail-fields">
        <dt>提问</dt><dd>{question.question}</dd>
        <dt>选项</dt><dd>{question.options.map(item => item.label).join("、")}</dd>
        {answer?.selected?.length ? <><dt>已选</dt><dd>{answer.selected.join("、")}</dd></> : null}
        {answer?.custom_text ? <><dt>补充</dt><dd>{answer.custom_text}</dd></> : null}
      </dl>
    </>;
  }
  const actions = data.payload.actions ?? [];
  return <>
    <p>操作确认记录 · {interruptStates[data.state]}</p>
    {actions.map(action => <dl className="trace-detail-fields" key={action.action_id ?? action.arguments_hash}>
      <dt>调用</dt><dd>{action.name}</dd>
      <dt>参数摘要</dt><dd><code>{action.arguments_hash}</code></dd>
      {Object.entries(action.preview ?? {}).map(([name, value]) => <div className="trace-detail-field" key={name}><dt>{name}</dt><dd>{value}</dd></div>)}
    </dl>)}
  </>;
}

type ModelCall = {
  sequence: number; model_id: number | null; operation: string | null; started_at: string; finished_at: string | null;
  status: "running" | "succeeded" | "failed" | "timed_out" | "cancelled" | "unknown";
  elapsed_ms: number | null; total_tokens: number | null; input_tokens: number | null; output_tokens: number | null;
  upstream_status_code: number | null; failure_code: string | null;
};
type ModelCallPage = { items: ModelCall[]; model_call_count: number; next_after: number | null };

const modelCallStatus = {
  running: ["运行中", "processing"], succeeded: ["成功", "success"], failed: ["失败", "error"],
  timed_out: ["超时", "warning"], cancelled: ["已取消", "default"], unknown: ["结果未知", "default"],
};

function ModelCalls({ run }: { run: SessionRun }) {
  const [cursors, setCursors] = useState([0]);
  const cursor = cursors[cursors.length - 1];
  const load = useCallback(() => request<ModelCallPage>(
    "/runs/" + encodeURIComponent(run.id) + "/model-calls?after=" + cursor,
  ), [cursor, run.id, run.state, run.model_call_count]);
  const { data, error, loading, refresh } = useResourceQuery(load, null);
  return <>
    {error ? <ReadError error={error} retry={refresh} /> : loading ? <Skeleton active paragraph={{ rows: 2 }} />
      : data?.items.length ? <ol className="trace-model-calls">
        {data.items.map(row => <li key={row.sequence}>
          <header><strong>{row.operation === "summary" ? "上下文摘要" : row.operation === "chat" ? "对话请求" : "模型请求"}
            {row.model_id != null && ` · 模型 #${row.model_id}`}</strong>
            <Tag color={modelCallStatus[row.status][1]}>{modelCallStatus[row.status][0]}</Tag></header>
          <dl className="trace-detail-fields">
            <dt>开始</dt><dd>{traceTime(row.started_at)}</dd>
            {row.finished_at && <><dt>结束</dt><dd>{traceTime(row.finished_at)}</dd></>}
            <dt>耗时</dt><dd>{row.elapsed_ms == null ? "未记录" : elapsedLabel(row.elapsed_ms)}</dd>
            <dt>Token</dt><dd>输入 {row.input_tokens ?? "—"} / 输出 {row.output_tokens ?? "—"} / 总计 {row.total_tokens ?? "—"}</dd>
            {(row.failure_code || row.upstream_status_code) && <><dt>错误</dt><dd>{[row.failure_code, row.upstream_status_code].filter(Boolean).join(" · ")}</dd></>}
          </dl>
        </li>)}
      </ol> : <p>{data?.model_call_count ? "本轮历史缺少逐次调用事件。" : "本轮暂无模型请求。"}</p>}
    {!error && !loading && <div className="history-pager">
      {cursors.length > 1 && <Button size="small" onClick={() => setCursors(cursors.slice(0, -1))}>上一页</Button>}
      {data?.next_after != null && <Button size="small" onClick={() => setCursors([...cursors, data.next_after!])}>下一页</Button>}
      {data && <Button size="small" onClick={refresh}>刷新调用</Button>}
    </div>}
  </>;
}

export default function RunTraceDetails({ node, run, active }: {
  node: TraceNode; run: SessionRun; active: boolean;
}) {
  const [showModelCalls, setShowModelCalls] = useState(false);
  return <div className="trace-detail-content">
    <h3>{node.label}</h3>
    {node.type !== "io" && node.type !== "model" && node.type !== "run" &&
      <p className="trace-muted">{traceTime(node.time)}</p>}
    {node.detail && <code className="trace-id">{node.detail}</code>}
    {node.type === "run" && <>
      <RunMetrics run={run} active={active} />
      {run.task_list?.items?.length ? (
        <RunActivity
          state={{
            ...emptyProcess(),
            status: active
              ? "running"
              : run.state === "failed" || run.state === "timed_out"
                ? "failed"
                : run.state === "cancelled"
                  ? "cancelled"
                  : run.state === "interrupted"
                    ? "interrupted"
                    : "succeeded",
            taskList: run.task_list,
          }}
          active={active}
          defaultExpanded
        />
      ) : null}
      <dl className="trace-detail-fields">
        {run.agent_builtin_capabilities?.length ? <><dt>内置能力</dt><dd>{run.agent_builtin_capabilities.map(item => item === "code_execution" ? "代码执行（execute_python）" : item).join("、")}</dd></> : null}
        {run.max_model_calls != null && <><dt>模型调用上限</dt><dd>{run.max_model_calls}</dd></>}
        {run.max_tool_calls != null && <><dt>工具调用上限</dt><dd>{run.max_tool_calls}</dd></>}
        {run.max_total_tokens != null && <><dt>Token 上限</dt><dd>{run.max_total_tokens.toLocaleString("zh-CN")}</dd></>}
        {run.failure_code && <><dt>错误码</dt><dd><code>{run.failure_code}</code></dd></>}
      </dl>
    </>}
    {node.type === "model" && <>
      <dl className="trace-detail-fields"><dt>模型 ID</dt><dd>{run.model_id ?? "未记录"}</dd>
        <dt>已开始的调用</dt><dd>{run.model_call_count ?? "未记录"}</dd>
      </dl>
      {showModelCalls ? <ModelCalls run={run} /> : <Button size="small" onClick={() => setShowModelCalls(true)}>查看模型调用记录</Button>}
    </>}
    {node.type === "io" && <IoDetails run={run} active={active} />}
    {node.type === "approval" && <InterruptDetails run={run} />}
    {node.call && <>
      <dl className="trace-detail-fields">
        <dt>调用 ID</dt><dd><code>{node.call.call_id}</code></dd>
        <dt>类型</dt><dd>{callLabels[node.call.kind]}</dd>
        <dt>结束时间</dt><dd>{traceTime(node.call.finished_at)}</dd>
        <dt>参数</dt><dd>{node.redacted ? "已脱敏" : "无公开参数记录"}</dd>
      </dl>
      <RunCalls calls={[node.call]} />
      <RunToolResults runId={run.id} active={node.call.status === "running" && active} callId={node.call.call_id} />
    </>}
  </div>;
}
