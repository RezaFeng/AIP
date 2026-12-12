import { useEffect, useState } from "react";
import { Alert, App as AntApp, Button, Card, Drawer, Empty, Input, List, Popconfirm, Select, Space, Tag, Typography } from "antd";
import { RotateCcw } from "lucide-react";
import {
  getAgent,
  getAgentRevisionDetail,
  idempotencyKeyHeader,
  ifMatchHeader,
  listAgentRevisions,
  request,
  rollbackAgentRevision,
  type Agent,
  type AgentRevisionDetail,
  type AgentRevisionFieldChange,
  type AgentRevisionSummary,
} from "@/lib/api";
import type { TrajectoryEvalSample } from "@/lib/observability-api";

type Answer = {
  version: number;
  answer: string;
  elapsed_ms: number;
  ttft_ms?: number | null;
  total_tokens: number | null;
  automatic_pass: boolean | null;
  manual_pass?: boolean;
  error: string | null;
};
type Report = {
  id: string;
  state: "queued" | "running" | "completed" | "failed" | "cancelled";
  base_revision: number | null;
  candidate_revision: number | null;
  version: number;
  created_at: string;
  started_at?: string | null;
  finished_at?: string | null;
  error_message?: string | null;
  report: {
    model_id?: number | null;
    model_name?: string | null;
    temperature?: string | null;
    thinking_mode?: string | null;
    max_output_tokens?: number | null;
    suite?: string;
    samples?: { label?: string; question: string; fixture?: unknown; expected?: string; answers: Answer[] }[];
  };
};

const errorText = (e: unknown) => (e instanceof Error ? e.message : "请求失败");

function formatValue(value: unknown): string {
  if (value === null || value === undefined || value === "") return "（空）";
  if (typeof value === "boolean") return value ? "是" : "否";
  if (typeof value === "string" || typeof value === "number") return String(value);
  return JSON.stringify(value, null, 2);
}

function FieldChangesView({ changes }: { changes: AgentRevisionFieldChange[] }) {
  if (!changes.length) {
    return <Typography.Text type="secondary">除系统指令外无其他配置字段变更。</Typography.Text>;
  }
  return (
    <List
      size="small"
      bordered
      dataSource={changes}
      renderItem={(item) => (
        <List.Item>
          <div style={{ width: "100%" }}>
            <Typography.Text strong code>{item.field}</Typography.Text>
            <div className="studio-conflict-values" style={{ marginTop: 6 }}>
              <div>
                <Typography.Text type="secondary">变更前</Typography.Text>
                <pre>{formatValue(item.before)}</pre>
              </div>
              <div>
                <Typography.Text type="secondary">变更后</Typography.Text>
                <pre>{formatValue(item.after)}</pre>
              </div>
            </div>
          </div>
        </List.Item>
      )}
    />
  );
}

export function HistoryPanel({
  agentId,
  latest,
  version,
  initialEvalSample,
  onRolledBack,
}: {
  agentId: number;
  latest: number;
  version?: number;
  initialEvalSample?: TrajectoryEvalSample | null;
  onRolledBack?: (agent: Agent) => void;
}) {
  const { message } = AntApp.useApp();
  const root = `/agents/${agentId}`;
  const [base, setBase] = useState(Math.max(1, latest - 1));
  const [candidate, setCandidate] = useState(latest);
  const [revisions, setRevisions] = useState<AgentRevisionSummary[]>([]);
  const [publishedRevision, setPublishedRevision] = useState<number>(latest);
  const [detail, setDetail] = useState<AgentRevisionDetail>();
  const [reports, setReports] = useState<Report[]>([]);
  const [page, setPage] = useState(1);
  const [more, setMore] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const [busy, setBusy] = useState(false);
  const [rollingBackRev, setRollingBackRev] = useState<number | null>(null);
  const [samples, setSamples] = useState<Array<{ question: string; expected_contains: string; reference_answer?: string | null }>>(() =>
    initialEvalSample
      ? [{
          question: initialEvalSample.question,
          expected_contains: initialEvalSample.expected_contains ?? "",
          reference_answer: initialEvalSample.reference_answer ?? null,
        }]
      : [{ question: "", expected_contains: "" }],
  );
  const [error, setError] = useState("");

  useEffect(() => {
    if (!initialEvalSample) return;
    setSamples((current) => {
      const nextItem = {
        question: initialEvalSample.question,
        expected_contains: initialEvalSample.expected_contains ?? "",
        reference_answer: initialEvalSample.reference_answer ?? null,
      };
      if (current.length === 1 && !current[0].question.trim() && !current[0].expected_contains.trim()) {
        return [nextItem];
      }
      if (current.some((item) => item.question === nextItem.question && item.expected_contains === nextItem.expected_contains)) {
        return current;
      }
      return current.length < 5 ? [...current, nextItem] : [nextItem, ...current.slice(1)];
    });
  }, [initialEvalSample]);

  function editSample(index: number, field: "question" | "expected_contains", value: string) {
    setSamples((current) => current.map((item, i) => (i === index ? { ...item, [field]: value } : item)));
  }

  useEffect(() => {
    const controller = new AbortController();
    setError("");
    void listAgentRevisions(agentId, { page: 1, page_size: 50 }, controller.signal)
      .then((res) => {
        if (controller.signal.aborted) return;
        setRevisions(res.items);
        setPublishedRevision(res.published_revision);
      })
      .catch((e) => {
        if (!controller.signal.aborted) setError(errorText(e));
      });
    return () => controller.abort();
  }, [agentId, latest, refresh]);

  useEffect(() => {
    const controller = new AbortController();
    const options = { signal: controller.signal, cache: "no-store" as const };
    setError("");
    setDetail(undefined);
    setReports([]);
    void Promise.all([
      getAgentRevisionDetail(agentId, candidate, base !== candidate ? base : undefined, controller.signal),
      request<{ items: Report[]; total: number; page: number; page_size: number }>(`${root}/evaluations?page=${page}&page_size=10`, options),
    ])
      .then(([revDetail, history]) => {
        if (!controller.signal.aborted) {
          setDetail(revDetail);
          setReports(history.items);
          setMore(history.page * history.page_size < history.total);
        }
      })
      .catch((e) => {
        if (!controller.signal.aborted) setError(errorText(e));
      });
    return () => controller.abort();
  }, [agentId, root, candidate, base, page, refresh]);

  async function handleRollback(targetRevision: number) {
    setRollingBackRev(targetRevision);
    setError("");
    try {
      const expectedVersion = version ?? (await getAgent(agentId)).version;
      const updated = await rollbackAgentRevision(agentId, targetRevision, expectedVersion);
      message.success(`已回滚至 v${targetRevision}，生成新版本 v${updated.prompt_version ?? targetRevision}`);
      const nextLatest = updated.prompt_version ?? latest;
      setCandidate(nextLatest);
      setBase(targetRevision);
      setRefresh((n) => n + 1);
      onRolledBack?.(updated);
    } catch (e) {
      setError(errorText(e));
    } finally {
      setRollingBackRev(null);
    }
  }

  async function evaluate() {
    setBusy(true);
    setError("");
    try {
      const inputs = samples.map((item) => ({
        question: item.question.trim(),
        expected_contains: item.expected_contains.trim() || null,
      }));
      await request<Report>(`${root}/evaluations`, {
        method: "POST",
        headers: idempotencyKeyHeader(),
        body: JSON.stringify({ base_revision: base, candidate_revision: candidate, samples: inputs }),
      });
      message.success("评测任务已提交至后台队列");
      setPage(1);
      setRefresh((n) => n + 1);
    } catch (e) {
      setError(errorText(e));
    } finally {
      setBusy(false);
    }
  }

  async function review(report: Report, sample: number, answer: Answer, passed: boolean) {
    setBusy(true);
    setError("");
    try {
      const updated = await request<Report>(`${root}/evaluations/${report.id}/samples/${sample}/review`, {
        method: "POST",
        headers: ifMatchHeader(report.version),
        body: JSON.stringify({ revision: answer.version, passed }),
      });
      setReports((current) => current.map((item) => (item.id === updated.id ? updated : item)));
    } catch (e) {
      setError(errorText(e));
    } finally {
      setBusy(false);
    }
  }

  const choices = revisions.length
    ? revisions.map((rev) => ({
        value: rev.revision,
        label: `v${rev.revision}${rev.is_published ? "（线上发布）" : ""}`,
      }))
    : Array.from({ length: latest }, (_, index) => ({
        value: latest - index,
        label: `v${latest - index}`,
      }));

  return (
    <div className="prompt-history">
      {error && (
        <Alert
          type="error"
          showIcon
          message={error}
          action={<Button size="small" onClick={() => setRefresh((n) => n + 1)}>刷新</Button>}
        />
      )}

      <section>
        <h4>不可变修订版本（当前线上 v{publishedRevision}）</h4>
        {revisions.length ? (
          <List
            size="small"
            bordered
            dataSource={revisions}
            renderItem={(rev) => (
              <List.Item
                actions={[
                  <Button
                    key="inspect"
                    type={candidate === rev.revision ? "link" : "text"}
                    size="small"
                    onClick={() => {
                      setCandidate(rev.revision);
                      if (rev.revision > 1) setBase(rev.revision - 1);
                    }}
                  >
                    {candidate === rev.revision ? "当前查看" : "查看快照"}
                  </Button>,
                  <Popconfirm
                    key="rollback"
                    title={`确定回滚至 v${rev.revision}？`}
                    description="将恢复该版本的完整配置、提示词与绑定快照，并生成新的发布修订号。"
                    okText="确认回滚"
                    cancelText="取消"
                    onConfirm={() => void handleRollback(rev.revision)}
                  >
                    <Button
                      size="small"
                      type="text"
                      icon={<RotateCcw size={14} />}
                      loading={rollingBackRev === rev.revision}
                      disabled={busy || rollingBackRev !== null}
                    >
                      回滚至此版本
                    </Button>
                  </Popconfirm>,
                ]}
              >
                <List.Item.Meta
                  title={
                    <Space size="small" wrap>
                      <Typography.Text strong>v{rev.revision}</Typography.Text>
                      {rev.is_published && <Tag color="green">线上已发布</Tag>}
                      {rev.change_note && <Typography.Text>{rev.change_note}</Typography.Text>}
                    </Space>
                  }
                  description={
                    <Space size="small" wrap>
                      <span>{rev.published_at.replace("T", " ").slice(0, 19)}</span>
                      <span>· {rev.editor_id == null ? "系统基线" : `发布人 #${rev.editor_id}`}</span>
                      <span>· Spec <code title={rev.spec_hash}>{rev.spec_hash.slice(0, 10)}</code></span>
                    </Space>
                  }
                />
              </List.Item>
            )}
          />
        ) : (
          <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无修订记录" />
        )}
      </section>

      <Space wrap>
        <label>
          基准版本 <Select aria-label="基准版本" disabled={busy} value={base} options={choices} onChange={setBase} style={{ minWidth: 140 }} />
        </label>
        <label>
          对比版本 <Select aria-label="对比版本" disabled={busy} value={candidate} options={choices} onChange={setCandidate} style={{ minWidth: 140 }} />
        </label>
      </Space>

      {detail && (
        <section>
          <Space size="small" wrap style={{ marginBottom: 6 }}>
            <h4 style={{ margin: 0 }}>修订详情 v{detail.revision}</h4>
            {detail.is_published && <Tag color="green">线上已发布</Tag>}
            {detail.change_note && <Tag>{detail.change_note}</Tag>}
          </Space>
          <p>
            {detail.published_at.replace("T", " ").slice(0, 19)} ·{" "}
            {detail.editor_id == null ? "迁移基线" : `发布人 #${detail.editor_id}`} · Spec{" "}
            <code title={detail.spec_hash}>{detail.spec_hash.slice(0, 12)}</code> · Prompt{" "}
            <code title={detail.prompt_digest}>{detail.prompt_digest.slice(0, 12)}</code>
          </p>
          <pre>{detail.prompt_content || "（空指令）"}</pre>
          {base !== candidate && (
            <>
              <details open>
                <summary>结构化配置差异（v{base} → v{candidate}）</summary>
                <FieldChangesView changes={detail.field_changes} />
              </details>
              <details open>
                <summary>系统指令逐行差异（v{base} → v{candidate}）</summary>
                <pre>{detail.prompt_diff || "两版系统指令内容相同"}</pre>
              </details>
            </>
          )}
        </section>
      )}

      <section>
        <h4>自定义评测样本</h4>
        {samples.map((item, i) => (
          <div key={i} style={{ marginBottom: 8 }}>
            <label>
              样本 {i + 1} 输入
              <Input.TextArea
                disabled={busy}
                maxLength={4000}
                value={item.question}
                onChange={(e) => editSample(i, "question", e.target.value)}
              />
            </label>
            <label>
              回答应包含的文本（可选）
              <Input
                disabled={busy}
                maxLength={500}
                value={item.expected_contains}
                onChange={(e) => editSample(i, "expected_contains", e.target.value)}
              />
            </label>
            {item.reference_answer && (
              <details style={{ marginTop: 6 }}>
                <summary>来源轨迹参考回答（供编写预期文本参考）</summary>
                <pre>{item.reference_answer}</pre>
              </details>
            )}
          </div>
        ))}
        <Space wrap style={{ marginBottom: 8 }}>
          <Button
            disabled={busy || samples.length >= 5}
            onClick={() => setSamples((items) => [...items, { question: "", expected_contains: "" }])}
          >
            添加样本（{samples.length}/5）
          </Button>
          {samples.length > 1 && (
            <Button disabled={busy} onClick={() => setSamples((items) => items.slice(0, -1))}>
              移除最后一条
            </Button>
          )}
        </Space>
        <p>两个版本使用相同输入并发评测，共调用默认模型 {samples.length * 2} 次。</p>
        <Button
          type="primary"
          disabled={!detail || base === candidate || samples.some((item) => !item.question.trim())}
          loading={busy}
          onClick={() => void evaluate()}
        >
          运行对比评测
        </Button>
      </section>

      <section>
        <h4>评测报告</h4>
        {detail && !reports.length && <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无评测报告" />}
        {reports.map((report) => (
          <details key={report.id} open={reports[0].id === report.id}>
            <summary>
              v{report.base_revision ?? "—"} 与 v{report.candidate_revision ?? "—"} · {report.state} · {report.created_at.replace("T", " ").slice(0, 19)}
            </summary>
            {report.error_message && <Alert type="error" showIcon message={report.error_message} style={{ marginBottom: 8 }} />}
            <p>
              {report.report?.model_name || "默认模型"}{report.report?.model_id != null ? `（#${report.report.model_id}）` : ""} · 温度 {report.report?.temperature ?? "—"} · 思考 {report.report?.thinking_mode ?? "—"} · 输出上限 {report.report?.max_output_tokens ?? "—"} Token
            </p>
            {(report.report?.samples ?? []).map((sample, index) => (
              <section key={sample.label || String(index)}>
                <h4>{sample.label || `样本 ${index + 1}`} · {sample.question}</h4>
                {sample.expected && <p>通过条件：{sample.expected}</p>}
                {sample.fixture != null && (
                  <details>
                    <summary>固定工具结果</summary>
                    <pre>{JSON.stringify(sample.fixture, null, 2)}</pre>
                  </details>
                )}
                <div className="prompt-answers">
                  {sample.answers.map((answer) => (
                    <Card size="small" title={`v${answer.version}`} key={answer.version}>
                      <Tag>
                        {answer.error ??
                          (answer.automatic_pass == null
                            ? "需人工判读"
                            : answer.automatic_pass
                              ? "包含预期文本"
                              : "缺少预期文本")}
                      </Tag>
                      <p>
                        {answer.ttft_ms != null ? `首字 ${answer.ttft_ms} ms · ` : ""}
                        总耗时 {answer.elapsed_ms} ms ·{" "}
                        {answer.total_tokens == null ? "Token 未报告" : `${answer.total_tokens} Token`}
                      </p>
                      <pre>{answer.answer}</pre>
                      {!answer.error && (
                        <Space wrap>
                          {answer.manual_pass != null && <Tag>人工{answer.manual_pass ? "通过" : "未通过"}</Tag>}
                          <Button size="small" disabled={busy} onClick={() => void review(report, index, answer, true)}>
                            判为通过
                          </Button>
                          <Button size="small" disabled={busy} onClick={() => void review(report, index, answer, false)}>
                            判为未通过
                          </Button>
                        </Space>
                      )}
                    </Card>
                  ))}
                </div>
              </section>
            ))}
          </details>
        ))}
        {(page > 1 || more) && (
          <Space>
            <Button disabled={busy || page === 1} onClick={() => setPage(page - 1)}>上一页</Button>
            <Button disabled={busy || !more} onClick={() => setPage(page + 1)}>下一页</Button>
          </Space>
        )}
      </section>
    </div>
  );
}

export default function PromptHistory({
  agentId,
  latest,
  version,
  onRolledBack,
}: {
  agentId: number;
  latest: number;
  version?: number;
  onRolledBack?: (agent: Agent) => void;
}) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <Button size="small" onClick={() => setOpen(true)}>修订版本与评测 · v{latest}</Button>
      <Drawer title="不可变修订版本与评测" width="min(920px, 100vw)" open={open} onClose={() => setOpen(false)}>
        {open && <HistoryPanel key={`${agentId}:${latest}`} agentId={agentId} latest={latest} version={version} onRolledBack={onRolledBack} />}
      </Drawer>
    </>
  );
}
