import { useCallback, useEffect, useState } from "react";
import { Button, Empty, Pagination, Select, Skeleton, Tabs } from "antd";
import { ArrowUpRight, History } from "lucide-react";
import { Link, useLocation, useSearchParams } from "react-router-dom";
import { listSessionRuns, request } from "@/lib/api";
import { PageHeader } from "@/components/ResourcePage";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { LoadError, SessionDirectory, useRunAgentDirectory, type Update } from "./SessionDirectory";
import RunStatus from "./RunStatus";
import PlatformHistory from "./PlatformHistory";
import { orchestrationRunHref, positiveInteger, runHref, sessionHref, traceTime, type OrchestrationRunPage } from "./run-view";
import "@/styles/run-trace.css";

function SessionHistory({ agent, session, page, update }: { agent: number; session: string; page: number; update: Update }) {
  const { search } = useLocation();
  const load = useCallback(() => listSessionRuns(agent, session, page), [agent, session, page]);
  const { data, error, loading, refresh } = useResourceQuery(load, { items: [], total: 0, page: 1, page_size: 20 });
  const lastPage = Math.max(1, Math.ceil(data.total / data.page_size));
  const outOfRange = !loading && !error && data.page === page && page > lastPage;
  useEffect(() => {
    if (outOfRange) update({ page: lastPage === 1 ? undefined : lastPage }, true);
  }, [lastPage, outOfRange, update]);
  return <>
    <header className="history-results-heading"><h2>会话运行</h2><Link className="trace-link" to={sessionHref(agent, session)}>打开会话</Link></header>
    {error ? <LoadError error={error} retry={refresh} /> : loading || outOfRange ? <Skeleton active />
      : !data.items.length ? <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="本页没有运行记录" />
      : <ul className="history-run-list">{data.items.map(run => <li key={run.id}><Link to={runHref(run.id)} state={{ historySearch: search }}>
        <div><code>{run.id}</code><small>{traceTime(run.create_time)} · {run.model_id != null ? "模型 #" + run.model_id : "模型未记录"}</small></div>
        <RunStatus state={run.state} /><ArrowUpRight size={16} aria-hidden />
      </Link></li>)}</ul>}
    {!!data.total && !outOfRange && <Pagination size="small" current={page} pageSize={data.page_size} total={data.total}
      showSizeChanger={false} onChange={value => update({ page: value === 1 ? undefined : value })} />}
  </>;
}

function ThreadDirectory({ params, update }: { params: URLSearchParams; update: Update }) {
  const thread = params.get("thread");
  const archived = params.has("archive");
  const [cursorHistory, setCursorHistory] = useState<(string | null)[]>([null]);
  const currentCursor = cursorHistory.at(-1) ?? null;
  const load = useCallback(() => {
    const query = new URLSearchParams({ archived: String(archived) });
    if (currentCursor) query.set("cursor", currentCursor);
    return request<{ items: { id: string; title: string }[]; next_cursor: string | null }>("/orchestration/threads?" + query);
  }, [currentCursor, archived]);
  const { data, loading, error, refresh } = useResourceQuery(load, { items: [], next_cursor: null });
  const options = data.items.map(row => ({ label: row.title, value: row.id }));
  if (thread && !options.some(item => item.value === thread)) options.unshift({ label: thread, value: thread });
  return <div className="history-filter">
    <Tabs activeKey={archived ? "archive" : "active"} items={[{ key: "active", label: "进行中" }, { key: "archive", label: "已归档" }]}
      onChange={key => {
        setCursorHistory([null]);
        update({ archive: key === "archive" ? 1 : undefined, thread: undefined, before: undefined });
      }} />
    <label htmlFor="history-thread">协作对话</label>
    <Select id="history-thread" aria-label="协作对话" value={thread ?? undefined} options={options} loading={loading}
      placeholder="选择协作对话" showSearch optionFilterProp="label" onChange={value => update({ thread: value, before: undefined })} />
    {error && <LoadError error={error} retry={refresh} />}
    {!loading && <div className="history-pager">
      {cursorHistory.length > 1 && <Button size="small" onClick={() => setCursorHistory(history => history.slice(0, -1))}>上一页对话</Button>}
      {data.next_cursor && <Button size="small" onClick={() => setCursorHistory(history => [...history, data.next_cursor])}>下一页对话</Button>}
    </div>}
  </div>;
}

function ThreadHistory({ thread, before, update }: { thread: string; before?: number; update: Update }) {
  const { search } = useLocation();
  const query = new URLSearchParams({ limit: "20" });
  if (before) query.set("before_turn", String(before));
  const path = "/orchestration/threads/" + encodeURIComponent(thread) + "?" + query;
  const { data, error, loading, refresh } = useResourceQuery(useCallback(() => request<OrchestrationRunPage>(path), [path]), null);
  return <>
    <header className="history-results-heading"><h2>{data?.title ?? "协作轮次"}</h2>
      <Link className="trace-link" to={"/chat/" + encodeURIComponent(thread)}>打开协作对话</Link></header>
    {error ? <LoadError error={error} retry={refresh} /> : loading ? <Skeleton active />
      : !data?.turns.length ? <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="本页没有协作运行记录" />
      : <ul className="history-run-list">{data.turns.map(run => <li key={run.run_id}>
        <Link to={orchestrationRunHref(run.run_id, thread, run.turn)} state={{ historySearch: search }}>
          <div><strong>第 {run.turn} 轮 · {run.name}</strong><small>{run.title}</small><code>{run.run_id}</code></div>
          <RunStatus state={run.state} /><ArrowUpRight size={16} aria-hidden />
        </Link>
      </li>)}</ul>}
    <div className="history-pager">
      {before && <Button size="small" onClick={() => update({ before: undefined })}>最新轮次</Button>}
      {data?.next_before != null && !loading && !error && <Button size="small" onClick={() => update({ before: data.next_before ?? undefined })}>更早轮次</Button>}
    </div>
  </>;
}

export default function ExecutionHistory({ admin }: { admin: boolean }) {
  const [params, setParams] = useSearchParams();
  const thread = params.get("thread");
  const orchestration = params.get("view") === "orchestration" || params.get("view") === "workspace" || Boolean(thread);
  const platform = admin && !orchestration && params.get("view") === "platform";
  const session = params.get("session");
  const agent = positiveInteger(params.get("agent"));
  const page = positiveInteger(params.get("page")) ?? 1;
  const before = positiveInteger(params.get("before"));
  const directory = useRunAgentDirectory(params, !orchestration && !platform);
  const update = useCallback<Update>((changes, replace = false) => {
    const next = new URLSearchParams(params);
    for (const [key, value] of Object.entries(changes)) {
      if (value === undefined) next.delete(key);
      else next.set(key, String(value));
    }
    setParams(next, { replace });
  }, [params, setParams]);

  const tabs = <Tabs activeKey={platform ? "platform" : orchestration ? "orchestration" : "session"} items={[
    { key: "session", label: "Agent 会话" }, { key: "orchestration", label: "协作对话" },
    ...admin ? [{ key: "platform", label: "平台" }] : [],
  ]} onChange={key => setParams(key === "session" ? {} : { view: key })} />;

  return <div className="workspace trace-page">
    <PageHeader title="执行历史" />
    {platform ? <>{tabs}<PlatformHistory params={params} update={update} /></> : <div className="history-layout">
      <aside className="history-directory" aria-label="运行来源">
        {tabs}
        {orchestration ? <ThreadDirectory params={params} update={update} /> : <SessionDirectory params={params} update={update} directory={directory} />}
      </aside>
      <section className="history-results" aria-label="运行记录">
        {orchestration && thread ? <ThreadHistory key={thread} thread={thread} before={before} update={update} />
          : !orchestration && agent && session ? <SessionHistory key={agent + ":" + session} agent={agent} session={session} page={page} update={update} />
          : <div className="history-placeholder"><History size={27} aria-hidden /><h2>{orchestration ? "选择协作对话" : "选择 Agent 和会话"}</h2></div>}
      </section>
    </div>}
  </div>;
}
