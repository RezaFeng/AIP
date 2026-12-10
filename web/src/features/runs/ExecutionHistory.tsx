import { useCallback, useEffect } from "react";
import { Empty, Pagination, Skeleton, Tabs, Tag } from "antd";
import { ArrowUpRight, History } from "lucide-react";
import { Link, useLocation, useSearchParams } from "react-router-dom";
import { listSessionRuns } from "@/lib/api";
import { PageHeader } from "@/components/ResourcePage";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { LoadError, SessionDirectory, useRunAgentDirectory, type Update } from "./SessionDirectory";
import RunStatus from "./RunStatus";
import PlatformHistory from "./PlatformHistory";
import { positiveInteger, runHref, sessionHref, traceTime } from "./run-view";
import "@/styles/run-trace.css";

function SessionHistory({ session, page, update }: { session: string; page: number; update: Update }) {
  const { search } = useLocation();
  const load = useCallback(() => listSessionRuns(session, page, undefined, true), [session, page]);
  const { data, error, loading, refresh } = useResourceQuery(load, { items: [], total: 0, page: 1, page_size: 20 });
  const lastPage = Math.max(1, Math.ceil(data.total / data.page_size));
  const outOfRange = !loading && !error && data.page === page && page > lastPage;
  useEffect(() => {
    if (outOfRange) update({ page: lastPage === 1 ? undefined : lastPage }, true);
  }, [lastPage, outOfRange, update]);
  return (
    <>
      <header className="history-results-heading">
        <h2>对话运行记录</h2>
        <Link className="trace-link" to={sessionHref(session)}>打开对话</Link>
      </header>
      {error ? (
        <LoadError error={error} retry={refresh} />
      ) : loading || outOfRange ? (
        <Skeleton active />
      ) : !data.items.length ? (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="本页没有运行记录" />
      ) : (
        <ul className="history-run-list">
          {data.items.map((run) => (
            <li key={run.id}>
              <Link to={runHref(run.id)} state={{ historySearch: search }}>
                <div>
                  <code>{run.id}</code>
                  {run.parent_run_id && (
                    <Tag style={{ marginInlineStart: 8 }}>
                      子代理{run.display_name ? ` · ${run.display_name}` : ""}
                    </Tag>
                  )}
                  <small>
                    {traceTime(run.create_time)} · {run.model_id != null ? `模型 #${run.model_id}` : "模型未记录"}
                  </small>
                </div>
                <RunStatus state={run.state} />
                <ArrowUpRight size={16} aria-hidden />
              </Link>
            </li>
          ))}
        </ul>
      )}
      {!!data.total && !outOfRange && (
        <Pagination
          size="small"
          current={page}
          pageSize={data.page_size}
          total={data.total}
          showSizeChanger={false}
          onChange={(value) => update({ page: value === 1 ? undefined : value })}
        />
      )}
    </>
  );
}

export default function ExecutionHistory({ admin }: { admin: boolean }) {
  const [params, setParams] = useSearchParams();
  const platform = admin && params.get("view") === "platform";
  const session = params.get("session");
  const page = positiveInteger(params.get("page")) ?? 1;
  const directory = useRunAgentDirectory(params, !platform);
  const update = useCallback<Update>(
    (changes, replace = false) => {
      const next = new URLSearchParams(params);
      for (const [key, value] of Object.entries(changes)) {
        if (value === undefined) next.delete(key);
        else next.set(key, String(value));
      }
      setParams(next, { replace });
    },
    [params, setParams],
  );

  const tabs = (
    <Tabs
      activeKey={platform ? "platform" : "session"}
      items={[
        { key: "session", label: "对话会话" },
        ...(admin ? [{ key: "platform", label: "平台" }] : []),
      ]}
      onChange={(key) => setParams(key === "session" ? {} : { view: key })}
    />
  );

  return (
    <div className="workspace trace-page">
      <PageHeader title="执行历史" />
      {platform ? (
        <>
          {tabs}
          <PlatformHistory params={params} update={update} />
        </>
      ) : (
        <div className="history-layout">
          <aside className="history-directory" aria-label="运行来源">
            {tabs}
            <SessionDirectory params={params} update={update} directory={directory} />
          </aside>
          <section className="history-results" aria-label="运行记录">
            {session ? (
              <SessionHistory key={session} session={session} page={page} update={update} />
            ) : (
              <div className="history-placeholder">
                <History size={27} aria-hidden />
                <h2>选择对话会话</h2>
              </div>
            )}
          </section>
        </div>
      )}
    </div>
  );
}
