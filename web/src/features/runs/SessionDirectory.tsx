import { useCallback } from "react";
import { Alert, Button, Pagination, Select, Tabs } from "antd";
import { listAgents, listSessions, listSharedAgents } from "@/lib/api";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { positiveInteger } from "./run-view";

export type Update = (changes: Record<string, string | number | undefined>, replace?: boolean) => void;

export function LoadError({ error, retry }: { error: string; retry: () => void }) {
  return <Alert type="error" showIcon message={error} action={<Button size="small" onClick={retry}>重试</Button>} />;
}

const initialPage = { items: [], total: 0, page: 1, page_size: 20 };
const loadRecentAgents = () => listAgents(1);

export function useRunAgentDirectory(params: URLSearchParams, active: boolean, summary = false) {
  const shared = params.get("scope") === "shared";
  const page = positiveInteger(params.get("agentPage")) ?? 1;
  const recentOwned = useResourceQuery(loadRecentAgents, initialPage, active && (summary || (!shared && page === 1)));
  const ownedPage = useResourceQuery(useCallback(() => listAgents(page), [page]), initialPage, active && !shared && page > 1);
  const sharedAgents = useResourceQuery(listSharedAgents, [], active && (summary || shared));
  return { recentOwned, ownedPage, sharedAgents };
}

export function SessionDirectory({
  params,
  update,
  directory,
  showErrors = true,
}: {
  params: URLSearchParams;
  update: Update;
  directory: ReturnType<typeof useRunAgentDirectory>;
  showErrors?: boolean;
}) {
  const filterMode = params.get("filter") ?? "all";
  const agent = positiveInteger(params.get("agent"));
  const session = params.get("session") ?? undefined;
  const archived = params.has("archive");
  const sessionPage = positiveInteger(params.get("sessionPage")) ?? 1;

  const owned = directory.recentOwned;
  const incoming = directory.sharedAgents;
  const agentOptions = [
    ...(owned.loading || owned.error ? [] : owned.data.items.map((item) => ({ value: item.id, label: item.name }))),
    ...(incoming.loading || incoming.error ? [] : incoming.data.map((item) => ({ value: item.id, label: `${item.name}（共享）` }))),
  ];
  if (agent && !agentOptions.some((item) => item.value === agent)) {
    agentOptions.unshift({ value: agent, label: `Agent #${agent}` });
  }

  const loadSessions = useCallback(
    () =>
      listSessions({
        page: sessionPage,
        archived,
        agentId: filterMode === "agent" ? agent : undefined,
        generalOnly: filterMode === "general",
      }),
    [sessionPage, archived, filterMode, agent],
  );
  const sessionsQuery = useResourceQuery(loadSessions, initialPage);
  const sessionOptions = (sessionsQuery.loading || sessionsQuery.error ? [] : sessionsQuery.data.items).map((item) => ({
    label: item.agent_name ? `${item.title} · ${item.agent_name}` : item.title,
    value: item.id,
  }));
  if (session && !sessionOptions.some((item) => item.value === session)) {
    sessionOptions.unshift({ label: session, value: session });
  }

  return (
    <div className="history-filter">
      <Tabs
        activeKey={archived ? "archive" : "active"}
        items={[
          { key: "active", label: "进行中" },
          { key: "archive", label: "已归档" },
        ]}
        onChange={(key) =>
          update({ archive: key === "archive" ? 1 : undefined, session: undefined, sessionPage: undefined, page: undefined })
        }
      />
      <label htmlFor="history-scope">对话范围</label>
      <Select
        id="history-scope"
        aria-label="对话范围"
        value={filterMode}
        options={[
          { value: "all", label: "全部对话" },
          { value: "general", label: "通用对话" },
          { value: "agent", label: "按 Agent 筛选" },
        ]}
        onChange={(value) =>
          update({
            filter: value === "all" ? undefined : value,
            agent: value === "agent" ? agent : undefined,
            session: undefined,
            sessionPage: undefined,
            page: undefined,
          })
        }
      />
      {filterMode === "agent" && (
        <>
          <label htmlFor="history-agent">Agent</label>
          <Select
            id="history-agent"
            aria-label="Agent"
            value={agent}
            options={agentOptions}
            loading={owned.loading || incoming.loading}
            placeholder="选择 Agent"
            showSearch
            optionFilterProp="label"
            onChange={(value) => update({ agent: value, session: undefined, sessionPage: undefined, page: undefined })}
          />
          {showErrors && owned.error && <LoadError error={owned.error} retry={owned.refresh} />}
        </>
      )}
      <label htmlFor="history-session">会话</label>
      <Select
        id="history-session"
        aria-label="会话"
        value={session}
        options={sessionOptions}
        loading={sessionsQuery.loading}
        placeholder="选择对话会话"
        showSearch
        optionFilterProp="label"
        onChange={(value) => update({ session: value, page: undefined })}
      />
      {showErrors && sessionsQuery.error && <LoadError error={sessionsQuery.error} retry={sessionsQuery.refresh} />}
      {!sessionsQuery.loading && sessionsQuery.data.total > sessionsQuery.data.page_size && (
        <Pagination
          size="small"
          simple
          current={sessionPage}
          total={sessionsQuery.data.total}
          pageSize={sessionsQuery.data.page_size}
          showSizeChanger={false}
          onChange={(value) => update({ sessionPage: value })}
        />
      )}
    </div>
  );
}
