import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Empty,
  Input,
  Select,
  Space,
  Spin,
  Table,
  Tabs,
  Tag,
  Tooltip,
  type TableColumnsType,
} from "antd";
import {
  Activity,
  PlayCircle,
  RefreshCw,
  Search,
  ShieldCheck,
} from "lucide-react";
import { useNavigate } from "react-router-dom";
import type { User } from "@/lib/api";
import { elapsedLabel, serverTime } from "@/lib/chat-format";
import {
  getObservabilityOverview,
  listObservabilityTraces,
  type ObservabilityDailyPoint,
  type ObservabilityModelStat,
  type ObservabilityOverviewOut,
  type ObservabilityToolStat,
  type TraceSummaryOut,
} from "@/lib/observability-api";
import { runFailureMessage, runStateLabel, runStateTone } from "@/lib/run-labels";
import { usePageLocation } from "@/layout/page-location";
import "@/styles/observability.css";

const WINDOW_OPTIONS = [
  { value: 7, label: "近 7 天" },
  { value: 14, label: "近 14 天" },
  { value: 30, label: "近 30 天" },
  { value: 90, label: "近 90 天" },
];

const STATE_OPTIONS = [
  { value: "", label: "全部状态" },
  { value: "completed", label: "已完成" },
  { value: "failed", label: "失败" },
  { value: "timed_out", label: "已超时" },
  { value: "interrupted", label: "待确认" },
  { value: "cancelled", label: "已取消" },
  { value: "running", label: "运行中" },
];

const TRIGGER_OPTIONS = [
  { value: "", label: "全部来源" },
  { value: "user_direct", label: "对话发起" },
  { value: "delegation", label: "子代理委派" },
  { value: "schedule", label: "定时自动化" },
  { value: "webhook", label: "Webhook" },
  { value: "manual", label: "手动试跑" },
];

const TRIGGER_LABELS: Record<string, string> = {
  user_direct: "对话",
  delegation: "子代理委派",
  schedule: "定时自动化",
  webhook: "Webhook",
  manual: "手动试跑",
};

function formatCompactNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M`;
  if (value >= 1_000) return `${(value / 1_000).toFixed(1)}K`;
  return String(Math.round(value));
}

function formatDurationMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return elapsedLabel(ms);
}

function formatPct(rate: number | null | undefined): string {
  if (rate === null || rate === undefined || !Number.isFinite(rate)) return "—";
  const pct = rate <= 1 ? rate * 100 : rate;
  return `${pct.toFixed(1)}%`;
}

function formatDateTime(value: string | null | undefined): string {
  if (!value) return "—";
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return value;
  return new Date(ts).toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function DailyTrendChart({ series }: { series: ObservabilityDailyPoint[] }) {
  const maxRuns = useMemo(() => Math.max(1, ...series.map((item) => item.total_runs)), [series]);

  if (series.length === 0) {
    return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无每日趋势数据" />;
  }

  return (
    <div className="yp-obs-trend-card">
      <div className="yp-obs-trend-head">
        <span className="yp-obs-card-title">每日运行趋势</span>
        <div className="yp-obs-trend-legend">
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-model" />成功 / 其它</span>
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-error" />失败</span>
        </div>
      </div>
      <div className="yp-obs-trend-bars" role="img" aria-label="每日运行次数柱状图">
        {series.map((point) => {
          const totalPct = Math.max(point.total_runs > 0 ? 6 : 0, (point.total_runs / maxRuns) * 100);
          const failPct = point.total_runs > 0 ? (point.failed_runs / point.total_runs) * 100 : 0;
          const shortDate = point.date.slice(5);
          return (
            <Tooltip
              key={point.date}
              title={`${point.date}：共 ${point.total_runs} 次（失败 ${point.failed_runs} 次），Token ${formatCompactNumber(point.total_tokens)}，平均耗时 ${formatDurationMs(point.avg_duration_ms)}`}
            >
              <div className="yp-obs-trend-col">
                <div className="yp-obs-trend-bar-track">
                  <div className="yp-obs-trend-bar-total" style={{ height: `${totalPct}%` }}>
                    {point.failed_runs > 0 && (
                      <div className="yp-obs-trend-bar-fail" style={{ height: `${failPct}%` }} />
                    )}
                  </div>
                </div>
                <span className="yp-obs-trend-date">{shortDate}</span>
              </div>
            </Tooltip>
          );
        })}
      </div>
    </div>
  );
}

function KpiGrid({ overview, showPlatformExtras = false }: { overview: ObservabilityOverviewOut; showPlatformExtras?: boolean }) {
  return (
    <div className="yp-obs-kpi-grid">
      <div className="yp-obs-kpi-card">
        <span className="yp-obs-kpi-label">总运行次数</span>
        <strong className="yp-obs-kpi-value">{overview.total_runs.toLocaleString("zh-CN")}</strong>
        <span className="yp-obs-kpi-sub">
          完成 {overview.completed_runs} · 失败 {overview.failed_runs} · 超时 {overview.timed_out_runs}
        </span>
      </div>
      <div className="yp-obs-kpi-card">
        <span className="yp-obs-kpi-label">成功率</span>
        <strong className="yp-obs-kpi-value">{formatPct(overview.success_rate)}</strong>
        <span className="yp-obs-kpi-sub">取消 {overview.cancelled_runs} · 中断 {overview.interrupt_count}</span>
      </div>
      <div className="yp-obs-kpi-card">
        <span className="yp-obs-kpi-label">P50 / P95 耗时</span>
        <strong className="yp-obs-kpi-value">
          {formatDurationMs(overview.p50_duration_ms)} / {formatDurationMs(overview.p95_duration_ms)}
        </strong>
        <span className="yp-obs-kpi-sub">平均 {formatDurationMs(overview.avg_duration_ms)}</span>
      </div>
      <div className="yp-obs-kpi-card">
        <span className="yp-obs-kpi-label">平均首字延迟 (TTFT)</span>
        <strong className="yp-obs-kpi-value">{formatDurationMs(overview.avg_ttft_ms)}</strong>
        <span className="yp-obs-kpi-sub">P95 TTFT {formatDurationMs(overview.p95_ttft_ms)}</span>
      </div>
      <div className="yp-obs-kpi-card">
        <span className="yp-obs-kpi-label">总 Token / 缓存命中率</span>
        <strong className="yp-obs-kpi-value">
          {formatCompactNumber(overview.total_tokens)} · {formatPct(overview.cache_hit_rate)}
        </strong>
        <span className="yp-obs-kpi-sub">
          输入 {formatCompactNumber(overview.total_input_tokens)} · 缓存 {formatCompactNumber(overview.total_cached_input_tokens)}
        </span>
      </div>
      {showPlatformExtras && (
        <div className="yp-obs-kpi-card">
          <span className="yp-obs-kpi-label">工具调用与防护</span>
          <strong className="yp-obs-kpi-value">
            {formatCompactNumber(overview.total_tool_calls)} · 错误 {formatPct(overview.tool_error_rate)}
          </strong>
          <span className="yp-obs-kpi-sub">
            压缩 {overview.compaction_count} · 循环拦截 {overview.doom_loop_count}
          </span>
        </div>
      )}
    </div>
  );
}

export default function Observability({ user }: { user: User }) {
  const navigate = useNavigate();
  const isAdmin = user.role === "admin";
  usePageLocation({ title: "运行观测" });

  const [activeTab, setActiveTab] = useState<"personal" | "global">("personal");
  const [windowDays, setWindowDays] = useState<number>(7);

  // Personal overview state
  const [personalOverview, setPersonalOverview] = useState<ObservabilityOverviewOut | null>(null);
  const [loadingPersonalOverview, setLoadingPersonalOverview] = useState(false);

  // Global overview state (admin only)
  const [globalOverview, setGlobalOverview] = useState<ObservabilityOverviewOut | null>(null);
  const [loadingGlobalOverview, setLoadingGlobalOverview] = useState(false);

  // Trace list state
  const [stateFilter, setStateFilter] = useState<string>("");
  const [triggerFilter, setTriggerFilter] = useState<string>("");
  const [searchText, setSearchText] = useState<string>("");
  const [debouncedSearch, setDebouncedSearch] = useState<string>("");
  const [page, setPage] = useState<number>(1);
  const [traces, setTraces] = useState<TraceSummaryOut[]>([]);
  const [tracesTotal, setTracesTotal] = useState<number>(0);
  const [loadingTraces, setLoadingTraces] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const overviewAbortRef = useRef<AbortController | null>(null);
  const tracesAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedSearch(searchText);
      setPage(1);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [searchText]);

  const loadPersonalOverview = useCallback(async () => {
    overviewAbortRef.current?.abort();
    const controller = new AbortController();
    overviewAbortRef.current = controller;
    setLoadingPersonalOverview(true);
    setError(null);
    try {
      const data = await getObservabilityOverview({ scope: "personal", window_days: windowDays }, controller.signal);
      if (!controller.signal.aborted) setPersonalOverview(data);
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(err instanceof Error ? err.message : "加载个人观测指标失败");
      }
    } finally {
      if (!controller.signal.aborted) setLoadingPersonalOverview(false);
    }
  }, [windowDays]);

  const loadGlobalOverview = useCallback(async () => {
    if (!isAdmin) return;
    overviewAbortRef.current?.abort();
    const controller = new AbortController();
    overviewAbortRef.current = controller;
    setLoadingGlobalOverview(true);
    setError(null);
    try {
      const data = await getObservabilityOverview({ scope: "global", window_days: windowDays }, controller.signal);
      if (!controller.signal.aborted) setGlobalOverview(data);
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(err instanceof Error ? err.message : "加载平台汇总指标失败");
      }
    } finally {
      if (!controller.signal.aborted) setLoadingGlobalOverview(false);
    }
  }, [isAdmin, windowDays]);

  const loadTraces = useCallback(async () => {
    tracesAbortRef.current?.abort();
    const controller = new AbortController();
    tracesAbortRef.current = controller;
    setLoadingTraces(true);
    try {
      const since = new Date(Date.now() - windowDays * 24 * 60 * 60 * 1000).toISOString();
      const res = await listObservabilityTraces(
        {
          state: stateFilter || undefined,
          trigger_source: triggerFilter || undefined,
          search: debouncedSearch || undefined,
          since,
          page,
          page_size: 20,
        },
        controller.signal,
      );
      if (!controller.signal.aborted) {
        setTraces(res.items);
        setTracesTotal(res.total);
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(err instanceof Error ? err.message : "加载运行轨迹列表失败");
      }
    } finally {
      if (!controller.signal.aborted) setLoadingTraces(false);
    }
  }, [windowDays, stateFilter, triggerFilter, debouncedSearch, page]);

  useEffect(() => {
    if (activeTab === "personal") {
      void loadPersonalOverview();
    } else if (isAdmin) {
      void loadGlobalOverview();
    }
  }, [activeTab, isAdmin, loadPersonalOverview, loadGlobalOverview]);

  useEffect(() => {
    if (activeTab === "personal") {
      void loadTraces();
    }
  }, [activeTab, loadTraces]);

  const traceColumns: TableColumnsType<TraceSummaryOut> = [
    {
      title: "运行 / 会话",
      dataIndex: "display_name",
      key: "name",
      render: (_val, record) => (
        <div className="yp-obs-trace-name-cell">
          <strong className="yp-obs-trace-title">
            {record.display_name || record.session_title || record.agent_name || record.run_id.slice(0, 8)}
          </strong>
          <span className="yp-obs-trace-sub yp-obs-mono">
            {record.agent_name ? `${record.agent_name} · ` : ""}
            {record.run_id.slice(0, 10)}
          </span>
        </div>
      ),
    },
    {
      title: "状态",
      dataIndex: "state",
      key: "state",
      width: 110,
      render: (state: string, record) => (
        <Space size={4} direction="vertical">
          <Tag color={runStateTone(state)} style={{ marginInlineEnd: 0 }}>
            {runStateLabel(state)}
          </Tag>
          {record.failure_code && (
            <Tooltip title={runFailureMessage(record.failure_code)}>
              <span className="yp-obs-failure-chip yp-obs-mono">{record.failure_code}</span>
            </Tooltip>
          )}
        </Space>
      ),
    },
    {
      title: "来源",
      dataIndex: "trigger_source",
      key: "trigger_source",
      width: 100,
      render: (src: string) => <Tag style={{ marginInlineEnd: 0 }}>{TRIGGER_LABELS[src] ?? src}</Tag>,
    },
    {
      title: "模型",
      dataIndex: "model_name",
      key: "model_name",
      width: 150,
      ellipsis: true,
      render: (name: string | null) => name || "—",
    },
    {
      title: "耗时 / TTFT",
      key: "latency",
      width: 130,
      render: (_val, record) => (
        <div className="yp-obs-mono">
          <div>{formatDurationMs(record.duration_ms)}</div>
          <div className="yp-obs-muted">{record.ttft_ms !== null ? `TTFT ${formatDurationMs(record.ttft_ms)}` : "—"}</div>
        </div>
      ),
    },
    {
      title: "Token",
      key: "tokens",
      width: 120,
      render: (_val, record) => {
        const hitRate = record.input_tokens && record.input_tokens > 0 && record.cached_input_tokens
          ? `${((record.cached_input_tokens / record.input_tokens) * 100).toFixed(0)}% 缓存`
          : null;
        return (
          <div className="yp-obs-mono">
            <div>{formatCompactNumber(record.total_tokens)}</div>
            {hitRate && <div className="yp-obs-muted">{hitRate}</div>}
          </div>
        );
      },
    },
    {
      title: "调用",
      key: "calls",
      width: 120,
      render: (_val, record) => (
        <span className="yp-obs-muted yp-obs-mono">
          M:{record.model_call_count} · T:{record.tool_call_count}
          {record.subagent_count > 0 ? ` · S:${record.subagent_count}` : ""}
        </span>
      ),
    },
    {
      title: "时间",
      dataIndex: "create_time",
      key: "create_time",
      width: 145,
      render: (val: string) => <span className="yp-obs-mono yp-obs-muted">{formatDateTime(val)}</span>,
    },
    {
      title: "操作",
      key: "action",
      width: 90,
      render: (_val, record) => (
        <Button
          size="small"
          type="link"
          icon={<PlayCircle size={14} />}
          onClick={(event) => {
            event.stopPropagation();
            navigate(`/observability/runs/${record.run_id}`);
          }}
        >
          回放
        </Button>
      ),
    },
  ];

  const modelColumns: TableColumnsType<ObservabilityModelStat> = [
    { title: "模型", dataIndex: "model_name", key: "model_name" },
    { title: "调用次数", dataIndex: "call_count", key: "call_count", render: (v: number) => <span className="yp-obs-mono">{v}</span> },
    { title: "总 Token", dataIndex: "total_tokens", key: "total_tokens", render: (v: number) => <span className="yp-obs-mono">{formatCompactNumber(v)}</span> },
    {
      title: "缓存命中 Token",
      dataIndex: "cached_input_tokens",
      key: "cached_input_tokens",
      render: (v: number, row) => {
        const rate = row.total_tokens > 0 ? ` (${((v / row.total_tokens) * 100).toFixed(1)}%)` : "";
        return <span className="yp-obs-mono">{formatCompactNumber(v)}{rate}</span>;
      },
    },
    { title: "平均 TTFT", dataIndex: "avg_ttft_ms", key: "avg_ttft_ms", render: (v: number | null) => <span className="yp-obs-mono">{formatDurationMs(v)}</span> },
    { title: "平均耗时", dataIndex: "avg_duration_ms", key: "avg_duration_ms", render: (v: number | null) => <span className="yp-obs-mono">{formatDurationMs(v)}</span> },
    {
      title: "错误数",
      dataIndex: "error_count",
      key: "error_count",
      render: (v: number) => <Tag color={v > 0 ? "error" : "default"} style={{ marginInlineEnd: 0 }}>{v}</Tag>,
    },
  ];

  const toolColumns: TableColumnsType<ObservabilityToolStat> = [
    { title: "工具名称", dataIndex: "tool_name", key: "tool_name", render: (v: string) => <span className="yp-obs-mono">{v}</span> },
    { title: "类别", dataIndex: "call_kind", key: "call_kind", render: (v: string | null) => v || "—" },
    { title: "总调用", dataIndex: "total_calls", key: "total_calls", render: (v: number) => <span className="yp-obs-mono">{v}</span> },
    { title: "失败次数", dataIndex: "failed_calls", key: "failed_calls", render: (v: number) => <span className="yp-obs-mono">{v}</span> },
    {
      title: "错误率",
      dataIndex: "error_rate",
      key: "error_rate",
      render: (v: number) => <Tag color={v > 0.1 ? "error" : v > 0 ? "warning" : "default"} style={{ marginInlineEnd: 0 }}>{formatPct(v)}</Tag>,
    },
    { title: "平均耗时", dataIndex: "avg_duration_ms", key: "avg_duration_ms", render: (v: number | null) => <span className="yp-obs-mono">{formatDurationMs(v)}</span> },
  ];

  const personalTabContent = (
    <div className="yp-obs-tab-body">
      {loadingPersonalOverview && !personalOverview ? (
        <div className="yp-obs-spin-center"><Spin /></div>
      ) : personalOverview ? (
        <>
          <KpiGrid overview={personalOverview} />
          <DailyTrendChart series={personalOverview.daily_series} />
        </>
      ) : null}

      <section className="yp-obs-table-card" aria-label="我的运行轨迹列表">
        <div className="yp-obs-table-toolbar">
          <div className="yp-obs-card-title">运行轨迹明细</div>
          <Space size="small" wrap>
            <Input
              allowClear
              size="small"
              prefix={<Search size={13} />}
              placeholder="搜索会话、Agent 或 Run ID…"
              value={searchText}
              onChange={(e) => setSearchText(e.target.value)}
              style={{ width: 220 }}
            />
            <Select
              size="small"
              value={stateFilter}
              options={STATE_OPTIONS}
              onChange={(val) => {
                setStateFilter(val);
                setPage(1);
              }}
              style={{ width: 120 }}
            />
            <Select
              size="small"
              value={triggerFilter}
              options={TRIGGER_OPTIONS}
              onChange={(val) => {
                setTriggerFilter(val);
                setPage(1);
              }}
              style={{ width: 130 }}
            />
          </Space>
        </div>

        <Table<TraceSummaryOut>
          rowKey="run_id"
          size="small"
          loading={loadingTraces}
          columns={traceColumns}
          dataSource={traces}
          scroll={{ x: 960 }}
          onRow={(record) => ({
            onClick: () => navigate(`/observability/runs/${record.run_id}`),
            className: "yp-obs-clickable-row",
          })}
          pagination={{
            current: page,
            pageSize: 20,
            total: tracesTotal,
            showSizeChanger: false,
            showTotal: (t) => `共 ${t} 条轨迹`,
            onChange: (next) => setPage(next),
          }}
        />
      </section>
    </div>
  );

  const globalTabContent = (
    <div className="yp-obs-tab-body">
      <Alert
        type="info"
        showIcon
        icon={<ShieldCheck size={16} />}
        message="仅展示跨用户脱敏聚合统计，不包含任何用户对话正文或个人运行明细"
        action={
          globalOverview && (
            <Tag color={globalOverview.otlp_enabled ? "success" : "default"} style={{ marginInlineEnd: 0 }}>
              {globalOverview.otlp_enabled ? "OTLP 导出已启用" : "OTLP 导出未启用"}
            </Tag>
          )
        }
      />

      {loadingGlobalOverview && !globalOverview ? (
        <div className="yp-obs-spin-center"><Spin /></div>
      ) : globalOverview ? (
        <>
          <KpiGrid overview={globalOverview} showPlatformExtras />
          <DailyTrendChart series={globalOverview.daily_series} />

          <div className="yp-obs-global-grid">
            <section className="yp-obs-table-card">
              <div className="yp-obs-card-title">模型 TTFT 与缓存效率</div>
              <Table<ObservabilityModelStat>
                rowKey={(r) => `${r.model_id ?? "none"}-${r.model_name}`}
                size="small"
                columns={modelColumns}
                dataSource={globalOverview.by_model}
                pagination={false}
                scroll={{ x: 600 }}
              />
            </section>

            <section className="yp-obs-table-card">
              <div className="yp-obs-card-title">高频失败工具</div>
              <Table<ObservabilityToolStat>
                rowKey={(r) => `${r.call_kind ?? "tool"}-${r.tool_name}`}
                size="small"
                columns={toolColumns}
                dataSource={globalOverview.top_failing_tools}
                pagination={false}
                scroll={{ x: 520 }}
              />
            </section>
          </div>

          <section className="yp-obs-table-card">
            <div className="yp-obs-card-title">失败原因分布</div>
            {globalOverview.failure_breakdown.length === 0 ? (
              <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="时间窗口内无失败记录" />
            ) : (
              <div className="yp-obs-failure-list">
                {globalOverview.failure_breakdown.map((item) => {
                  const maxCount = Math.max(1, ...globalOverview.failure_breakdown.map((x) => x.count));
                  const pct = (item.count / maxCount) * 100;
                  return (
                    <div key={item.failure_code} className="yp-obs-failure-row">
                      <div className="yp-obs-failure-info">
                        <span className="yp-obs-mono">{item.failure_code}</span>
                        <span className="yp-obs-muted">{runFailureMessage(item.failure_code)}</span>
                      </div>
                      <div className="yp-obs-failure-bar-wrap">
                        <div className="yp-obs-failure-bar" style={{ width: `${Math.max(4, pct)}%` }} />
                      </div>
                      <strong className="yp-obs-mono">{item.count}</strong>
                    </div>
                  );
                })}
              </div>
            )}
          </section>
        </>
      ) : null}
    </div>
  );

  return (
    <div className="yp-obs-page">
      <header className="yp-obs-header">
        <div className="yp-obs-title-group">
          <h1 className="yp-obs-title">
            <Activity size={20} aria-hidden="true" />
            运行观测
          </h1>
          <p className="yp-obs-subtitle">追踪 Agent 执行链路、耗时与 Token 效率，并支持逐步时间轴回放与检查点分叉。</p>
        </div>

        <Space size="small" wrap>
          <Select
            size="middle"
            value={windowDays}
            options={WINDOW_OPTIONS}
            onChange={(val) => {
              setWindowDays(val);
              setPage(1);
            }}
            style={{ width: 112 }}
          />
          <Button
            icon={<RefreshCw size={14} />}
            onClick={() => {
              if (activeTab === "personal") {
                void loadPersonalOverview();
                void loadTraces();
              } else {
                void loadGlobalOverview();
              }
            }}
          >
            刷新
          </Button>
        </Space>
      </header>

      {error && <Alert type="error" showIcon message={error} closable onClose={() => setError(null)} />}

      <Tabs
        activeKey={activeTab}
        onChange={(key) => setActiveTab(key as "personal" | "global")}
        items={[
          {
            key: "personal",
            label: "我的运行与轨迹",
            children: personalTabContent,
          },
          ...(isAdmin
            ? [
                {
                  key: "global",
                  label: "平台汇总指标（脱敏）",
                  children: globalTabContent,
                },
              ]
            : []),
        ]}
      />
    </div>
  );
}
