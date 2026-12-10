import { useEffect, useMemo, useRef, useState } from "react";
import {
  App as AntApp,
  Alert,
  Button,
  Card,
  Descriptions,
  Drawer,
  Input,
  Popconfirm,
  Segmented,
  Skeleton,
  Space,
  Tag,
  Tooltip,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ArrowUpRight,
  Bot,
  LayoutGrid,
  List as ListIcon,
  MessageSquareText,
  Pencil,
  Plus,
  RefreshCw,
  Search,
  Sparkles,
  Trash2,
} from "lucide-react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import {
  ApiError,
  deleteAgent,
  getAgent,
  getDefaultAgent,
  listAgentModels,
  listAgents,
  updateAgent,
  type Agent,
  type AgentModelOption,
  type AgentPage,
  type DefaultAgentSummary,
} from "@/lib/api";
import { EnabledStatus, PageHeader, ResourceCollection, ResourceEmpty } from "@/components/ResourcePage";
import PromptHistory from "./PromptHistory";
import "@/styles/agents.css";

function modelLabel(id: number | null, models: AgentModelOption[]): string {
  if (id == null) return "跟随平台默认模型";
  const model = models.find((item) => item.id === id);
  return model?.display_name || `模型 #${id}`;
}

function AgentCard({
  agent,
  models,
  onView,
  onEdit,
  onSessions,
}: {
  agent: Agent;
  models: AgentModelOption[];
  onView: () => void;
  onEdit: () => void;
  onSessions: () => void;
}) {
  const rev = agent.published_revision ?? agent.prompt_version ?? 1;
  return (
    <Card className="agent-card" size="small">
      <div className="agent-card-head">
        <div className="agent-avatar"><Bot size={23} aria-hidden /></div>
        <div className="agent-card-title-group">
          <div className="agent-card-title" title={agent.name}>{agent.name}</div>
          <Space size={4}>
            <Tag>v{rev}</Tag>
            <EnabledStatus enabled={agent.enabled} />
          </Space>
        </div>
      </div>
      <p className="agent-card-description">{agent.description || "暂无描述"}</p>
      <div className="agent-card-meta">
        <Space size={6} wrap>
          <span>{modelLabel(agent.default_model_id, models)}</span>
          {agent.category && <Tag bordered={false}>{agent.category}</Tag>}
          {agent.tags?.slice(0, 2).map((tag) => <Tag key={tag} bordered={false}>#{tag}</Tag>)}
        </Space>
      </div>
      <div className="agent-card-actions">
        <Button type="link" icon={<MessageSquareText size={15} />} onClick={onSessions}>去对话</Button>
        <Space size={4}>
          <Button type="text" icon={<ArrowUpRight size={15} />} onClick={onView}>详情</Button>
          <Button type="text" icon={<Pencil size={15} />} onClick={onEdit}>编辑</Button>
        </Space>
      </div>
    </Card>
  );
}

export default function Agents() {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();
  const location = useLocation();
  const [searchParams, setSearchParams] = useSearchParams();
  const view = searchParams.get("view") === "table" ? "table" : "card";
  const requestedPage = Number(searchParams.get("page"));
  const page = Number.isSafeInteger(requestedPage) && requestedPage > 0 ? requestedPage : 1;
  const query = searchParams.get("q") ?? "";
  const [revision, setRevision] = useState(0);
  const [defaultAgent, setDefaultAgent] = useState<DefaultAgentSummary | null>(null);
  const [owned, setOwned] = useState<AgentPage>({ items: [], total: 0, page: 1, page_size: 20 });
  const [models, setModels] = useState<AgentModelOption[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [detail, setDetail] = useState<Agent | null>(null);
  const detailRequest = useRef(0);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [deleting, setDeleting] = useState(false);
  const [statusPending, setStatusPending] = useState(false);

  function updateDirectory(updates: Record<string, string>) {
    const next = new URLSearchParams(searchParams);
    for (const [key, value] of Object.entries(updates)) {
      if (value) next.set(key, value);
      else next.delete(key);
    }
    setSearchParams(next, { replace: true });
  }

  function openStudio(agentId?: number) {
    const path = agentId === undefined ? "/agents/new" : `/agents/${agentId}/studio`;
    navigate(path, { state: { agentDirectorySearch: location.search } });
  }

  function openSessions(agentId: number) {
    navigate(`/chat?mention=${agentId}`);
  }

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError("");
    listAgents(page)
      .then((mine) => {
        if (!active) return;
        if (page > 1 && !mine.items.length && mine.total <= (page - 1) * mine.page_size) {
          updateDirectory({ page: mine.total > mine.page_size ? String(Math.ceil(mine.total / mine.page_size)) : "" });
          return;
        }
        setOwned(mine);
      })
      .catch((failure) => {
        if (active) setError(failure instanceof Error ? failure.message : "Agent 列表加载失败");
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => { active = false; };
  }, [page, revision]);

  useEffect(() => {
    let active = true;
    listAgentModels().then((rows) => { if (active) setModels(rows); }).catch(() => undefined);
    getDefaultAgent().then((info) => { if (active) setDefaultAgent(info); }).catch(() => undefined);
    return () => { active = false; };
  }, [revision]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLocaleLowerCase();
    if (!needle) return owned.items;
    return owned.items.filter((agent) =>
      `${agent.name} ${agent.description || ""} ${agent.category || ""} ${(agent.tags ?? []).join(" ")}`.toLocaleLowerCase().includes(needle),
    );
  }, [owned.items, query]);

  function closeDetail() {
    detailRequest.current += 1;
    setDetail(null);
  }

  async function openDetail(agent: Agent) {
    const request = ++detailRequest.current;
    setDetail(agent);
    setDetailLoading(true);
    setDetailError("");
    try {
      const current = await getAgent(agent.id);
      if (request === detailRequest.current) setDetail(current);
    } catch (failure) {
      if (request !== detailRequest.current) return;
      setDetailError(failure instanceof Error ? failure.message : "详情加载失败");
      if (failure instanceof ApiError && failure.status === 404) refresh();
    } finally {
      if (request === detailRequest.current) setDetailLoading(false);
    }
  }

  function refresh() {
    setRevision((value) => value + 1);
  }

  async function removeAgent(agent: Agent) {
    const request = detailRequest.current;
    setDeleting(true);
    setDetailError("");
    try {
      await deleteAgent(agent.id, agent.version);
      if (request === detailRequest.current) closeDetail();
      message.success("Agent 已删除");
      refresh();
    } catch (failure) {
      if (request === detailRequest.current) setDetailError(failure instanceof Error ? failure.message : "删除失败");
    } finally {
      setDeleting(false);
    }
  }

  async function toggleStatus(agent: Agent) {
    const request = detailRequest.current;
    setStatusPending(true);
    try {
      const next = await updateAgent(agent.id, agent.version, { enabled: !agent.enabled });
      if (request === detailRequest.current) setDetail(next);
      message.success(next.enabled ? "Agent 已启用" : "Agent 已停用");
      refresh();
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "状态更新失败");
      if (request === detailRequest.current) void openDetail(agent);
    } finally {
      setStatusPending(false);
    }
  }

  const columns: ColumnsType<Agent> = [
    {
      title: "Agent",
      key: "name",
      render: (_, agent) => (
        <div className="agent-table-name">
          <Bot size={19} aria-hidden />
          <span title={agent.name}>{agent.name}</span>
          <Tag>v{agent.published_revision ?? agent.prompt_version ?? 1}</Tag>
        </div>
      ),
    },
    { title: "描述", dataIndex: "description", key: "description", responsive: ["md"], render: (value: string | null) => value || "暂无描述", ellipsis: true },
    {
      title: "分类 / 标签",
      key: "category",
      width: 160,
      responsive: ["lg"],
      render: (_, agent) => (
        <Space size={4} wrap>
          {agent.category && <Tag>{agent.category}</Tag>}
          {agent.tags?.slice(0, 2).map((tag) => <Tag key={tag} bordered={false}>#{tag}</Tag>)}
          {!agent.category && !agent.tags?.length && "—"}
        </Space>
      ),
    },
    { title: "状态", key: "status", width: 76, render: (_, agent) => <EnabledStatus enabled={agent.enabled} /> },
    { title: "默认模型", key: "model", responsive: ["md"], width: 160, render: (_, agent) => modelLabel(agent.default_model_id, models) },
    {
      title: "操作",
      key: "actions",
      width: 156,
      render: (_, agent) => (
        <div className="agent-table-actions">
          <Button type="link" size="small" onClick={() => openSessions(agent.id)}>去对话</Button>
          <Button type="link" size="small" onClick={() => void openDetail(agent)}>详情</Button>
          <Button type="link" size="small" onClick={() => openStudio(agent.id)}>编辑</Button>
        </div>
      ),
    },
  ];

  return (
    <div className="workspace agent-page">
      <PageHeader title="Agent" description="管理平台默认主控与专职子智能体，在对话中输入 @ 随时召唤协作。" actions={<Button type="primary" icon={<Plus size={17} />} onClick={() => openStudio()}>新建专职 Agent</Button>} />

      {defaultAgent && (
        <Card className="agent-default-banner" size="small" aria-label="平台默认主控智能体">
          <div className="agent-default-banner-row">
            <div className="agent-default-banner-info">
              <div className="agent-avatar"><Sparkles size={21} aria-hidden /></div>
              <div className="agent-default-banner-text">
                <div className="agent-default-banner-title">
                  <strong>{defaultAgent.name}</strong>
                  <span className="agent-default-badge">平台默认主控</span>
                </div>
                <p>{defaultAgent.description || "负责所有日常对话与多智能体任务编排。"}</p>
                <small>默认模型：{modelLabel(defaultAgent.default_model_id, models)}</small>
              </div>
            </div>
            <Space wrap>
              <Button icon={<MessageSquareText size={15} />} onClick={() => navigate("/chat")}>进入对话</Button>
              {defaultAgent.can_edit && (
                <Button type="primary" ghost icon={<Pencil size={15} />} onClick={() => openStudio(defaultAgent.id)}>
                  配置主控
                </Button>
              )}
            </Space>
          </div>
        </Card>
      )}

      <div className="agent-page-surface">
        <div className="agent-toolbar">
          <div className="agent-count">我的智能体 · 共 {owned.total} 个</div>
          <div className="agent-toolbar-actions">
            <Input
              className="agent-search"
              aria-label="搜索 Agent"
              prefix={<Search size={16} />}
              placeholder="筛选当前页"
              value={query}
              onChange={(event) => updateDirectory({ q: event.target.value, page: "" })}
              allowClear
            />
            <Segmented
              value={view}
              onChange={(value) => updateDirectory({ view: value === "table" ? value : "" })}
              options={[
                { value: "card", label: <span className="view-option"><LayoutGrid size={15} />卡片</span> },
                { value: "table", label: <span className="view-option"><ListIcon size={15} />表格</span> },
              ]}
            />
            <Tooltip title="刷新列表"><Button icon={<RefreshCw size={17} />} aria-label="刷新列表" onClick={refresh} /></Tooltip>
          </div>
        </div>

        <ResourceCollection
          className={view === "card" ? "agent-collection-cards" : "agent-table"}
          view={view === "card" ? "cards" : "table"}
          items={filtered}
          rowKey="id"
          columns={columns}
          tableLayout="fixed"
          scrollX={false}
          paginateLocally={false}
          loading={loading}
          error={error}
          onRetry={refresh}
          empty={<ResourceEmpty description={query ? "没有符合条件的 Agent" : "还没有 Agent"} />}
          serverPagination={
            !loading && !error
              ? {
                  current: page,
                  pageSize: owned.page_size,
                  total: owned.total,
                  onChange: (next) => updateDirectory({ page: next > 1 ? String(next) : "" }),
                }
              : undefined
          }
          renderCard={(agent) => (
            <AgentCard
              agent={agent}
              models={models}
              onView={() => void openDetail(agent)}
              onSessions={() => openSessions(agent.id)}
              onEdit={() => openStudio(agent.id)}
            />
          )}
        />
      </div>

      <Drawer
        title="Agent 详情"
        open={Boolean(detail)}
        onClose={closeDetail}
        width="min(100vw, var(--yp-detail-width))"
        extra={
          detail ? (
            <Space>
              <Button icon={<MessageSquareText size={16} />} onClick={() => openSessions(detail.id)}>去对话</Button>
              {!detailLoading && !detailError && (
                <>
                  <Button icon={<Pencil size={16} />} onClick={() => openStudio(detail.id)}>编辑</Button>
                  <Popconfirm
                    title={`删除 ${detail.name}？`}
                    description="删除后已有会话将无法继续使用该 Agent。"
                    okText="删除"
                    cancelText="取消"
                    onConfirm={() => void removeAgent(detail)}
                  >
                    <Button danger loading={deleting} icon={<Trash2 size={16} />} aria-label="删除 Agent" />
                  </Popconfirm>
                </>
              )}
            </Space>
          ) : undefined
        }
      >
        {detailError && <Alert type="error" showIcon message={detailError} className="drawer-alert" />}
        {detailLoading ? <Skeleton active /> : detail && !detailError && (
          <Descriptions
            column={1}
            size="small"
            bordered
            items={[
              { key: "name", label: "名称", children: detail.name },
              { key: "description", label: "描述", children: detail.description || "暂无描述" },
              {
                key: "meta",
                label: "版本与分类",
                children: (
                  <Space wrap>
                    <Tag color="green">线上 v{detail.published_revision ?? detail.prompt_version ?? 1}</Tag>
                    {detail.category && <Tag>{detail.category}</Tag>}
                    {detail.tags?.map((tag) => <Tag key={tag}>#{tag}</Tag>)}
                  </Space>
                ),
              },
              {
                key: "status",
                label: "状态",
                children: (
                  <Space>
                    <EnabledStatus enabled={detail.enabled} />
                    <Popconfirm
                      title={detail.enabled ? "停用此 Agent？" : "启用此 Agent？"}
                      okText={detail.enabled ? "确认停用" : "确认启用"}
                      cancelText="取消"
                      onConfirm={() => void toggleStatus(detail)}
                    >
                      <Button size="small" loading={statusPending}>{detail.enabled ? "停用" : "启用"}</Button>
                    </Popconfirm>
                  </Space>
                ),
              },
              { key: "model", label: "默认模型", children: modelLabel(detail.default_model_id, models) },
              ...(detail.summary_model_id ? [{ key: "summary_model", label: "摘要模型", children: modelLabel(detail.summary_model_id, models) }] : []),
              ...(detail.fallback_model_ids?.length
                ? [{ key: "fallback_models", label: "备选模型", children: detail.fallback_model_ids.map((id) => modelLabel(id, models)).join(" → ") }]
                : []),
              {
                key: "prompt",
                label: "系统指令",
                children: (
                  <>
                    <div className="detail-long-text">{detail.system_prompt || "未设置"}</div>
                    <PromptHistory
                      agentId={detail.id}
                      latest={detail.prompt_version ?? 1}
                      version={detail.version}
                      onRolledBack={(updated) => {
                        setDetail(updated);
                        refresh();
                      }}
                    />
                  </>
                ),
              },
              { key: "temperature", label: "生成温度", children: detail.temperature ?? "1" },
              { key: "output", label: "最大输出", children: detail.max_output_tokens == null ? "由供应商决定" : `${detail.max_output_tokens} Token` },
              { key: "thinking", label: "模型思考", children: detail.thinking_mode === "enabled" ? "启用思考" : detail.thinking_mode === "disabled" ? "关闭思考" : "跟随模型" },
              { key: "builtin_capabilities", label: "内置能力", children: detail.builtin_capabilities?.length ? detail.builtin_capabilities.join("、") : "未启用" },
              { key: "timeouts", label: "模型 / 工具超时", children: `${detail.model_timeout_seconds == null ? "跟随供应商" : `${detail.model_timeout_seconds} 秒`} / ${detail.tool_timeout_seconds} 秒` },
              { key: "budget", label: "每轮预算", children: `模型 ${detail.max_model_calls ?? "不限"} 次 · 工具 ${detail.max_tool_calls ?? "不限"} 次 · Token ${detail.max_total_tokens ?? "不限"}` },
              { key: "welcome", label: "欢迎语", children: detail.welcome_message || "未设置" },
            ]}
          />
        )}
      </Drawer>
    </div>
  );
}
