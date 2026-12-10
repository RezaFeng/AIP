import { useEffect, useMemo, useRef, useState } from "react";
import {
  App as AntApp,
  Alert,
  Button,
  Card,
  Descriptions,
  Divider,
  Drawer,
  Empty,
  Input,
  List,
  Popconfirm,
  Segmented,
  Select,
  Skeleton,
  Space,
  Tabs,
  Tag,
  Tooltip,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ArrowUpRight,
  Bot,
  CopyPlus,
  Globe,
  LayoutGrid,
  List as ListIcon,
  Lock,
  MessageSquareText,
  Pencil,
  Plus,
  RefreshCw,
  Search,
  Sparkles,
  Trash2,
  UserPlus,
  UserRoundX,
} from "lucide-react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import {
  ApiError,
  deleteAgent,
  forkAgent,
  getAgent,
  getCatalogAgent,
  getDefaultAgent,
  getSharedAgent,
  listAgentGrants,
  listAgentModels,
  listAgents,
  listCatalogAgents,
  listSharedAgents,
  revokeAgentGrant,
  searchShareTargets,
  updateAgent,
  upsertAgentGrant,
  type Agent,
  type AgentGrant,
  type AgentGrantPermission,
  type AgentGrantSubjectType,
  type AgentModelOption,
  type AgentPage,
  type AgentShare,
  type DefaultAgentSummary,
  type SharedAgent,
  type SharedAgentPage,
} from "@/lib/api";
import { EnabledStatus, PageHeader, ResourceCollection, ResourceEmpty } from "@/components/ResourcePage";
import PromptHistory from "./PromptHistory";
import "@/styles/agents.css";

type DirectoryAgent = Agent | SharedAgent;
type Tab = "my" | "shared" | "catalog";
type Detail = { kind: Tab; agent: DirectoryAgent };

function isOwned(agent: DirectoryAgent): agent is Agent {
  return "default_model_id" in agent;
}

function modelLabel(id: number | null, models: AgentModelOption[]): string {
  if (id == null) return "跟随平台默认模型";
  const model = models.find((item) => item.id === id);
  return model?.display_name || `模型 #${id}`;
}

function permissionMeta(permission: AgentGrantPermission): { label: string; color: string } {
  if (permission === "edit") return { label: "协作编辑", color: "purple" };
  if (permission === "fork") return { label: "允许复刻", color: "blue" };
  return { label: "仅使用", color: "default" };
}

function VisibilityTag({ visibility }: { visibility?: "private" | "public" }) {
  if (visibility === "public") {
    return <Tag icon={<Globe size={12} style={{ marginRight: 4, verticalAlign: -1 }} />} color="blue">公开</Tag>;
  }
  return <Tag icon={<Lock size={12} style={{ marginRight: 4, verticalAlign: -1 }} />}>私有</Tag>;
}

function AgentCard({
  agent,
  models,
  forking,
  onView,
  onEdit,
  onFork,
  onSessions,
}: {
  agent: DirectoryAgent;
  models: AgentModelOption[];
  forking?: boolean;
  onView: () => void;
  onEdit?: () => void;
  onFork?: () => void;
  onSessions: () => void;
}) {
  const rev = agent.published_revision ?? (isOwned(agent) ? agent.prompt_version : undefined) ?? 1;
  return (
    <Card className="agent-card" size="small">
      <div className="agent-card-head">
        <div className="agent-avatar"><Bot size={23} aria-hidden /></div>
        <div className="agent-card-title-group">
          <div className="agent-card-title" title={agent.name}>{agent.name}</div>
          <Space size={4}>
            <Tag>v{rev}</Tag>
            <VisibilityTag visibility={agent.visibility} />
            <EnabledStatus enabled={agent.enabled} />
          </Space>
        </div>
      </div>
      <p className="agent-card-description">{agent.description || "暂无描述"}</p>
      <div className="agent-card-meta">
        <Space size={6} wrap>
          <span>{isOwned(agent) ? modelLabel(agent.default_model_id, models) : `所有者 #${agent.owner_id}`}</span>
          {agent.category && <Tag bordered={false}>{agent.category}</Tag>}
          {agent.tags?.slice(0, 2).map((tag) => <Tag key={tag} bordered={false}>#{tag}</Tag>)}
        </Space>
      </div>
      <div className="agent-card-actions">
        <Button type="link" icon={<MessageSquareText size={15} />} onClick={onSessions}>去对话</Button>
        <Space size={4}>
          <Button type="text" icon={<ArrowUpRight size={15} />} onClick={onView}>详情</Button>
          {onFork && (
            <Button type="text" icon={<CopyPlus size={15} />} loading={forking} onClick={onFork}>复刻</Button>
          )}
          {onEdit && <Button type="text" icon={<Pencil size={15} />} onClick={onEdit}>编辑</Button>}
        </Space>
      </div>
    </Card>
  );
}

function AgentGrants({ agentId }: { agentId: number }) {
  const { message } = AntApp.useApp();
  const [grants, setGrants] = useState<AgentGrant[]>([]);
  const [targets, setTargets] = useState<AgentShare[]>([]);
  const [subjectType, setSubjectType] = useState<AgentGrantSubjectType>("user");
  const [query, setQuery] = useState("");
  const [selectedSubjectId, setSelectedSubjectId] = useState<string>();
  const [permission, setPermission] = useState<AgentGrantPermission>("use");
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError("");
    listAgentGrants(agentId)
      .then((items) => { if (active) setGrants(items); })
      .catch((failure) => { if (active) setError(failure instanceof Error ? failure.message : "授权列表加载失败"); })
      .finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [agentId]);

  useEffect(() => {
    if (subjectType !== "user" || query.trim().length < 2) {
      setTargets([]);
      return;
    }
    let active = true;
    const timer = window.setTimeout(() => {
      searchShareTargets(query.trim())
        .then((items) => { if (active) setTargets(items); })
        .catch((failure) => { if (active) setError(failure instanceof Error ? failure.message : "用户搜索失败"); });
    }, 250);
    return () => { active = false; window.clearTimeout(timer); };
  }, [query, subjectType]);

  async function saveGrant() {
    if (!selectedSubjectId) return;
    setBusy(true);
    setError("");
    try {
      const saved = await upsertAgentGrant(agentId, {
        subject_type: subjectType,
        subject_id: selectedSubjectId,
        permission,
      });
      setGrants((current) => {
        const exists = current.some((item) => item.id === saved.id);
        return exists ? current.map((item) => (item.id === saved.id ? saved : item)) : [...current, saved];
      });
      setSelectedSubjectId(undefined);
      setQuery("");
      message.success("授权已更新");
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "授权失败");
    } finally {
      setBusy(false);
    }
  }

  async function revoke(grantId: number) {
    setBusy(true);
    setError("");
    try {
      await revokeAgentGrant(agentId, grantId);
      setGrants((current) => current.filter((item) => item.id !== grantId));
      message.success("授权已撤销");
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "撤销失败");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="agent-shares">
      <Divider orientation="left">企业级 RBAC 授权</Divider>
      {error && <Alert className="drawer-alert" type="error" showIcon message={error} />}
      <Space direction="vertical" style={{ width: "100%", marginBottom: 12 }} size="small">
        <div className="agent-share-form">
          <Select<AgentGrantSubjectType>
            aria-label="授权主体类型"
            value={subjectType}
            style={{ width: 96, flex: "none" }}
            onChange={(next) => {
              setSubjectType(next);
              setSelectedSubjectId(undefined);
              setQuery("");
            }}
            options={[
              { value: "user", label: "用户" },
              { value: "role", label: "角色" },
            ]}
          />
          {subjectType === "user" ? (
            <Select
              aria-label="搜索用户名"
              showSearch
              filterOption={false}
              value={selectedSubjectId}
              searchValue={query}
              onSearch={setQuery}
              onChange={setSelectedSubjectId}
              placeholder="输入至少 2 个字符搜索用户"
              options={targets.map((item) => ({ value: String(item.user_id), label: `${item.username} (#${item.user_id})` }))}
              notFoundContent={query.length < 2 ? "输入至少 2 个字符" : "没有可选用户"}
            />
          ) : (
            <Select
              aria-label="选择角色"
              value={selectedSubjectId}
              onChange={setSelectedSubjectId}
              placeholder="选择企业角色"
              options={[
                { value: "user", label: "普通用户 (user)" },
                { value: "admin", label: "管理员 (admin)" },
              ]}
            />
          )}
        </div>
        <div className="agent-share-form">
          <Select<AgentGrantPermission>
            aria-label="权限级别"
            value={permission}
            onChange={setPermission}
            options={[
              { value: "use", label: "仅使用 (use)" },
              { value: "fork", label: "允许复刻 (fork)" },
              { value: "edit", label: "协作编辑 (edit)" },
            ]}
          />
          <Button
            type="primary"
            icon={<UserPlus size={16} />}
            loading={busy}
            disabled={!selectedSubjectId}
            onClick={() => void saveGrant()}
          >
            授予 / 更新
          </Button>
        </div>
      </Space>

      {loading ? (
        <Skeleton active paragraph={{ rows: 2 }} />
      ) : grants.length ? (
        <List
          dataSource={grants}
          renderItem={(grant) => {
            const perm = permissionMeta(grant.permission);
            return (
              <List.Item
                actions={[
                  <Popconfirm
                    key="revoke"
                    title={`撤销 ${grant.subject_label} 的授权？`}
                    description="该主体将立即失去对应权限，正在运行的任务会请求取消。"
                    okText="撤销"
                    cancelText="取消"
                    onConfirm={() => void revoke(grant.id)}
                  >
                    <Button
                      type="text"
                      danger
                      icon={<UserRoundX size={16} />}
                      aria-label={`撤销授权 ${grant.subject_label}`}
                      disabled={busy}
                    />
                  </Popconfirm>,
                ]}
              >
                <List.Item.Meta
                  title={
                    <Space size={6} wrap>
                      <span>{grant.subject_label}</span>
                      <Tag>{grant.subject_type === "role" ? "角色" : "用户"}</Tag>
                      <Tag color={perm.color}>{perm.label}</Tag>
                    </Space>
                  }
                  description={grant.subject_type === "role" ? `角色标识：${grant.subject_id}` : `用户 #${grant.subject_id}`}
                />
              </List.Item>
            );
          }}
        />
      ) : (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="尚未配置定向授权" />
      )}
    </div>
  );
}

export default function Agents() {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();
  const location = useLocation();
  const [searchParams, setSearchParams] = useSearchParams();
  const rawTab = searchParams.get("tab");
  const tab: Tab = rawTab === "shared" ? "shared" : rawTab === "catalog" ? "catalog" : "my";
  const view = searchParams.get("view") === "table" ? "table" : "card";
  const requestedPage = Number(searchParams.get("page"));
  const page = Number.isSafeInteger(requestedPage) && requestedPage > 0 ? requestedPage : 1;
  const query = searchParams.get("q") ?? "";
  const category = searchParams.get("category") ?? "";
  const [revision, setRevision] = useState(0);
  const [defaultAgent, setDefaultAgent] = useState<DefaultAgentSummary | null>(null);
  const [owned, setOwned] = useState<AgentPage>({ items: [], total: 0, page: 1, page_size: 20 });
  const [shared, setShared] = useState<SharedAgent[]>([]);
  const [catalog, setCatalog] = useState<SharedAgentPage>({ items: [], total: 0, page: 1, page_size: 20 });
  const [models, setModels] = useState<AgentModelOption[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [detail, setDetail] = useState<Detail | null>(null);
  const detailRequest = useRef(0);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [deleting, setDeleting] = useState(false);
  const [statusPending, setStatusPending] = useState(false);
  const [forkingId, setForkingId] = useState<number | null>(null);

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
    const catalogPromise = listCatalogAgents({
      category: tab === "catalog" ? category : undefined,
      query: tab === "catalog" ? query : undefined,
      page: tab === "catalog" ? page : 1,
      page_size: 20,
    });
    Promise.all([listAgents(tab === "my" ? page : 1), listSharedAgents(), catalogPromise])
      .then(([mine, given, pub]) => {
        if (!active) return;
        if (tab === "my" && page > 1 && !mine.items.length && mine.total <= (page - 1) * mine.page_size) {
          updateDirectory({ page: mine.total > mine.page_size ? String(Math.ceil(mine.total / mine.page_size)) : "" });
          return;
        }
        setOwned(mine);
        setShared(given);
        setCatalog(pub);
      })
      .catch((failure) => {
        if (active) setError(failure instanceof Error ? failure.message : "Agent 列表加载失败");
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => { active = false; };
  }, [page, revision, tab, category, tab === "catalog" ? query : ""]);

  useEffect(() => {
    let active = true;
    listAgentModels().then(rows => { if (active) setModels(rows); }).catch(() => undefined);
    getDefaultAgent().then(info => { if (active) setDefaultAgent(info); }).catch(() => undefined);
    return () => { active = false; };
  }, [revision]);

  const items: DirectoryAgent[] = tab === "my" ? owned.items : tab === "shared" ? shared : catalog.items;
  const filtered = useMemo(() => {
    if (tab === "catalog") return items;
    const needle = query.trim().toLocaleLowerCase();
    if (!needle) return items;
    return items.filter((agent) => `${agent.name} ${agent.description || ""} ${agent.category || ""} ${(agent.tags ?? []).join(" ")}`.toLocaleLowerCase().includes(needle));
  }, [items, query, tab]);

  function closeDetail() {
    detailRequest.current += 1;
    setDetail(null);
  }

  async function openDetail(agent: DirectoryAgent) {
    const request = ++detailRequest.current;
    const kind: Tab = tab === "catalog" ? "catalog" : isOwned(agent) ? "my" : "shared";
    setDetail({ kind, agent });
    setDetailLoading(true);
    setDetailError("");
    try {
      const current =
        kind === "my"
          ? await getAgent(agent.id)
          : kind === "catalog"
            ? await getCatalogAgent(agent.id)
            : await getSharedAgent(agent.id);
      if (request === detailRequest.current) setDetail({ kind, agent: current });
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

  async function handleFork(agent: DirectoryAgent) {
    setForkingId(agent.id);
    try {
      const forked = await forkAgent(agent.id);
      message.success(`已复刻为「${forked.name}」`);
      closeDetail();
      refresh();
      updateDirectory({ tab: "", q: "", category: "", page: "" });
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "复刻失败");
    } finally {
      setForkingId(null);
    }
  }

  async function removeAgent(agent: Agent) {
    const request = detailRequest.current;
    setDeleting(true);
    setDetailError("");
    try {
      await deleteAgent(agent.id);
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
      if (request === detailRequest.current) setDetail({ kind: "my", agent: next });
      message.success(next.enabled ? "Agent 已启用" : "Agent 已停用");
      refresh();
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "状态更新失败");
      if (request === detailRequest.current) void openDetail(agent);
    } finally {
      setStatusPending(false);
    }
  }

  function canEditAgent(agent: DirectoryAgent): boolean {
    if (isOwned(agent)) return true;
    return Boolean(agent.can_edit);
  }

  function canForkAgent(agent: DirectoryAgent): boolean {
    if (isOwned(agent)) return false;
    return Boolean(agent.can_fork);
  }

  const columns: ColumnsType<DirectoryAgent> = [
    {
      title: "Agent",
      key: "name",
      render: (_, agent) => (
        <div className="agent-table-name">
          <Bot size={19} aria-hidden />
          <span title={agent.name}>{agent.name}</span>
          <Tag>v{agent.published_revision ?? (isOwned(agent) ? agent.prompt_version : undefined) ?? 1}</Tag>
        </div>
      ),
    },
    { title: "描述", dataIndex: "description", key: "description", responsive: ["md"], render: (value: string | null) => value || "暂无描述", ellipsis: true },
    { title: "可见性", key: "visibility", width: 84, responsive: ["md"], render: (_, agent) => <VisibilityTag visibility={agent.visibility} /> },
    { title: "状态", key: "status", width: 76, render: (_, agent) => <EnabledStatus enabled={agent.enabled} /> },
    { title: tab === "my" ? "默认模型" : "分类 / 所有者", key: "owner", responsive: ["md"], width: 160, render: (_, agent) => isOwned(agent) ? modelLabel(agent.default_model_id, models) : (agent.category || `用户 #${agent.owner_id}`) },
    {
      title: "操作",
      key: "actions",
      width: 176,
      render: (_, agent) => (
        <div className="agent-table-actions">
          <Button type="link" size="small" onClick={() => openSessions(agent.id)}>去对话</Button>
          <Button type="link" size="small" onClick={() => void openDetail(agent)}>详情</Button>
          {canForkAgent(agent) && (
            <Button type="link" size="small" loading={forkingId === agent.id} onClick={() => void handleFork(agent)}>复刻</Button>
          )}
          {canEditAgent(agent) && <Button type="link" size="small" onClick={() => openStudio(agent.id)}>编辑</Button>}
        </div>
      ),
    },
  ];

  const totalCount = tab === "my" ? owned.total : tab === "shared" ? shared.length : catalog.total;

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
        <Tabs
          className="agent-tabs"
          activeKey={tab}
          onChange={(key) => updateDirectory({ tab: key === "my" ? "" : key, q: "", category: "", page: "" })}
          items={[
            { key: "my", label: `我的智能体 (${owned.total})` },
            { key: "shared", label: `共享给我 (${shared.length})` },
            { key: "catalog", label: `企业广场 (${catalog.total})` },
          ]}
        />
        <div className="agent-toolbar">
          <div className="agent-count">共 {totalCount} 个</div>
          <div className="agent-toolbar-actions">
            {tab === "catalog" && (
              <Input
                aria-label="按分类筛选"
                placeholder="分类筛选（如：研发）"
                value={category}
                onChange={(event) => updateDirectory({ category: event.target.value, page: "" })}
                style={{ width: 160 }}
                allowClear
              />
            )}
            <Input
              className="agent-search"
              aria-label="搜索 Agent"
              prefix={<Search size={16} />}
              placeholder={tab === "catalog" ? "搜索企业广场名称或描述" : tab === "my" ? "筛选当前页" : "搜索共享 Agent"}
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
          empty={
            <ResourceEmpty
              description={
                query || category
                  ? "没有符合条件的 Agent"
                  : tab === "my"
                    ? "还没有 Agent"
                    : tab === "shared"
                      ? "还没有共享给你的 Agent"
                      : "企业广场暂无公开的 Agent"
              }
            />
          }
          serverPagination={
            !loading && !error && (tab === "my" || tab === "catalog")
              ? {
                  current: page,
                  pageSize: tab === "my" ? owned.page_size : catalog.page_size,
                  total: tab === "my" ? owned.total : catalog.total,
                  onChange: (next) => updateDirectory({ page: next > 1 ? String(next) : "" }),
                }
              : undefined
          }
          renderCard={(agent) => (
            <AgentCard
              agent={agent}
              models={models}
              forking={forkingId === agent.id}
              onView={() => void openDetail(agent)}
              onSessions={() => openSessions(agent.id)}
              onFork={canForkAgent(agent) ? () => void handleFork(agent) : undefined}
              onEdit={canEditAgent(agent) ? () => openStudio(agent.id) : undefined}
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
              <Button icon={<MessageSquareText size={16} />} onClick={() => openSessions(detail.agent.id)}>去对话</Button>
              {!detailLoading && !detailError && canForkAgent(detail.agent) && (
                <Button
                  icon={<CopyPlus size={16} />}
                  loading={forkingId === detail.agent.id}
                  onClick={() => void handleFork(detail.agent)}
                >
                  复刻
                </Button>
              )}
              {!detailLoading && !detailError && canEditAgent(detail.agent) && (
                <Button icon={<Pencil size={16} />} onClick={() => openStudio(detail.agent.id)}>编辑</Button>
              )}
              {detail.kind === "my" && isOwned(detail.agent) && !detailLoading && !detailError && (
                <Popconfirm
                  title={`删除 ${detail.agent.name}？`}
                  description="定向授权会撤销，已有会话无法继续使用。"
                  okText="删除"
                  cancelText="取消"
                  onConfirm={() => void removeAgent(detail.agent as Agent)}
                >
                  <Button danger loading={deleting} icon={<Trash2 size={16} />} aria-label="删除 Agent" />
                </Popconfirm>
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
              { key: "name", label: "名称", children: detail.agent.name },
              { key: "description", label: "描述", children: detail.agent.description || "暂无描述" },
              {
                key: "meta",
                label: "可见性与版本",
                children: (
                  <Space wrap>
                    <VisibilityTag visibility={detail.agent.visibility} />
                    <Tag color="green">线上 v{detail.agent.published_revision ?? (isOwned(detail.agent) ? detail.agent.prompt_version : undefined) ?? 1}</Tag>
                    {detail.agent.category && <Tag>{detail.agent.category}</Tag>}
                    {detail.agent.tags?.map((tag) => <Tag key={tag}>#{tag}</Tag>)}
                  </Space>
                ),
              },
              {
                key: "status",
                label: "状态",
                children: (
                  <Space>
                    <EnabledStatus enabled={detail.agent.enabled} />
                    {isOwned(detail.agent) && (
                      <Popconfirm
                        title={detail.agent.enabled ? "停用此 Agent？" : "启用此 Agent？"}
                        okText={detail.agent.enabled ? "确认停用" : "确认启用"}
                        cancelText="取消"
                        onConfirm={() => isOwned(detail.agent) && toggleStatus(detail.agent)}
                      >
                        <Button size="small" loading={statusPending}>{detail.agent.enabled ? "停用" : "启用"}</Button>
                      </Popconfirm>
                    )}
                  </Space>
                ),
              },
              ...(isOwned(detail.agent)
                ? [
                    { key: "model", label: "默认模型", children: modelLabel(detail.agent.default_model_id, models) },
                    ...(detail.agent.summary_model_id ? [{ key: "summary_model", label: "摘要模型", children: modelLabel(detail.agent.summary_model_id, models) }] : []),
                    ...(detail.agent.fallback_model_ids?.length
                      ? [{ key: "fallback_models", label: "备选模型", children: detail.agent.fallback_model_ids.map((id) => modelLabel(id, models)).join(" → ") }]
                      : []),
                    {
                      key: "prompt",
                      label: "系统指令",
                      children: (
                        <>
                          <div className="detail-long-text">{detail.agent.system_prompt || "未设置"}</div>
                          <PromptHistory
                            agentId={detail.agent.id}
                            latest={detail.agent.prompt_version ?? 1}
                            version={detail.agent.version}
                            onRolledBack={(updated) => {
                              setDetail({ kind: "my", agent: updated });
                              refresh();
                            }}
                          />
                        </>
                      ),
                    },
                    { key: "temperature", label: "生成温度", children: detail.agent.temperature ?? "1" },
                    { key: "output", label: "最大输出", children: detail.agent.max_output_tokens == null ? "由供应商决定" : `${detail.agent.max_output_tokens} Token` },
                    { key: "thinking", label: "模型思考", children: detail.agent.thinking_mode === "enabled" ? "启用思考" : detail.agent.thinking_mode === "disabled" ? "关闭思考" : "跟随模型" },
                    { key: "builtin_capabilities", label: "内置能力", children: detail.agent.builtin_capabilities?.length ? detail.agent.builtin_capabilities.join("、") : "未启用" },
                    { key: "timeouts", label: "模型 / 工具超时", children: `${detail.agent.model_timeout_seconds == null ? "跟随供应商" : `${detail.agent.model_timeout_seconds} 秒`} / ${detail.agent.tool_timeout_seconds} 秒` },
                    { key: "budget", label: "每轮预算", children: `模型 ${detail.agent.max_model_calls ?? "不限"} 次 · 工具 ${detail.agent.max_tool_calls ?? "不限"} 次 · Token ${detail.agent.max_total_tokens ?? "不限"}` },
                  ]
                : [{ key: "owner", label: "所有者", children: `用户 #${detail.agent.owner_id}` }]),
              { key: "welcome", label: "欢迎语", children: detail.agent.welcome_message || "未设置" },
            ]}
          />
        )}
        {detail?.kind === "my" && !detailLoading && !detailError && <AgentGrants key={`grants:${detail.agent.id}`} agentId={detail.agent.id} />}
      </Drawer>
    </div>
  );
}
