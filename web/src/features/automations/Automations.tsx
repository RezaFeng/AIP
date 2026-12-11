import { useCallback, useEffect, useRef, useState } from "react";
import {
  App as AntApp,
  Badge,
  Button,
  Dropdown,
  Empty,
  Input,
  Pagination,
  Space,
  Spin,
  Switch,
  Tabs,
  Tag,
  type MenuProps,
} from "antd";
import { CheckCheck, ChevronDown, Edit3, Inbox, MessageSquarePlus, Play, Plus, Search, Trash2 } from "lucide-react";
import { Link, useNavigate } from "react-router-dom";
import {
  deleteAutomation,
  getAutomationInboxSummary,
  listAutomationInbox,
  listAutomations,
  markAllAutomationInboxRead,
  pauseAutomation,
  resumeAutomation,
  triggerAutomationNow,
  type AutomationDispatchItem,
  type AutomationItem,
  type AutomationState,
} from "@/lib/api";
import { usePageLocation } from "@/layout/page-location";
import AutomationFormDrawer from "./AutomationFormDrawer";
import AutomationInboxList from "./AutomationInboxList";
import {
  AUTOMATION_STATE_META,
  formatAutomationTime,
  makeIdempotencyKey,
  PAUSE_REASON_LABELS,
} from "./automation-view";
import "@/styles/automations.css";

const STATE_PILLS: { key: "active" | "paused" | "completed" | "all"; label: string }[] = [
  { key: "active", label: "已开启" },
  { key: "paused", label: "已暂停" },
  { key: "completed", label: "已结束" },
  { key: "all", label: "全部" },
];

const INBOX_PILLS: { key: "all" | "unread" | "waiting_approval" | "failed"; label: string }[] = [
  { key: "all", label: "全部" },
  { key: "unread", label: "未读" },
  { key: "waiting_approval", label: "待审批" },
  { key: "failed", label: "失败/未命中" },
];

export default function Automations() {
  const { message, modal } = AntApp.useApp();
  const navigate = useNavigate();
  usePageLocation({ title: "自动化" });

  const [activeTab, setActiveTab] = useState<"rules" | "inbox">("rules");

  // Rules state
  const [stateFilter, setStateFilter] = useState<"active" | "paused" | "completed" | "all">("active");
  const [searchText, setSearchText] = useState("");
  const [debouncedSearch, setDebouncedSearch] = useState("");
  const [rulesPage, setRulesPage] = useState(1);
  const [rules, setRules] = useState<AutomationItem[]>([]);
  const [rulesTotal, setRulesTotal] = useState(0);
  const [loadingRules, setLoadingRules] = useState(false);

  // Inbox state
  const [inboxFilter, setInboxFilter] = useState<"all" | "unread" | "waiting_approval" | "failed">("all");
  const [inboxPage, setInboxPage] = useState(1);
  const [inboxItems, setInboxItems] = useState<AutomationDispatchItem[]>([]);
  const [inboxTotal, setInboxTotal] = useState(0);
  const [unreadCount, setUnreadCount] = useState(0);
  const [attentionCount, setAttentionCount] = useState(0);
  const [loadingInbox, setLoadingInbox] = useState(false);

  // Drawer state
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [editing, setEditing] = useState<AutomationItem | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);

  const rulesAbortRef = useRef<AbortController | null>(null);
  const inboxAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const timer = window.setTimeout(() => setDebouncedSearch(searchText), 250);
    return () => window.clearTimeout(timer);
  }, [searchText]);

  const loadInboxSummary = useCallback(async (signal?: AbortSignal) => {
    try {
      const summary = await getAutomationInboxSummary(signal);
      if (signal?.aborted) return;
      setUnreadCount(summary.unread_count);
      setAttentionCount(summary.attention_count);
    } catch {
      // Ignore transient summary badge errors
    }
  }, []);

  const loadRules = useCallback(async () => {
    rulesAbortRef.current?.abort();
    const controller = new AbortController();
    rulesAbortRef.current = controller;
    setLoadingRules(true);
    try {
      const res = await listAutomations(
        {
          state: stateFilter === "all" ? undefined : (stateFilter as AutomationState),
          q: debouncedSearch,
          page: rulesPage,
          page_size: 20,
        },
        controller.signal,
      );
      if (controller.signal.aborted) return;
      setRules(res.items);
      setRulesTotal(res.total);
    } catch (err) {
      if (!controller.signal.aborted) {
        message.error(err instanceof Error ? err.message : "加载自动化列表失败");
      }
    } finally {
      if (!controller.signal.aborted) setLoadingRules(false);
    }
  }, [stateFilter, debouncedSearch, rulesPage, message]);

  const loadInbox = useCallback(async () => {
    inboxAbortRef.current?.abort();
    const controller = new AbortController();
    inboxAbortRef.current = controller;
    setLoadingInbox(true);
    try {
      const res = await listAutomationInbox(
        {
          filter: inboxFilter,
          page: inboxPage,
          page_size: 20,
        },
        controller.signal,
      );
      if (controller.signal.aborted) return;
      setInboxItems(res.items);
      setInboxTotal(res.total);
      setUnreadCount(res.unread_count ?? 0);
      setAttentionCount(res.attention_count ?? 0);
    } catch (err) {
      if (!controller.signal.aborted) {
        message.error(err instanceof Error ? err.message : "加载运行收件箱失败");
      }
    } finally {
      if (!controller.signal.aborted) setLoadingInbox(false);
    }
  }, [inboxFilter, inboxPage, message]);

  useEffect(() => {
    void loadRules();
    return () => rulesAbortRef.current?.abort();
  }, [loadRules]);

  useEffect(() => {
    const controller = new AbortController();
    void loadInboxSummary(controller.signal);
    return () => controller.abort();
  }, [loadInboxSummary]);

  useEffect(() => {
    if (activeTab !== "inbox") return;
    void loadInbox();
    return () => inboxAbortRef.current?.abort();
  }, [activeTab, loadInbox]);

  const createMenuItems: MenuProps["items"] = [
    {
      key: "chat",
      icon: <MessageSquarePlus size={15} />,
      label: "在会话中创建",
      onClick: () => navigate("/chat?intent=create_automation"),
    },
    {
      key: "manual",
      icon: <Edit3 size={15} />,
      label: "手动创建",
      onClick: () => {
        setEditing(null);
        setDrawerOpen(true);
      },
    },
  ];

  async function handleToggle(item: AutomationItem, checked: boolean) {
    setBusyId(item.id);
    try {
      if (checked) {
        await resumeAutomation(item.id, item.version);
        message.success(`已启用「${item.name}」`);
      } else {
        await pauseAutomation(item.id, item.version);
        message.success(`已暂停「${item.name}」`);
      }
      await loadRules();
    } catch (err) {
      message.error(err instanceof Error ? err.message : "切换状态失败");
    } finally {
      setBusyId(null);
    }
  }

  async function handleTriggerNow(item: AutomationItem) {
    setBusyId(item.id);
    try {
      await triggerAutomationNow(item.id, makeIdempotencyKey());
      message.success(`已触发「${item.name}」立即运行，可在运行收件箱查看进度`);
      await Promise.all([loadRules(), activeTab === "inbox" ? loadInbox() : loadInboxSummary()]);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "立即运行失败");
    } finally {
      setBusyId(null);
    }
  }

  function handleDelete(item: AutomationItem) {
    modal.confirm({
      title: `删除自动化「${item.name}」？`,
      content: "删除后将停止后续调度并取消进行中的运行，已生成的历史会话不受影响。",
      okText: "确认删除",
      okButtonProps: { danger: true },
      cancelText: "取消",
      onOk: async () => {
        await deleteAutomation(item.id, item.version);
        message.success("已删除自动化");
        await loadRules();
      },
    });
  }

  async function handleMarkAllRead() {
    try {
      await markAllAutomationInboxRead();
      message.success("已全部标为已读");
      await Promise.all([loadInbox(), loadRules()]);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "操作失败");
    }
  }

  return (
    <div className="yp-auto-page">
      <div className="yp-auto-header">
        <div className="yp-auto-title-group">
          <h1 className="yp-auto-title">自动化</h1>
          <p className="yp-auto-subtitle">定时、间隔、一次性或通过 Webhook 自动运行智能体任务，也可在对话中一句话创建。</p>
        </div>
        <Dropdown menu={{ items: createMenuItems }} trigger={["click"]} placement="bottomRight">
          <Button type="primary" icon={<Plus size={16} />}>
            <Space size={4}>
              <span>新建</span>
              <ChevronDown size={14} />
            </Space>
          </Button>
        </Dropdown>
      </div>

      <Tabs
        activeKey={activeTab}
        onChange={(key) => setActiveTab(key as "rules" | "inbox")}
        items={[
          {
            key: "rules",
            label: "自动化规则",
            children: (
              <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
                <div className="yp-auto-toolbar">
                  <div className="yp-auto-pills" role="tablist" aria-label="按状态筛选">
                    {STATE_PILLS.map((pill) => (
                      <button
                        key={pill.key}
                        type="button"
                        className={`yp-auto-pill${stateFilter === pill.key ? " yp-auto-pill-active" : ""}`}
                        onClick={() => {
                          setStateFilter(pill.key);
                          setRulesPage(1);
                        }}
                      >
                        {pill.label}
                      </button>
                    ))}
                  </div>
                  <Input
                    allowClear
                    style={{ width: 260 }}
                    prefix={<Search size={14} />}
                    placeholder="搜索自动化名称或指令"
                    value={searchText}
                    onChange={(event) => {
                      setSearchText(event.target.value);
                      setRulesPage(1);
                    }}
                  />
                </div>

                {loadingRules ? (
                  <div style={{ padding: 48, textAlign: "center" }}>
                    <Spin />
                  </div>
                ) : rules.length === 0 ? (
                  <Empty
                    image={Empty.PRESENTED_IMAGE_SIMPLE}
                    description={stateFilter === "active" ? "没有已开启的自动化" : "暂无匹配的自动化规则"}
                  >
                    <Space>
                      <Button
                        type="primary"
                        onClick={() => {
                          setEditing(null);
                          setDrawerOpen(true);
                        }}
                      >
                        手动创建自动化
                      </Button>
                      <Button onClick={() => navigate("/chat?intent=create_automation")}>在会话中创建</Button>
                    </Space>
                  </Empty>
                ) : (
                  <div className="yp-auto-list">
                    {rules.map((item) => (
                      <div key={item.id} className="yp-auto-card">
                        <div className="yp-auto-card-head">
                          <div className="yp-auto-card-title-row">
                            <Link to={`/automations/${item.id}`} className="yp-auto-card-name">
                              {item.name}
                            </Link>
                            <Tag color={AUTOMATION_STATE_META[item.state].color}>
                              {AUTOMATION_STATE_META[item.state].label}
                            </Tag>
                            <Tag color="blue">{item.schedule_summary}</Tag>
                            {(item.waiting_approval_count ?? 0) > 0 && (
                              <Tag color="warning">待审批 {item.waiting_approval_count}</Tag>
                            )}
                            {item.pause_reason && item.state === "paused" && (
                              <Tag color="error">{PAUSE_REASON_LABELS[item.pause_reason] ?? item.pause_reason}</Tag>
                            )}
                          </div>

                          <Space size="small" wrap>
                            {item.state !== "completed" && (
                              <Switch
                                size="small"
                                checked={item.state === "active"}
                                loading={busyId === item.id}
                                aria-label={`切换 ${item.name} 启用状态`}
                                onChange={(checked) => void handleToggle(item, checked)}
                              />
                            )}
                            <Button
                              size="small"
                              icon={<Play size={13} />}
                              loading={busyId === item.id}
                              onClick={() => void handleTriggerNow(item)}
                            >
                              立即运行
                            </Button>
                            <Button
                              size="small"
                              onClick={() => {
                                setEditing(item);
                                setDrawerOpen(true);
                              }}
                            >
                              编辑
                            </Button>
                            <Button
                              size="small"
                              danger
                              type="text"
                              icon={<Trash2 size={14} />}
                              aria-label="删除"
                              onClick={() => handleDelete(item)}
                            />
                          </Space>
                        </div>

                        <p className="yp-auto-prompt-preview">{item.prompt}</p>

                        <div className="yp-auto-meta">
                          <span>Agent：{item.agent_name || "Y-Point 主控助手"}</span>
                          <span>会话：{item.session_mode === "fresh" ? "每次新建" : "专属复用"}</span>
                          {item.next_run_at && <span>下次运行：{formatAutomationTime(item.next_run_at)}</span>}
                          {item.last_triggered_at && <span>最近触发：{formatAutomationTime(item.last_triggered_at)}</span>}
                        </div>
                      </div>
                    ))}

                    {rulesTotal > 20 && (
                      <div style={{ display: "flex", justifyContent: "flex-end" }}>
                        <Pagination
                          size="small"
                          current={rulesPage}
                          pageSize={20}
                          total={rulesTotal}
                          showSizeChanger={false}
                          onChange={setRulesPage}
                        />
                      </div>
                    )}
                  </div>
                )}
              </div>
            ),
          },
          {
            key: "inbox",
            label: (
              <Space size={6}>
                <Inbox size={15} />
                <span>运行收件箱</span>
                {attentionCount > 0 && <Badge count={attentionCount} size="small" />}
              </Space>
            ),
            children: (
              <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
                <div className="yp-auto-toolbar">
                  <div className="yp-auto-pills">
                    {INBOX_PILLS.map((pill) => (
                      <button
                        key={pill.key}
                        type="button"
                        className={`yp-auto-pill${inboxFilter === pill.key ? " yp-auto-pill-active" : ""}`}
                        onClick={() => {
                          setInboxFilter(pill.key);
                          setInboxPage(1);
                        }}
                      >
                        {pill.label}
                      </button>
                    ))}
                  </div>
                  {unreadCount > 0 && (
                    <Button size="small" icon={<CheckCheck size={14} />} onClick={() => void handleMarkAllRead()}>
                      全部标为已读
                    </Button>
                  )}
                </div>

                <AutomationInboxList
                  items={inboxItems}
                  total={inboxTotal}
                  page={inboxPage}
                  pageSize={20}
                  loading={loadingInbox}
                  showAutomationLink
                  onPageChange={setInboxPage}
                  onRefresh={() => {
                    void loadInbox();
                    void loadRules();
                  }}
                />
              </div>
            ),
          },
        ]}
      />

      <AutomationFormDrawer
        open={drawerOpen}
        editing={editing}
        onClose={() => setDrawerOpen(false)}
        onSaved={() => {
          void loadRules();
          if (activeTab === "inbox") void loadInbox();
          else void loadInboxSummary();
        }}
      />
    </div>
  );
}
