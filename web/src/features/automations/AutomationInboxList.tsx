import { useEffect, useState } from "react";
import { Alert, App as AntApp, Button, Empty, Pagination, Space, Spin, Tag, Typography } from "antd";
import { Check, ExternalLink, History, MessageSquareText, ShieldAlert } from "lucide-react";
import { Link, useNavigate } from "react-router-dom";
import {
  getRunInterrupt,
  markAutomationDispatchRead,
  notifyAutomationInboxChanged,
  resolveRunInterrupt,
  type AutomationDispatchItem,
  type AutomationDispatchSource,
  type AutomationDispatchState,
  type InterruptActionDecision,
  type InterruptDecision,
  type RunInterrupt,
  type SessionApprovalScope,
} from "@/lib/api";
import ToolApprovalCard from "@/components/ToolApprovalCard";
import { formatAutomationTime } from "./automation-view";

const { Text } = Typography;

const DISPATCH_STATE_META: Record<AutomationDispatchState, { label: string; color: string }> = {
  dispatched: { label: "已排队", color: "processing" },
  running: { label: "运行中", color: "processing" },
  waiting_approval: { label: "待审批", color: "warning" },
  completed: { label: "已完成", color: "success" },
  failed: { label: "执行失败", color: "error" },
  skipped: { label: "已跳过", color: "default" },
  missed: { label: "已错过", color: "warning" },
  cancelled: { label: "已取消", color: "default" },
};

const SOURCE_LABELS: Record<AutomationDispatchSource, string> = {
  schedule: "定时触发",
  manual: "手动试跑",
  webhook: "Webhook",
};

const AUTOMATION_SCOPE_LABELS: Partial<Record<SessionApprovalScope, string>> = {
  tool: "永久授权此自动化免批该工具",
  all: "永久授权此自动化免批全部已选工具",
};

function InlineApprovalBox({
  runId,
  isSubagent = false,
  onResolved,
}: {
  runId: string;
  isSubagent?: boolean;
  onResolved: () => void;
}) {
  const { message } = AntApp.useApp();
  const [interrupt, setInterrupt] = useState<RunInterrupt | null>(null);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setLoadError(null);
    getRunInterrupt(runId, controller.signal)
      .then((item) => {
        if (!controller.signal.aborted && item.state === "pending" && item.kind === "tool_approval") {
          setInterrupt(item);
        } else if (!controller.signal.aborted) {
          setInterrupt(null);
        }
      })
      .catch((err) => {
        if (!controller.signal.aborted) {
          setLoadError(err instanceof Error ? err.message : "加载审批详情失败，请进入对话查看");
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [runId]);

  if (loading) {
    return (
      <div style={{ padding: "8px 0" }}>
        <Spin size="small" />
      </div>
    );
  }
  if (loadError) {
    return <Alert type="warning" showIcon message={loadError} />;
  }
  if (!interrupt) return null;

  async function handleSubmit(payload: {
    decision: InterruptDecision;
    decisions?: InterruptActionDecision[];
    scope?: SessionApprovalScope;
  }) {
    if (!interrupt) return;
    setBusy(true);
    try {
      await resolveRunInterrupt(runId, {
        interrupt_id: interrupt.id,
        kind: "tool_approval",
        ...payload,
      });
      message.success("已提交审批决定，后台运行将自动继续");
      setInterrupt(null);
      notifyAutomationInboxChanged();
      onResolved();
    } catch (err) {
      message.error(err instanceof Error ? err.message : "提交审批失败");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div>
      {isSubagent && (
        <Text type="secondary" style={{ display: "block", fontSize: 12, marginBottom: 6 }}>
          来自委派子代理的操作确认
        </Text>
      )}
      <ToolApprovalCard
        interrupt={interrupt}
        busy={busy}
        scopeLabelOverrides={AUTOMATION_SCOPE_LABELS}
        onSubmit={handleSubmit}
      />
    </div>
  );
}

export default function AutomationInboxList({
  items,
  total,
  page,
  pageSize,
  loading,
  showAutomationLink = true,
  onPageChange,
  onRefresh,
}: {
  items: AutomationDispatchItem[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  showAutomationLink?: boolean;
  onPageChange: (nextPage: number) => void;
  onRefresh: () => void;
}) {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();

  async function handleMarkRead(item: AutomationDispatchItem) {
    try {
      await markAutomationDispatchRead(item.id);
      onRefresh();
    } catch (err) {
      message.error(err instanceof Error ? err.message : "标记已读失败");
    }
  }

  async function handleOpenSession(item: AutomationDispatchItem) {
    if (!item.session_id) return;
    if (!item.is_read) {
      await markAutomationDispatchRead(item.id).catch(() => undefined);
    }
    navigate(`/chat/${encodeURIComponent(item.session_id)}`);
  }

  async function handleOpenReplay(item: AutomationDispatchItem) {
    if (!item.run_id) return;
    if (!item.is_read) {
      await markAutomationDispatchRead(item.id).catch(() => undefined);
    }
    navigate(`/observability/runs/${encodeURIComponent(item.run_id)}`);
  }

  if (!loading && items.length === 0) {
    return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无触发记录" />;
  }

  return (
    <div className="yp-auto-list">
      {items.map((item) => {
        const meta = DISPATCH_STATE_META[item.dispatch_state] ?? { label: item.dispatch_state, color: "default" };
        return (
          <div key={item.id} className={`yp-auto-card${!item.is_read ? " yp-auto-card-unread" : ""}`}>
            <div className="yp-auto-card-head">
              <div className="yp-auto-card-title-row">
                {!item.is_read && <span className="yp-auto-unread-dot" aria-label="未读" />}
                {showAutomationLink ? (
                  <Link to={`/automations/${item.automation_id}`} className="yp-auto-card-name">
                    {item.automation_name}
                  </Link>
                ) : (
                  <span className="yp-auto-card-name">{SOURCE_LABELS[item.trigger_source]}</span>
                )}
                <Tag color={meta.color}>{meta.label}</Tag>
                <Tag>{SOURCE_LABELS[item.trigger_source]}</Tag>
              </div>
              <Space size="small" wrap>
                {!item.is_read && (
                  <Button size="small" icon={<Check size={14} />} onClick={() => void handleMarkRead(item)}>
                    标为已读
                  </Button>
                )}
                {item.run_id && (
                  <Button
                    size="small"
                    icon={<History size={14} />}
                    onClick={() => void handleOpenReplay(item)}
                  >
                    回放轨迹
                  </Button>
                )}
                {item.session_id && (
                  <Button
                    size="small"
                    type="primary"
                    ghost
                    icon={<MessageSquareText size={14} />}
                    onClick={() => void handleOpenSession(item)}
                  >
                    进入对话追问
                  </Button>
                )}
                {showAutomationLink && (
                  <Button
                    size="small"
                    type="text"
                    icon={<ExternalLink size={14} />}
                    onClick={() => navigate(`/automations/${item.automation_id}`)}
                  >
                    规则详情
                  </Button>
                )}
              </Space>
            </div>

            <div className="yp-auto-meta">
              <span>触发时间：{formatAutomationTime(item.triggered_at)}</span>
              {item.finished_at && <span>结束时间：{formatAutomationTime(item.finished_at)}</span>}
              {item.reason_code && <span>原因：{item.reason_code}</span>}
            </div>

            {item.result_summary && <p className="yp-auto-prompt-preview">{item.result_summary}</p>}
            {item.error_message && (
              <Text type="danger" style={{ fontSize: 13 }}>
                <ShieldAlert size={13} style={{ verticalAlign: "-2px", marginRight: 4 }} />
                {item.error_message}
              </Text>
            )}

            {item.dispatch_state === "waiting_approval" &&
              item.pending_interrupt_kind === "tool_approval" &&
              item.pending_interrupt_run_id && (
                <InlineApprovalBox
                  runId={item.pending_interrupt_run_id}
                  isSubagent={item.pending_interrupt_run_id !== item.run_id}
                  onResolved={onRefresh}
                />
              )}
            {item.dispatch_state === "waiting_approval" && item.pending_interrupt_kind === "user_question" && (
              <Alert
                type="info"
                showIcon
                message="该自动化运行正在等待您回答问题，请点击上方「进入对话追问」完成回复。"
              />
            )}
          </div>
        );
      })}

      {total > pageSize && (
        <div style={{ display: "flex", justifyContent: "flex-end", marginTop: 8 }}>
          <Pagination
            size="small"
            current={page}
            pageSize={pageSize}
            total={total}
            showSizeChanger={false}
            onChange={onPageChange}
          />
        </div>
      )}
    </div>
  );
}
