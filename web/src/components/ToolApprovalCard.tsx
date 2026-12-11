import { useEffect, useState } from "react";
import { Alert, Button, Radio, Space } from "antd";
import type {
  InterruptActionDecision,
  InterruptDecision,
  RunInterrupt,
  SessionApprovalScope,
} from "@/lib/api";
import { serverTime } from "@/lib/chat-format";

const formatDeadline = (value: string) => {
  const ts = serverTime(value);
  return Number.isFinite(ts) ? new Date(ts).toLocaleString("zh-CN") : value;
};

const scopeLabels: Record<SessionApprovalScope, string> = {
  once: "仅本次",
  tool: "本会话免批该工具",
  all: "本会话免批全部 MCP 工具",
};

export default function ToolApprovalCard({
  interrupt,
  busy,
  scopeLabelOverrides,
  onSubmit,
}: {
  interrupt: RunInterrupt;
  busy: boolean;
  scopeLabelOverrides?: Partial<Record<SessionApprovalScope, string>>;
  onSubmit: (payload: {
    decision: InterruptDecision;
    decisions?: InterruptActionDecision[];
    scope?: SessionApprovalScope;
  }) => Promise<void>;
}) {
  const actions = interrupt.payload.actions ?? [];
  const [itemDecisions, setItemDecisions] = useState<Record<string, "approve" | "reject">>(() =>
    Object.fromEntries(actions.filter(item => item.action_id).map(item => [item.action_id!, "approve"])),
  );

  useEffect(() => {
    setItemDecisions(Object.fromEntries(actions.filter(item => item.action_id).map(item => [item.action_id!, "approve"])));
  }, [interrupt.id]);

  const allowedScopes = interrupt.allowed_scopes.length ? interrupt.allowed_scopes : (["once"] as SessionApprovalScope[]);
  const hasMultipleActions = actions.length > 1 && actions.every(item => Boolean(item.action_id));

  if (interrupt.state !== "pending") {
    return (
      <div className="run-interrupt">
        <p className="run-interrupt-expiry">
          {interrupt.state === "resolved" ? "已确认，等待继续执行" : interrupt.state === "expired" ? "确认请求已过期" : "已取消"}
        </p>
      </div>
    );
  }

  return (
    <div className="run-interrupt">
      <p className="run-question-title">待确认操作</p>
      <ol className="run-interrupt-actions">
        {actions.map((action, index) => (
          <li key={action.action_id ?? `${action.name}-${index}`}>
            <strong>{action.name}</strong>
            {action.resource_name && <span>目标文件：{action.resource_name}</span>}
            {action.preview && (
              <span>
                {Object.entries(action.preview)
                  .map(([key, value]) => `${key}: ${value}`)
                  .join(" · ")}
              </span>
            )}
            <details>
              <summary>参数摘要</summary>
              <code>{action.arguments_hash}</code>
            </details>
            {hasMultipleActions && action.action_id && (
              <Radio.Group
                size="small"
                disabled={busy}
                value={itemDecisions[action.action_id] ?? "approve"}
                onChange={event =>
                  setItemDecisions(current => ({
                    ...current,
                    [action.action_id!]: event.target.value,
                  }))
                }
              >
                <Radio.Button value="approve">允许</Radio.Button>
                <Radio.Button value="reject">拒绝</Radio.Button>
              </Radio.Group>
            )}
          </li>
        ))}
      </ol>
      {interrupt.expires_at && <p className="run-interrupt-expiry">截止：{formatDeadline(interrupt.expires_at)}</p>}
      <Space wrap>
        {hasMultipleActions ? (
          <Button
            type="primary"
            size="small"
            loading={busy}
            onClick={() =>
              void onSubmit({
                decision: "resolve",
                decisions: actions.map(item => ({
                  action_id: item.action_id!,
                  decision: itemDecisions[item.action_id!] ?? "approve",
                })),
                scope: "once",
              })
            }
          >
            提交逐项决定
          </Button>
        ) : (
          allowedScopes.map(scope => (
            <Button
              key={scope}
              type={scope === "once" ? "primary" : "default"}
              size="small"
              loading={busy}
              onClick={() => void onSubmit({ decision: "approve", scope })}
            >
              {scope === "once" ? "允许执行" : (scopeLabelOverrides?.[scope] ?? scopeLabels[scope])}
            </Button>
          ))
        )}
        <Button size="small" disabled={busy} onClick={() => void onSubmit({ decision: "reject_continue" })}>
          拒绝并继续
        </Button>
        <Button size="small" danger disabled={busy} onClick={() => void onSubmit({ decision: "stop" })}>
          停止任务
        </Button>
      </Space>
      {!actions.length && <Alert type="warning" showIcon message="缺少待确认动作明细" />}
    </div>
  );
}
