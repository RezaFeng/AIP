import { useEffect, useRef, useState } from "react";
import { Alert, Button, Modal, Progress, Tag, Typography } from "antd";
import { testModelCapabilitiesBatch, type Model } from "@/lib/api";

type CapabilityOption = { value: string; label: string };
type VerificationItem = CapabilityOption & {
  state: "pending" | "running" | "success" | "failure";
  detail?: string;
};

const stateLabels = { pending: "待验证", running: "并发验证中", success: "通过", failure: "未通过" };
const stateColors = { pending: "default", running: "processing", success: "success", failure: "error" };

export function ModelCapabilityVerification({ model, capabilities, failureLabels, onUpdated, onClose }: {
  model: Model;
  capabilities: CapabilityOption[];
  failureLabels: Record<string, string>;
  onUpdated: () => Promise<void>;
  onClose: () => void;
}) {
  const [items, setItems] = useState<VerificationItem[]>(() =>
    capabilities
      .filter((item) => model.capabilities.includes(item.value))
      .map((item) => ({ ...item, state: "pending" })),
  );
  const [phase, setPhase] = useState<"ready" | "running" | "finished">("ready");
  const [requestError, setRequestError] = useState("");
  const active = useRef(false);
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);

  const completed = items.filter((item) => item.state === "success" || item.state === "failure").length;
  const passed = items.filter((item) => item.state === "success").length;
  const failed = items.filter((item) => item.state === "failure").length;

  async function start() {
    if (active.current || phase !== "ready" || !items.length) return;
    active.current = true;
    setPhase("running");
    setRequestError("");
    setItems((current) => current.map((item) => ({ ...item, state: "running", detail: undefined })));
    try {
      const response = await testModelCapabilitiesBatch(model.id, items.map((item) => item.value));
      if (!mounted.current) return;
      const resultByCap = new Map(response.results.map((entry) => [entry.capability, entry.result]));
      setItems((current) =>
        current.map((item) => {
          const res = resultByCap.get(item.value);
          if (!res) return { ...item, state: "failure", detail: "未返回该能力的验证结果" };
          const timing = res.ttft_ms != null ? `TTFT ${res.ttft_ms} ms · 总计 ${res.latency_ms} ms` : `${res.latency_ms} ms`;
          const detail = res.available
            ? timing
            : `${failureLabels[res.failure || ""] || "能力验证未通过"} · ${timing}`;
          return { ...item, state: res.available ? "success" : "failure", detail };
        }),
      );
      setPhase("finished");
      await onUpdated();
    } catch (error) {
      if (!mounted.current) return;
      const message = error instanceof Error ? error.message : "并发验证请求失败";
      setRequestError(message);
      setItems((current) => current.map((item) => ({ ...item, state: "failure", detail: message })));
      setPhase("finished");
    } finally {
      active.current = false;
    }
  }

  return (
    <Modal
      title={`一键并发验证能力 · ${model.display_name}`}
      open
      onCancel={onClose}
      closable={phase !== "running"}
      maskClosable={phase !== "running"}
      keyboard={phase !== "running"}
      footer={
        phase === "ready" ? (
          <>
            <Button onClick={onClose}>取消</Button>
            <Button type="primary" disabled={!items.length} onClick={() => void start()}>
              开始并发验证（{items.length} 项）
            </Button>
          </>
        ) : phase === "running" ? (
          <Button loading disabled>正在并发探测中…</Button>
        ) : (
          <Button type="primary" onClick={onClose}>完成</Button>
        )
      }
    >
      <div className="catalog-verification">
        {phase === "ready" && (
          <Alert
            type="info"
            showIcon
            message="内网算力并发探测"
            description="将通过后端并发验证此模型已声明的全部能力（含已验证项），探测结果自动同步到模型目录。"
          />
        )}
        {phase === "running" && (
          <Typography.Paragraph role="status" aria-live="polite">
            正在并发探测 {items.length} 项能力，请稍候…
          </Typography.Paragraph>
        )}
        {requestError && <Alert type="error" showIcon message={requestError} />}
        {phase === "finished" && !requestError && (
          <Alert
            type={failed ? "warning" : "success"}
            showIcon
            message={`验证完成：通过 ${passed} 项，未通过 ${failed} 项`}
          />
        )}
        {phase !== "ready" && (
          <div aria-label={`验证进度 ${completed}/${items.length}`}>
            <Progress
              percent={items.length ? Math.round((completed / items.length) * 100) : 0}
              status={phase === "running" ? "active" : "normal"}
              format={() => `${completed}/${items.length}`}
            />
          </div>
        )}
        {!items.length && (
          <Alert type="info" showIcon message="此模型尚未声明能力，请先编辑模型，或使用单项验证。" />
        )}
        <ul className="catalog-verification-items" aria-label="逐项验证结果" aria-live="polite">
          {items.map((item) => (
            <li key={item.value}>
              <div>
                <Typography.Text strong>{item.label}</Typography.Text>
                <Tag color={stateColors[item.state]}>{stateLabels[item.state]}</Tag>
              </div>
              {item.detail && <Typography.Text type="secondary">{item.detail}</Typography.Text>}
            </li>
          ))}
        </ul>
      </div>
    </Modal>
  );
}
