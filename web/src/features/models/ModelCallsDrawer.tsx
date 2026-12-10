import { useCallback, useEffect, useState } from "react";
import { Alert, Button, Drawer, Empty, Skeleton, Table, Tag, Tooltip } from "antd";
import type { ColumnsType } from "antd/es/table";
import { RefreshCw } from "lucide-react";
import { listModelCalls, type Model, type ModelCall, type ModelCallPage } from "@/lib/api";

const callTypeLabels: Record<string, string> = {
  runtime_step: "对话推理",
  summary: "上下文摘要",
  connectivity_test: "连通探测",
  capability_probe: "能力探测",
  embedding: "向量化",
  rerank: "重排",
  ocr: "文档 OCR",
};

function formatTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString("zh-CN", { hour12: false });
}

export function ModelCallsDrawer({ model, failureLabels, onClose }: {
  model: Model | null;
  failureLabels: Record<string, string>;
  onClose: () => void;
}) {
  const [page, setPage] = useState(1);
  const [data, setData] = useState<ModelCallPage | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const load = useCallback(async (targetPage: number) => {
    if (!model) return;
    setLoading(true);
    setError("");
    try {
      const result = await listModelCalls(model.id, targetPage, 20);
      setData(result);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "加载调用记录失败");
    } finally {
      setLoading(false);
    }
  }, [model]);

  useEffect(() => {
    if (!model) return;
    setPage(1);
    void load(1);
  }, [load, model]);

  const columns: ColumnsType<ModelCall> = [
    {
      title: "时间 / 类型",
      key: "time",
      width: 170,
      render: (_, row) => (
        <div className="catalog-calls-metrics">
          <strong>{formatTime(row.create_time)}</strong>
          <span>
            {callTypeLabels[row.call_type] || row.call_type}
            {row.endpoint_id != null ? ` · 节点 #${row.endpoint_id}` : ""}
          </span>
        </div>
      ),
    },
    {
      title: "状态",
      key: "status",
      width: 100,
      render: (_, row) => (
        <Tooltip title={row.failure ? failureLabels[row.failure] || row.failure : undefined}>
          <Tag color={row.available ? "success" : "error"}>
            {row.available ? "成功" : failureLabels[row.failure || ""] || "失败"}
          </Tag>
        </Tooltip>
      ),
    },
    {
      title: "耗时 / TTFT",
      key: "latency",
      width: 150,
      render: (_, row) => (
        <div className="catalog-calls-metrics">
          <strong>TTFT：{row.ttft_ms != null ? `${row.ttft_ms} ms` : "—"}</strong>
          <span>总耗时：{row.latency_ms} ms</span>
        </div>
      ),
    },
    {
      title: "Token / KV-Cache 命中",
      key: "tokens",
      render: (_, row) => (
        <div className="catalog-calls-metrics">
          <span>
            输入 {row.input_tokens ?? "—"} / 输出 {row.output_tokens ?? "—"}
          </span>
          <span>
            KV-Cache 命中：<strong>{row.cached_input_tokens ?? 0}</strong>
            {row.reasoning_tokens != null && row.reasoning_tokens > 0 ? ` · 思考 ${row.reasoning_tokens}` : ""}
          </span>
        </div>
      ),
    },
  ];

  return (
    <Drawer
      title={model ? `调用诊断记录 · ${model.display_name}` : "调用诊断记录"}
      open={Boolean(model)}
      onClose={onClose}
      width="min(100vw, 720px)"
      extra={
        <Button
          size="small"
          icon={<RefreshCw size={14} />}
          loading={loading}
          onClick={() => void load(page)}
        >
          刷新
        </Button>
      }
    >
      {error && <Alert className="catalog-alert" type="error" showIcon message={error} />}
      {loading && !data ? (
        <Skeleton active paragraph={{ rows: 5 }} />
      ) : data && data.records.length ? (
        <Table
          rowKey="id"
          size="small"
          columns={columns}
          dataSource={data.records}
          loading={loading}
          scroll={{ x: "max-content" }}
          pagination={{
            current: page,
            pageSize: data.size,
            total: data.total,
            showSizeChanger: false,
            onChange: (nextPage) => {
              setPage(nextPage);
              void load(nextPage);
            },
          }}
        />
      ) : (
        <Empty description="暂无模型调用记录" />
      )}
    </Drawer>
  );
}
