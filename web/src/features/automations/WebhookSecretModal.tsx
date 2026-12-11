import { Alert, App as AntApp, Button, Modal, Space, Typography } from "antd";
import { Copy } from "lucide-react";
import type { WebhookAuthMode } from "@/lib/api";

const { Text } = Typography;

export type WebhookSecretNotice = {
  title: string;
  warning: string;
  secret: string;
  callbackUrl?: string;
  authMode?: WebhookAuthMode;
  headerName?: string;
};

export default function WebhookSecretModal({
  notice,
  onClose,
}: {
  notice: WebhookSecretNotice | null;
  onClose: () => void;
}) {
  const { message } = AntApp.useApp();

  return (
    <Modal
      title={notice?.title ?? "一次性 Webhook 密钥"}
      open={Boolean(notice)}
      onCancel={onClose}
      footer={
        <Button type="primary" onClick={onClose}>
          我已妥善保存
        </Button>
      }
    >
      {notice && (
        <Space direction="vertical" style={{ width: "100%" }} size="middle">
          <Alert type="warning" showIcon message={notice.warning} />
          {notice.callbackUrl && (
            <div>
              <Text type="secondary">回调地址（异步返回 202）</Text>
              <pre className="yp-auto-code-block">{notice.callbackUrl}</pre>
            </div>
          )}
          {notice.authMode && (
            <div className="yp-auto-meta">
              <span>鉴权模式：{notice.authMode === "hmac_sha256" ? "HMAC-SHA256 签名" : "Header Token"}</span>
              {notice.authMode === "bearer_token" && notice.headerName && (
                <span>鉴权请求头：{notice.headerName}</span>
              )}
            </div>
          )}
          <div>
            <Text type="secondary">一次性密钥</Text>
            <pre className="yp-auto-code-block">{notice.secret}</pre>
            <Button
              size="small"
              style={{ marginTop: 6 }}
              icon={<Copy size={14} />}
              onClick={() => {
                void navigator.clipboard.writeText(notice.secret);
                message.success("已复制密钥");
              }}
            >
              复制密钥
            </Button>
          </div>
        </Space>
      )}
    </Modal>
  );
}
