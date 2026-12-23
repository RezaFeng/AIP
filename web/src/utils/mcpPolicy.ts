import type {
  ConnectionApprovalMode,
  McpConnectionTool,
  McpUserBindingMode,
  ToolEffect,
} from '@/api/extensions';

export const USER_BINDING_MODE_LABELS: Record<McpUserBindingMode, string> = {
  none: '免绑定',
  pairing_code: '配对码',
  oauth_redirect: 'OAuth 授权',
  user_secret: '个人密钥',
  upstream_4a_token: '4A 令牌透传',
};

export const APPROVAL_MODE_LABELS: Record<ConnectionApprovalMode, string> = {
  read_only: '只读',
  controlled_write: '人工审批',
  auto_approve: '自动审批',
};

/** 安全解析工具副作用枚举。 */
export const toolEffectOf = (tool: McpConnectionTool): ToolEffect =>
  tool.effect === 'read' ? 'read' : 'write';
