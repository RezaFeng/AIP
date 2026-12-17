import type {
  ApprovalMode,
  ConnectionApprovalMode,
  McpConnectionTool,
  McpUserBindingMode,
} from '@/api/extensions';
import type {
  AssetOwnerScope,
  AssetPublishStatus,
  PublicationGrantItemInput,
  ResourceType,
} from '@/api/governance';

export type PublishLayer = 'platform' | 'tenant';

export interface PublishableAsset {
  resourceType: ResourceType;
  id: number;
  name: string;
  version: number;
  ownerScope: AssetOwnerScope;
  publishStatus: AssetPublishStatus;
  publishedVersion?: number | null;
  hasUnpublishedChanges: boolean;
  pendingTicketId?: string | null;
  shareScope: string;
  canPublish: boolean;
  canGrant: boolean;
  /** 仅连接器传入，用于工具白名单与权限来源配置。 */
  mcpTools?: McpConnectionTool[];
  mcpHasStaticCredentials?: boolean;
  mcpPerUserMode?: boolean;
  /** 连接器当前权限上限（可选，用于展示继承连接器后的生效档位）。 */
  mcpApprovalMode?: ConnectionApprovalMode;
  /** 连接器个人绑定模式（可选，用于准确呈现权限来源）。 */
  mcpUserBindingMode?: McpUserBindingMode;
  /** 连接器是否开启调用者身份透传（可选）。 */
  mcpPropagateUserIdentity?: boolean;
}

export interface StagedGrant extends PublicationGrantItemInput {
  displayLabel: string;
  displayDetail?: string;
}

export interface McpGrantPolicyState {
  selectionMode: 'all' | 'selected';
  allowedTools: string[];
  accessTier: ApprovalMode;
  allowCredentials: boolean;
}
