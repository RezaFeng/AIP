import { ShieldAlert } from 'lucide-react';
import { useMemo } from 'react';
import type { ApprovalMode } from '@/api/extensions';
import type { GranteeType } from '@/api/governance';
import { MultiSelect, type MultiSelectGroup } from '@/components/MultiSelect';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import {
  AGENT_APPROVAL_MODE_LABELS,
  APPROVAL_MODE_LABELS,
} from '@/features/extensions/connectors/connector';
import { EffectTag } from '@/features/extensions/connectors/EffectTag';
import {
  isBroadShareTarget,
  MCP_ACCESS_TIERS,
  partitionMcpTools,
  resolveCredentialSourceLabel,
} from './helpers';
import type { McpGrantPolicyState, PublishableAsset } from './types';

interface Props {
  asset: PublishableAsset;
  granteeType: GranteeType;
  policy: McpGrantPolicyState;
  onChange: (next: McpGrantPolicyState) => void;
}

export function McpPolicySection({ asset, granteeType, policy, onChange }: Props) {
  const { enabledTools, readTools, writeTools } = useMemo(
    () => partitionMcpTools(asset.mcpTools),
    [asset.mcpTools],
  );

  const toolGroups = useMemo<MultiSelectGroup<string>[]>(() => {
    const groups: MultiSelectGroup<string>[] = [];
    if (readTools.length > 0) {
      groups.push({
        label: `只读工具（${readTools.length}）`,
        options: readTools.map((tool) => ({
          value: tool.remote_name,
          label: tool.remote_name,
          description: tool.description || undefined,
          extra: <EffectTag effect="read" />,
        })),
      });
    }
    if (writeTools.length > 0) {
      groups.push({
        label: `写入工具（${writeTools.length}）`,
        options: writeTools.map((tool) => ({
          value: tool.remote_name,
          label: tool.remote_name,
          description: tool.description || undefined,
          extra: <EffectTag effect="write" />,
        })),
      });
    }
    return groups;
  }, [readTools, writeTools]);

  const tierLabel = (mode: ApprovalMode) => {
    if (mode === 'inherit' && asset.mcpApprovalMode) {
      return `继承连接器（${APPROVAL_MODE_LABELS[asset.mcpApprovalMode]}）`;
    }
    return AGENT_APPROVAL_MODE_LABELS[mode];
  };

  const canShareStaticCreds = Boolean(asset.mcpHasStaticCredentials && !asset.mcpPerUserMode);
  const showBroadCredentialWarning =
    canShareStaticCreds && policy.allowCredentials && isBroadShareTarget(granteeType);

  return (
    <div className="flex flex-col gap-4 border-t border-border pt-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-xs font-semibold text-foreground">工具权限与权限来源</span>
        <div className="flex items-center gap-2">
          <Badge
            variant="outline"
            className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
          >
            只读工具 {readTools.length}
          </Badge>
          <Badge
            variant="outline"
            className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
          >
            写入工具 {writeTools.length}
          </Badge>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
        <div className="flex flex-col gap-2">
          <Label htmlFor="pub-mcp-tier">工具执行权限</Label>
          <Select
            value={policy.accessTier}
            items={MCP_ACCESS_TIERS.map((mode) => ({
              value: mode,
              label: tierLabel(mode),
            }))}
            onValueChange={(value) =>
              value && onChange({ ...policy, accessTier: value as ApprovalMode })
            }
          >
            <SelectTrigger id="pub-mcp-tier" className="w-full bg-background">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {MCP_ACCESS_TIERS.map((mode) => (
                <SelectItem key={mode} value={mode}>
                  {tierLabel(mode)}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        <div className="flex flex-col gap-2">
          <Label>工具开放范围</Label>
          <SegmentedControl<'all' | 'selected'>
            value={policy.selectionMode}
            onChange={(selectionMode) => onChange({ ...policy, selectionMode })}
            aria-label="工具开放范围"
            options={[
              { value: 'all', label: `全部工具（${enabledTools.length}）` },
              { value: 'selected', label: '白名单' },
            ]}
          />
        </div>
      </div>

      {policy.selectionMode === 'selected' && (
        <div className="flex flex-col gap-2">
          <Label>工具白名单</Label>
          <MultiSelect<string>
            value={policy.allowedTools}
            onChange={(allowedTools) => onChange({ ...policy, allowedTools })}
            groups={toolGroups}
            placeholder="选择允许调用的只读或写入工具"
            searchPlaceholder="搜索工具名称或说明…"
            emptyText="暂无已启用的工具"
            className="bg-background"
          />
        </div>
      )}

      <div className="flex flex-col gap-3 rounded-lg border border-border bg-card p-3">
        <div className="flex items-center justify-between gap-3">
          <span className="text-xs font-medium text-muted-foreground">权限来源</span>
          <span className="text-xs font-medium text-foreground">
            {resolveCredentialSourceLabel(asset)}
          </span>
        </div>

        {canShareStaticCreds && (
          <div className="flex items-center justify-between gap-3 border-t border-border pt-3">
            <Label htmlFor="pub-mcp-borrow" className="cursor-pointer font-normal text-foreground">
              允许获授对象使用连接器静态凭据
            </Label>
            <Switch
              id="pub-mcp-borrow"
              checked={policy.allowCredentials}
              onCheckedChange={(allowCredentials) => onChange({ ...policy, allowCredentials })}
            />
          </div>
        )}
      </div>

      {showBroadCredentialWarning && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <ShieldAlert className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
            个人凭据大范围共享安全提醒
          </AlertTitle>
          <AlertDescription className="text-foreground">
            当前配置将连接器静态凭据开放给较大范围成员共用。建议收紧工具白名单或将工具执行权限限制为只读或人工审批，提交后可能需要管理员审批生效。
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}
