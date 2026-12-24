import { ShieldAlert } from 'lucide-react';
import { useMemo } from 'react';
import { mcpToolDisplayName, type ApprovalMode, type McpConnectionTool } from '@/api/extensions';
import type { GranteeType } from '@/api/governance';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import { cn } from '@/lib/utils';
import { APPROVAL_MODE_LABELS } from '@/utils/mcpPolicy';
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

const COMPACT_TIER_LABELS: Record<ApprovalMode, string> = {
  inherit: '继承',
  read_only: '只读',
  controlled_write: '人工审批',
  auto_approve: '自动审批',
};

export function McpPolicySection({ asset, granteeType, policy, onChange }: Props) {
  const { enabledTools, readTools, writeTools } = useMemo(
    () => partitionMcpTools(asset.mcpTools),
    [asset.mcpTools],
  );

  const selectedSet = useMemo(() => new Set(policy.allowedTools), [policy.allowedTools]);

  const toggleTool = (name: string, checked: boolean) => {
    const next = new Set(policy.allowedTools);
    if (checked) {
      next.add(name);
    } else {
      next.delete(name);
    }
    onChange({ ...policy, allowedTools: Array.from(next) });
  };

  const toggleGroup = (tools: McpConnectionTool[]) => {
    const names = tools.map((t) => t.remote_name);
    const allSelected = names.every((name) => selectedSet.has(name));
    const next = new Set(policy.allowedTools);
    if (allSelected) {
      for (const name of names) next.delete(name);
    } else {
      for (const name of names) next.add(name);
    }
    onChange({ ...policy, allowedTools: Array.from(next) });
  };

  const canShareStaticCreds = Boolean(asset.mcpHasStaticCredentials && !asset.mcpPerUserMode);
  const credentialMode = canShareStaticCreds && policy.allowCredentials ? 'shared' : 'personal';
  const showBroadCredentialWarning =
    canShareStaticCreds && policy.allowCredentials && isBroadShareTarget(granteeType);

  const disabledShareReason = asset.mcpPerUserMode
    ? '按调用者身份运行，不支持共享'
    : '未配置静态凭据，不可共享';

  return (
    <div className="flex flex-col gap-4 border-t border-border pt-3">
      <div className="flex flex-col gap-2">
        <div className="flex items-center justify-between gap-2">
          <Label>工具开放范围</Label>
          <span className="text-xs text-muted-foreground">
            只读 {readTools.length} / 写入 {writeTools.length}
          </span>
        </div>
        <SegmentedControl<'all' | 'selected'>
          block
          size="sm"
          value={policy.selectionMode}
          onChange={(selectionMode) => onChange({ ...policy, selectionMode })}
          aria-label="工具开放范围"
          options={[
            { value: 'all', label: `全部工具 (${enabledTools.length})` },
            {
              value: 'selected',
              label: `指定工具 (${policy.allowedTools.length}/${enabledTools.length})`,
            },
          ]}
        />

        {policy.selectionMode === 'selected' && (
          <div className="flex max-h-60 flex-col gap-3 overflow-y-auto rounded-lg border border-border bg-card p-3">
            {enabledTools.length === 0 ? (
              <p className="py-2 text-center text-xs text-muted-foreground">暂无已启用的工具</p>
            ) : (
              <>
                {readTools.length > 0 && (
                  <ToolCardGroup
                    title={`只读工具 (${readTools.length})`}
                    tools={readTools}
                    selectedSet={selectedSet}
                    isWrite={false}
                    onToggleTool={toggleTool}
                    onToggleGroup={() => toggleGroup(readTools)}
                  />
                )}
                {writeTools.length > 0 && (
                  <ToolCardGroup
                    title={`写入工具 (${writeTools.length})`}
                    tools={writeTools}
                    selectedSet={selectedSet}
                    isWrite
                    onToggleTool={toggleTool}
                    onToggleGroup={() => toggleGroup(writeTools)}
                  />
                )}
              </>
            )}
          </div>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <div className="flex items-center justify-between gap-2">
          <Label>工具执行权限</Label>
          {policy.accessTier === 'inherit' && asset.mcpApprovalMode && (
            <span className="text-xs text-muted-foreground">
              当前继承：{APPROVAL_MODE_LABELS[asset.mcpApprovalMode]}
            </span>
          )}
        </div>
        <SegmentedControl<ApprovalMode>
          block
          size="sm"
          value={policy.accessTier}
          onChange={(accessTier) => onChange({ ...policy, accessTier })}
          aria-label="工具执行权限"
          options={MCP_ACCESS_TIERS.map((mode) => ({
            value: mode,
            label: COMPACT_TIER_LABELS[mode],
          }))}
        />
      </div>

      <div className="flex flex-col gap-2">
        <Label>权限来源</Label>
        <RadioGroup
          value={credentialMode}
          onValueChange={(value) => {
            if (value === 'shared' && !canShareStaticCreds) return;
            onChange({ ...policy, allowCredentials: value === 'shared' });
          }}
          className="grid-cols-1 gap-2 sm:grid-cols-2"
        >
          <label
            htmlFor="pub-cred-personal"
            className={cn(
              'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3 transition-colors',
              credentialMode === 'personal'
                ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50'
                : 'border-border bg-card hover:bg-accent',
            )}
          >
            <RadioGroupItem value="personal" id="pub-cred-personal" className="mt-0.5" />
            <div className="flex min-w-0 flex-1 flex-col gap-1">
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="text-xs font-medium text-foreground">使用个人凭据</span>
                <Badge
                  variant="outline"
                  className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
                >
                  推荐
                </Badge>
              </div>
              <span className="text-xs text-muted-foreground">
                {resolveCredentialSourceLabel(asset)}
              </span>
            </div>
          </label>

          <label
            htmlFor="pub-cred-shared"
            className={cn(
              'flex items-start gap-2.5 rounded-lg border p-3 transition-colors',
              !canShareStaticCreds
                ? 'cursor-not-allowed border-border bg-muted/60 opacity-65'
                : credentialMode === 'shared'
                  ? 'cursor-pointer border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50'
                  : 'cursor-pointer border-border bg-card hover:bg-accent',
            )}
          >
            <RadioGroupItem
              value="shared"
              id="pub-cred-shared"
              disabled={!canShareStaticCreds}
              className="mt-0.5"
            />
            <div className="flex min-w-0 flex-1 flex-col gap-1">
              <span className="text-xs font-medium text-foreground">共享我的凭据</span>
              <span className="text-xs text-muted-foreground">
                {canShareStaticCreds ? '获授对象共用连接器静态凭据' : disabledShareReason}
              </span>
            </div>
          </label>
        </RadioGroup>
      </div>

      {showBroadCredentialWarning && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <ShieldAlert className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
            静态凭据大范围共享安全审批提醒
          </AlertTitle>
          <AlertDescription className="text-foreground">
            当前将静态凭据共享给较大范围成员共用，建议收紧指定工具或将执行权限限制为只读/人工审批，提交后需经管理员审批生效。
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}

function ToolCardGroup({
  title,
  tools,
  selectedSet,
  isWrite,
  onToggleTool,
  onToggleGroup,
}: {
  title: string;
  tools: McpConnectionTool[];
  selectedSet: ReadonlySet<string>;
  isWrite: boolean;
  onToggleTool: (name: string, checked: boolean) => void;
  onToggleGroup: () => void;
}) {
  const allSelected = tools.every((t) => selectedSet.has(t.remote_name));

  return (
    <div className="flex flex-col gap-2">
      <div className="flex items-center justify-between gap-2">
        <span className="text-xs font-medium text-muted-foreground">{title}</span>
        <Button type="button" variant="ghost" size="xs" onClick={onToggleGroup}>
          {allSelected ? '清空' : '全选'}
        </Button>
      </div>
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
        {tools.map((tool) => {
          const checked = selectedSet.has(tool.remote_name);
          const label = mcpToolDisplayName(tool);
          const showRemoteId = label !== tool.remote_name;
          return (
            <label
              key={tool.remote_name}
              title={
                showRemoteId
                  ? `${label} (${tool.remote_name})${tool.description ? `\n${tool.description}` : ''}`
                  : tool.description || tool.remote_name
              }
              className={cn(
                'flex cursor-pointer items-center gap-2 rounded-lg border px-2.5 py-2 transition-colors',
                checked
                  ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50'
                  : 'border-border bg-background hover:bg-accent',
              )}
            >
              <Checkbox
                checked={checked}
                onCheckedChange={(value) => onToggleTool(tool.remote_name, value === true)}
              />
              <span className="flex min-w-0 flex-1 flex-col">
                <span
                  className={cn('truncate text-xs text-foreground', !showRemoteId && 'font-mono')}
                >
                  {label}
                </span>
                {showRemoteId && (
                  <span className="truncate font-mono text-[11px] text-muted-foreground">
                    {tool.remote_name}
                  </span>
                )}
              </span>
              {isWrite && (
                <Badge
                  variant="outline"
                  className="shrink-0 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
                >
                  写入
                </Badge>
              )}
            </label>
          );
        })}
      </div>
    </div>
  );
}
