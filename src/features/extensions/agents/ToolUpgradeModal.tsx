import { useState } from 'react';
import { agentApi, type Agent, type ToolUpgradeItem, type ToolUpgradePreview } from '@/api/agents';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { useAction } from '@/hooks/useAction';
import { toggled } from '@/utils/set';
import { CallabilityTag } from '../connectors/CallabilityTag';
import { useRefreshAgents } from './queries';

/** 新版本相对固定版本的变化项。 */
const changeLabels: Record<string, string> = {
  input_schema: '参数变化',
  effect: '读写属性变化',
  approval_mode: '审批方式变化',
  mcp_annotations: '远端声明变化',
  share_credentials: '凭据共享变化',
  mcp_config: '连接配置变化',
  access: '无权查看详情',
};

interface Props {
  open: boolean;
  agent: Agent;
  preview: ToolUpgradePreview;
  /** 有新版本且可调用的工具。 */
  items: ToolUpgradeItem[];
  onOpenChange: (open: boolean) => void;
}

/** 逐个查看工具新版本的变化，勾选后更新（默认全选）。 */
export function ToolUpgradeModal({ open, agent, preview, items, onOpenChange }: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <ToolUpgradeBody
          key={`${agent.id}-${items.length}`}
          agent={agent}
          preview={preview}
          items={items}
          onClose={() => onOpenChange(false)}
        />
      </DialogContent>
    </Dialog>
  );
}

function ToolUpgradeBody({
  agent,
  preview,
  items,
  onClose,
}: {
  agent: Agent;
  preview: ToolUpgradePreview;
  items: ToolUpgradeItem[];
  onClose: () => void;
}) {
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const [chosen, setChosen] = useState(() => new Set(items.map((i) => i.tool_id)));

  const upgrade = async () => {
    const selected = items.filter((i) => chosen.has(i.tool_id));
    if (await run(() => agentApi.upgradeTools(agent.id, preview, selected), '工具已更新')) {
      onClose();
    }
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>更新工具版本</DialogTitle>
        <DialogDescription className="sr-only">
          查看并勾选需要更新到新版本的已关联工具
        </DialogDescription>
      </DialogHeader>

      <ul className="flex max-h-[55vh] flex-col gap-3 overflow-y-auto py-1">
        {items.map((item) => (
          <li key={item.tool_id} className="flex flex-col gap-1.5">
            <Label className="cursor-pointer font-normal text-foreground">
              <Checkbox
                checked={chosen.has(item.tool_id)}
                onCheckedChange={(checked) =>
                  setChosen((prev) => toggled(prev, item.tool_id, checked === true))
                }
              />
              <span>{item.display_name}</span>
            </Label>
            <div className="flex flex-wrap gap-1.5 pl-6">
              {item.changes.map((change) => (
                <Badge
                  key={change}
                  variant="outline"
                  className="border-border bg-muted font-normal text-muted-foreground"
                >
                  {changeLabels[change] ?? change}
                </Badge>
              ))}
              {item.requires_read_confirmation && (
                <Badge
                  variant="outline"
                  className="border-border bg-muted font-normal text-muted-foreground"
                >
                  只读由所有者确认
                </Badge>
              )}
              <CallabilityTag callability={item.callability} />
            </div>
          </li>
        ))}
      </ul>

      <DialogFooter>
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button
          type="button"
          disabled={chosen.size === 0}
          loading={pending}
          onClick={() => void upgrade()}
        >
          更新 {chosen.size} 个工具
        </Button>
      </DialogFooter>
    </>
  );
}
