import { agentApi, type Agent, type OutdatedBinding } from '@/api/agents';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { useAction } from '@/hooks/useAction';
import { useRefreshAgents } from './queries';

interface Props {
  open: boolean;
  agent: Agent;
  items: OutdatedBinding[];
  onOpenChange: (open: boolean) => void;
}

/** 展示已关联但落后于最新版本的技能，确认后一键升级绑定版本。 */
export function ToolUpgradeDialog({ open, agent, items, onOpenChange }: Props) {
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);

  const upgrade = async () => {
    const ok = await run(
      () => agentApi.upgradeBindings(agent, { upgrade_skills: true }),
      '依赖版本已更新',
    );
    if (ok) onOpenChange(false);
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>更新依赖版本</DialogTitle>
          <DialogDescription className="sr-only">
            查看并确认将落后版本的技能绑定更新至最新版本
          </DialogDescription>
        </DialogHeader>

        <ul className="flex max-h-[55vh] flex-col gap-3 overflow-y-auto py-1">
          {items.map((item) => (
            <li
              key={`${item.resource_type}-${item.resource_id}`}
              className="flex items-center justify-between gap-3 rounded-md border border-border px-3 py-2 text-sm"
            >
              <div className="flex min-w-0 items-center gap-2">
                <Badge
                  variant="outline"
                  className="shrink-0 border-border bg-muted font-normal text-muted-foreground"
                >
                  技能
                </Badge>
                <span className="truncate font-medium text-foreground">{item.name}</span>
              </div>
              <span className="shrink-0 font-mono text-xs text-muted-foreground">
                v{item.pinned_version} → v{item.latest_version}
              </span>
            </li>
          ))}
        </ul>

        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            disabled={pending}
            onClick={() => onOpenChange(false)}
          >
            取消
          </Button>
          <Button type="button" loading={pending} onClick={() => void upgrade()}>
            全部更新（{items.length}）
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
