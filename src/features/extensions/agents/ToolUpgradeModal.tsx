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

/** 展示已关联但落后于最新版本的技能或工具，确认后一键升级并发布新修订版。 */
export function ToolUpgradeModal({ open, agent, items, onOpenChange }: Props) {
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);

  const hasSkills = items.some((i) => i.resource_type === 'skill');
  const hasTools = items.some((i) => i.resource_type !== 'skill');

  const upgrade = async () => {
    const ok = await run(
      () =>
        agentApi.upgradeBindings(agent, {
          upgrade_skills: hasSkills,
          upgrade_tools: hasTools,
          publish: true,
        }),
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
            查看并确认将落后版本的技能与工具绑定更新至最新版本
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
                  {item.resource_type === 'skill' ? '技能' : '工具'}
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
