import { SlidersHorizontal } from 'lucide-react';
import {
  memoryApi,
  type MemoryLearningMode,
  type MemoryScopeTarget,
  type MemorySettings,
  type MemorySettingsUpdateInput,
} from '@/api/memories';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Label } from '@/components/ui/label';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Separator } from '@/components/ui/separator';
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { useAction } from '@/hooks/useAction';
import { useRefreshMemories } from './queries';

const LEARNING_MODE_OPTIONS: { value: MemoryLearningMode; label: string }[] = [
  { value: 'semi_auto', label: '半自动' },
  { value: 'auto', label: '全自动' },
  { value: 'review', label: '需确认' },
  { value: 'off', label: '关闭' },
];

export interface MemoryScopePolicyPopoverProps {
  scope: MemoryScopeTarget;
  canManage: boolean;
  settings: MemorySettings | undefined;
  loading: boolean;
}

/** 记忆范围读取开关、后台提炼、学习策略与项目隔离配置浮层。 */
export function MemoryScopePolicyPopover({
  scope,
  canManage,
  settings,
  loading,
}: MemoryScopePolicyPopoverProps) {
  const refresh = useRefreshMemories();
  const { run, pending } = useAction(refresh);

  const patchSettings = (patch: Omit<MemorySettingsUpdateInput, 'scope'>, message: string) => {
    if (!canManage) return;
    void run(() => memoryApi.updateSettings({ scope, ...patch }), message);
  };

  const disabled = !canManage || pending || loading || !settings;

  return (
    <Popover>
      <PopoverTrigger render={<Button type="button" variant="outline" size="sm" />}>
        <SlidersHorizontal className="size-3.5" />
        策略设置
      </PopoverTrigger>
      <PopoverContent align="end" className="w-72 p-4">
        <div className="space-y-3.5">
          <div className="flex items-center justify-between gap-2">
            <span className="text-sm font-medium text-foreground">范围记忆策略</span>
            {!canManage && (
              <Badge variant="outline" className="text-muted-foreground">
                只读
              </Badge>
            )}
          </div>

          {loading || !settings ? (
            <div className="space-y-2.5">
              <Skeleton className="h-6 w-full" />
              <Skeleton className="h-6 w-full" />
              <Skeleton className="h-8 w-full" />
            </div>
          ) : (
            <div className="space-y-3">
              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-enabled" className="cursor-pointer font-normal">
                  启用读取
                </Label>
                <Switch
                  id="memory-setting-enabled"
                  checked={settings.enabled}
                  disabled={disabled}
                  onCheckedChange={(checked) =>
                    patchSettings(
                      { enabled: checked },
                      checked ? '已启用记忆读取' : '已停用记忆读取',
                    )
                  }
                />
              </div>

              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-extract" className="cursor-pointer font-normal">
                  {scope.kind === 'space' ? '后台自动提议' : '后台自动提炼'}
                </Label>
                <Switch
                  id="memory-setting-extract"
                  checked={settings.extraction_enabled}
                  disabled={disabled}
                  onCheckedChange={(checked) =>
                    patchSettings(
                      { extraction_enabled: checked },
                      checked ? '已开启后台自动提炼' : '已关闭后台自动提炼',
                    )
                  }
                />
              </div>

              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-mode" className="font-normal">
                  学习策略
                </Label>
                <Select
                  value={settings.learning_mode}
                  items={LEARNING_MODE_OPTIONS}
                  disabled={disabled}
                  onValueChange={(next) => {
                    if (!next || next === settings.learning_mode) return;
                    patchSettings({ learning_mode: next as MemoryLearningMode }, '学习策略已更新');
                  }}
                >
                  <SelectTrigger id="memory-setting-mode" size="sm" className="w-28">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent align="end">
                    {LEARNING_MODE_OPTIONS.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>

              {scope.kind === 'project' && (
                <>
                  <Separator />
                  <div className="flex items-center justify-between gap-3">
                    <Label htmlFor="memory-setting-isolated" className="cursor-pointer font-normal">
                      仅限本项目（隔离个人记忆）
                    </Label>
                    <Switch
                      id="memory-setting-isolated"
                      checked={settings.project_mode === 'project_isolated'}
                      disabled={disabled}
                      onCheckedChange={(checked) =>
                        patchSettings(
                          { project_mode: checked ? 'project_isolated' : 'default' },
                          checked ? '已切换为仅限本项目记忆' : '已恢复继承个人记忆',
                        )
                      }
                    />
                  </div>
                </>
              )}
            </div>
          )}
        </div>
      </PopoverContent>
    </Popover>
  );
}
