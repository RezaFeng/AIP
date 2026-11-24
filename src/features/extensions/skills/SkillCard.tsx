import { Ellipsis, Sparkles } from 'lucide-react';
import { skillApi, type SkillSummary } from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAction } from '@/hooks/useAction';
import { ResourceCard, VisibilityTag } from '../ExtensionsLayout';
import { useRefreshSkills } from './queries';

const description = (skill: SkillSummary) => (
  <span title={skill.description}>{skill.description}</span>
);

interface CardProps {
  skill: SkillSummary;
  owner: string;
  onEdit: () => void;
  onUploadVersion: () => void;
}

/** 我的技能：点击编辑；“…”菜单为编辑、上传新版本、删除。 */
export function MySkillCard({ skill, owner, onEdit, onUploadVersion }: CardProps) {
  const refresh = useRefreshSkills();
  const { run } = useAction(refresh);

  const remove = () =>
    confirmDialog({
      title: `删除技能“${skill.name}”？`,
      description: '删除后无法恢复，正在使用该技能的 AI员工将无法运行。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => skillApi.remove(skill.id), '技能已删除'),
    });

  return (
    <ResourceCard
      icon={<Sparkles className="size-[18px]" />}
      title={skill.name}
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作">
              <Ellipsis className="size-4" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem onClick={onEdit}>编辑</DropdownMenuItem>
            <DropdownMenuItem onClick={onUploadVersion}>上传新版本</DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
              删除
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      }
      description={description(skill)}
      meta={`${owner} · ${skill.enabled ? '已启用' : '已停用'}`}
      tag={<VisibilityTag visibility={skill.visibility} />}
    />
  );
}

/** 他人公开的技能：可直接在 AI员工中选用，发布者信息暂未开放。 */
export function SharedSkillCard({ skill }: { skill: SkillSummary }) {
  return (
    <ResourceCard
      icon={<Sparkles className="size-[18px]" />}
      title={skill.name}
      description={description(skill)}
      meta="发布者 · 暂未开放"
      tag={<VisibilityTag visibility={skill.visibility} />}
    />
  );
}
