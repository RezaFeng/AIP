import { Ellipsis, Sparkles } from 'lucide-react';
import { skillApi, skillDisplayName, type SkillSummary } from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/components/ResourceBadges';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAction } from '@/hooks/useAction';
import { ResourceCard } from '../ExtensionsLayout';
import { useRefreshSkills } from './queries';

const description = (skill: SkillSummary) => (
  <span title={skill.description}>{skill.description}</span>
);

interface CardProps {
  skill: SkillSummary;
  owner: string;
  onEdit: () => void;
  onUploadVersion: () => void;
  onPublish?: () => void;
}

/** 我的技能：点击编辑；“…”菜单为编辑、上传新版本、发布与共享、删除。 */
export function MySkillCard({ skill, owner, onEdit, onUploadVersion, onPublish }: CardProps) {
  const refresh = useRefreshSkills();
  const { run } = useAction(refresh);
  const canPublish = Boolean((skill.can_publish || skill.can_grant) && onPublish);

  const label = skillDisplayName(skill);
  const customId =
    skill.display_name?.trim() && skill.display_name.trim() !== skill.name ? skill.name : null;
  const remove = () =>
    confirmDialog({
      title: `删除技能“${label}”？`,
      description: '删除后无法恢复，正在使用该技能的 AI员工将无法运行。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => skillApi.remove(skill), '技能已删除'),
    });

  return (
    <ResourceCard
      icon={<Sparkles className="size-[18px]" />}
      title={label}
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger
            render={<Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />}
          >
            <Ellipsis className="size-4" />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem onClick={onEdit}>编辑</DropdownMenuItem>
            <DropdownMenuItem onClick={onUploadVersion}>上传新版本</DropdownMenuItem>
            {canPublish && <DropdownMenuItem onClick={onPublish}>发布与共享</DropdownMenuItem>}
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
              删除
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      }
      description={description(skill)}
      meta={[owner, customId, `v${skill.current_version}`, skill.enabled ? '已启用' : '已停用']
        .filter(Boolean)
        .join(' · ')}
      tag={
        <div className="flex items-center gap-1.5">
          {skill.owner_scope === 'platform' && <OwnerScopeBadge scope={skill.owner_scope} />}
          <PublishStatusBadge status={skill.publish_status} version={skill.published_version} />
        </div>
      }
    />
  );
}

/** 他人发布并共享的技能：可直接在 AI员工中选用；持授权权限者可二次分发。 */
export function SharedSkillCard({
  skill,
  onPublish,
}: {
  skill: SkillSummary;
  onPublish?: () => void;
}) {
  const canGrant = Boolean((skill.can_publish || skill.can_grant) && onPublish);
  const label = skillDisplayName(skill);
  const customId =
    skill.display_name?.trim() && skill.display_name.trim() !== skill.name ? skill.name : null;
  return (
    <ResourceCard
      icon={<Sparkles className="size-[18px]" />}
      title={label}
      extra={
        canGrant ? (
          <Button type="button" variant="outline" size="xs" onClick={onPublish}>
            分发授权
          </Button>
        ) : undefined
      }
      description={description(skill)}
      meta={[
        customId,
        `v${skill.published_version ?? skill.current_version}`,
        shareScopeLabel(skill.share_scope),
      ]
        .filter(Boolean)
        .join(' · ')}
      tag={<OwnerScopeBadge scope={skill.owner_scope} />}
    />
  );
}
