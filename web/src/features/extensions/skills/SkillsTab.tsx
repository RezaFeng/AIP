import { ChevronDown, MessageSquarePlus, Plus, Upload } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import { skillDisplayName, type SkillSummary } from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { usePermissions } from '@/features/auth/permissions';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import {
  PublishGrantDrawer,
  type PublishableAsset,
} from '@/features/governance/PublishGrantDrawer';
import { matchesKeyword } from '@/utils/search';
import { CardGridSkeleton, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { useRefreshSkills, useSkills } from './queries';
import { MySkillCard, SharedSkillCard } from './SkillCard';
import { SkillDrawer } from './SkillDrawer';
import { SkillUploadDialog } from './SkillUploadDialog';

/** 导入新技能，或编辑某个技能、为它上传新版本、管理发布与共享。 */
type Overlay = { type: 'import' } | { type: 'edit' | 'upload' | 'publish'; id: number };

function toPublishableSkill(skill: SkillSummary): PublishableAsset {
  return {
    resourceType: 'skill',
    id: skill.id,
    name: skillDisplayName(skill),
    version: skill.version,
    ownerScope: skill.owner_scope,
    publishStatus: skill.publish_status,
    publishedVersion: skill.published_version,
    hasUnpublishedChanges: skill.has_unpublished_changes,
    pendingTicketId: skill.pending_ticket_id,
    shareScope: skill.share_scope,
    canPublish: skill.can_publish,
    canGrant: skill.can_grant,
  };
}

/** 技能：个人页为我导入的技能，共享资源为他人发布共享且启用的技能。 */
export function SkillsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const { data: me } = useCurrentUser();
  const { canCreateSkill } = usePermissions();
  const { data: skills = [], isPending } = useSkills();
  const refresh = useRefreshSkills();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };
  const openImport = () => openOverlay({ type: 'import' });
  const target =
    overlay && overlay.type !== 'import' ? skills.find((s) => s.id === overlay.id) : undefined;

  const visible = skills.filter(
    (s) =>
      (scope === 'mine') === (s.readonly === undefined ? s.owner_id === me?.id : !s.readonly) &&
      matchesKeyword(keyword, s.display_name ?? '', s.name, s.description),
  );

  return (
    <>
      {actionsHost &&
        canCreateSkill &&
        createPortal(
          <DropdownMenu>
            <DropdownMenuTrigger render={<Button type="button" />}>
              <Plus className="size-4" />
              添加
              <ChevronDown className="size-4" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onClick={openImport}>
                <Upload className="size-4" />
                导入技能
              </DropdownMenuItem>
              <DropdownMenuItem disabled>
                <MessageSquarePlus className="size-4" />
                从对话创建 · 暂未开放
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>,
          actionsHost,
        )}
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索技能名称或描述"
      />

      {isPending || !me ? (
        <CardGridSkeleton />
      ) : visible.length === 0 ? (
        <SkillsEmpty
          scope={scope}
          filtered={keyword.trim() !== ''}
          canCreate={canCreateSkill}
          onImport={openImport}
        />
      ) : (
        <ResourceGrid
          items={visible}
          render={(skill) =>
            scope === 'mine' ? (
              <MySkillCard
                key={skill.id}
                skill={skill}
                owner={displayName(me)}
                onEdit={() => openOverlay({ type: 'edit', id: skill.id })}
                onUploadVersion={() => openOverlay({ type: 'upload', id: skill.id })}
                onPublish={
                  skill.can_publish || skill.can_grant
                    ? () => openOverlay({ type: 'publish', id: skill.id })
                    : undefined
                }
              />
            ) : (
              <SharedSkillCard
                key={skill.id}
                skill={skill}
                onPublish={
                  skill.can_publish || skill.can_grant
                    ? () => openOverlay({ type: 'publish', id: skill.id })
                    : undefined
                }
              />
            )
          }
        />
      )}

      <SkillUploadDialog
        open={
          overlayOpen &&
          (overlay?.type === 'import' || (overlay?.type === 'upload' && Boolean(target)))
        }
        skill={overlay?.type === 'upload' ? target : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <SkillDrawer
        open={overlayOpen && overlay?.type === 'edit' && Boolean(target)}
        skill={overlay?.type === 'edit' ? target : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onPublish={(skill) => openOverlay({ type: 'publish', id: skill.id })}
      />
      <PublishGrantDrawer
        open={overlayOpen && overlay?.type === 'publish' && Boolean(target)}
        asset={target ? toPublishableSkill(target) : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onChanged={async () => {
          await refresh();
        }}
      />
    </>
  );
}

interface EmptyProps {
  scope: Scope;
  filtered: boolean;
  canCreate: boolean;
  onImport: () => void;
}

function SkillsEmpty({ scope, filtered, canCreate, onImport }: EmptyProps) {
  if (filtered) return <EmptyState description="没有匹配的技能" />;
  if (scope === 'shared') return <EmptyState description="暂时还没有其他人共享的技能" />;
  return (
    <EmptyState
      description="还没有技能，导入技能包后，AI员工即可调用"
      action={
        canCreate ? (
          <Button type="button" onClick={onImport}>
            导入技能
          </Button>
        ) : undefined
      }
    />
  );
}
