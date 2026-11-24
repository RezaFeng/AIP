import { ChevronDown, MessageSquarePlus, Plus, Upload } from 'lucide-react';
import { useState } from 'react';
import { EmptyState } from '@/components/EmptyState';
import { PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { matchesKeyword } from '@/utils/search';
import {
  CardGridSkeleton,
  ExtensionsHeader,
  ResourceFilters,
  ResourceGrid,
  type Scope,
} from '../ExtensionsLayout';
import { MySkillCard, SharedSkillCard } from './SkillCard';
import { SkillDrawer } from './SkillDrawer';
import { SkillUploadModal } from './SkillUploadModal';
import { useSkills } from './queries';

/** 导入新技能，或编辑某个技能、为它上传新版本。目标技能以 ID 定位，始终读取列表中的最新数据。 */
type Overlay = { type: 'import' } | { type: 'edit' | 'upload'; id: number };

/** 技能：个人页为我导入的技能，共享资源为他人公开且启用的技能。 */
export function SkillsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const { data: me } = useCurrentUser();
  const { data: skills = [], isPending } = useSkills();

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
      (scope === 'mine') === (s.owner_id === me?.id) &&
      matchesKeyword(keyword, s.name, s.description),
  );

  return (
    <PageShell>
      <ExtensionsHeader
        tab="skills"
        actions={
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button">
                <Plus className="size-4" />
                添加
                <ChevronDown className="size-4" />
              </Button>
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
          </DropdownMenu>
        }
      />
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
        <SkillsEmpty scope={scope} filtered={keyword.trim() !== ''} onImport={openImport} />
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
              />
            ) : (
              <SharedSkillCard key={skill.id} skill={skill} />
            )
          }
        />
      )}

      <SkillUploadModal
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
      />
    </PageShell>
  );
}

interface EmptyProps {
  scope: Scope;
  filtered: boolean;
  onImport: () => void;
}

function SkillsEmpty({ scope, filtered, onImport }: EmptyProps) {
  if (filtered) return <EmptyState description="没有匹配的技能" />;
  if (scope === 'shared') return <EmptyState description="暂时还没有其他人公开的技能" />;
  return (
    <EmptyState
      description="还没有技能，导入技能包后，AI员工即可调用"
      action={
        <Button type="button" onClick={onImport}>
          导入技能
        </Button>
      }
    />
  );
}
