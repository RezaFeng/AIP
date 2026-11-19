import { Button, Dropdown, Empty, Skeleton } from 'antd';
import { ChevronDown, MessageSquarePlus, Plus, Upload } from 'lucide-react';
import { useState } from 'react';
import type { SkillSummary } from '@/api/extensions';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { ExtensionsHeader, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { MySkillCard, SharedSkillCard } from './SkillCard';
import { SkillDrawer } from './SkillDrawer';
import { SkillUploadModal } from './SkillUploadModal';
import { useSkills } from './queries';
import page from '@/styles/page.module.css';

/** 导入新技能、编辑技能，或为某个技能上传新版本。编辑中的技能以 ID 定位，始终读取列表中的最新数据。 */
type Overlay =
  { type: 'import' } | { type: 'edit'; id: number } | { type: 'upload'; skill: SkillSummary };

/** 技能：个人页为我导入的技能，共享资源为他人公开且启用的技能。 */
export function SkillsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const { data: me } = useCurrentUser();
  const { data: skills = [], isPending } = useSkills();
  const openImport = () => setOverlay({ type: 'import' });
  const close = () => setOverlay(undefined);
  const editing = overlay?.type === 'edit' ? skills.find((s) => s.id === overlay.id) : undefined;

  const visible = skills.filter(
    (s) =>
      (scope === 'mine') === (s.owner_id === me?.id) &&
      `${s.name} ${s.description}`.toLowerCase().includes(keyword.trim().toLowerCase()),
  );

  return (
    <div className={page.page}>
      <ExtensionsHeader
        tab="skills"
        actions={
          <Dropdown
            trigger={['click']}
            menu={{
              items: [
                {
                  key: 'import',
                  icon: <Upload size={16} />,
                  label: '导入技能',
                  onClick: openImport,
                },
                {
                  key: 'chat',
                  icon: <MessageSquarePlus size={16} />,
                  label: '从对话创建 · 暂未开放',
                  disabled: true,
                },
              ],
            }}
          >
            <Button type="primary" icon={<Plus size={16} />}>
              添加
              <ChevronDown size={16} />
            </Button>
          </Dropdown>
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
        <Skeleton active />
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
                onEdit={() => setOverlay({ type: 'edit', id: skill.id })}
                onUploadVersion={() => setOverlay({ type: 'upload', skill })}
              />
            ) : (
              <SharedSkillCard key={skill.id} skill={skill} />
            )
          }
        />
      )}

      {overlay?.type === 'import' && <SkillUploadModal onClosed={close} />}
      {overlay?.type === 'upload' && <SkillUploadModal skill={overlay.skill} onClosed={close} />}
      {editing && <SkillDrawer skill={editing} onClosed={close} />}
    </div>
  );
}

interface EmptyProps {
  scope: Scope;
  filtered: boolean;
  onImport: () => void;
}

function SkillsEmpty({ scope, filtered, onImport }: EmptyProps) {
  if (filtered) return <Empty className={page.empty} description="没有匹配的技能" />;
  if (scope === 'shared')
    return <Empty className={page.empty} description="暂时还没有其他人公开的技能" />;
  return (
    <Empty className={page.empty} description="还没有技能，导入技能包后，AI员工即可调用">
      <Button type="primary" onClick={onImport}>
        导入技能
      </Button>
    </Empty>
  );
}
