import { Button, Dropdown, Empty, Skeleton } from 'antd';
import { ChevronDown, MessageSquarePlus, Plus, Upload } from 'lucide-react';
import { useState } from 'react';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { matchesKeyword } from '@/utils/search';
import { ExtensionsHeader, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { MySkillCard, SharedSkillCard } from './SkillCard';
import { SkillDrawer } from './SkillDrawer';
import { SkillUploadModal } from './SkillUploadModal';
import { useSkills } from './queries';
import page from '@/styles/page.module.css';

/** 导入新技能，或编辑某个技能、为它上传新版本。目标技能以 ID 定位，始终读取列表中的最新数据。 */
type Overlay = { type: 'import' } | { type: 'edit' | 'upload'; id: number };

/** 技能：个人页为我导入的技能，共享资源为他人公开且启用的技能。 */
export function SkillsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const { data: me } = useCurrentUser();
  const { data: skills = [], isPending } = useSkills();
  const openImport = () => setOverlay({ type: 'import' });
  const close = () => setOverlay(undefined);
  const target = overlay?.type !== 'import' && skills.find((s) => s.id === overlay?.id);

  const visible = skills.filter(
    (s) =>
      (scope === 'mine') === (s.owner_id === me?.id) &&
      matchesKeyword(keyword, s.name, s.description),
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
                onUploadVersion={() => setOverlay({ type: 'upload', id: skill.id })}
              />
            ) : (
              <SharedSkillCard key={skill.id} skill={skill} />
            )
          }
        />
      )}

      {overlay?.type === 'import' && <SkillUploadModal onClosed={close} />}
      {overlay?.type === 'upload' && target && <SkillUploadModal skill={target} onClosed={close} />}
      {overlay?.type === 'edit' && target && <SkillDrawer skill={target} onClosed={close} />}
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
