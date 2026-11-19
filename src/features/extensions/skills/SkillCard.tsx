import { App, Button, Dropdown, Tag } from 'antd';
import { Ellipsis, Sparkles } from 'lucide-react';
import { skillApi, type SkillSummary } from '@/api/extensions';
import { useAction } from '@/hooks/useAction';
import { ResourceCard } from '../ExtensionsLayout';
import { useRefreshSkills } from './queries';

const visibilityTag = (skill: SkillSummary) =>
  skill.visibility === 'public' ? (
    <Tag color="blue" variant="filled">
      公开
    </Tag>
  ) : (
    <Tag variant="filled">仅自己</Tag>
  );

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
  const { modal } = App.useApp();
  const refresh = useRefreshSkills();
  const { run } = useAction(refresh);

  const remove = () =>
    modal.confirm({
      title: `删除技能“${skill.name}”？`,
      content: '删除后无法恢复，正在使用该技能的 AI员工将无法运行。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => run(() => skillApi.remove(skill.id), '技能已删除'),
    });

  return (
    <ResourceCard
      icon={<Sparkles size={18} />}
      title={skill.name}
      onOpen={onEdit}
      extra={
        <Dropdown
          trigger={['click']}
          menu={{
            items: [
              { key: 'edit', label: '编辑', onClick: onEdit },
              { key: 'upload', label: '上传新版本', onClick: onUploadVersion },
              { key: 'remove', label: '删除', danger: true, onClick: remove },
            ],
          }}
        >
          <Button type="text" size="small" icon={<Ellipsis size={16} />} aria-label="更多操作" />
        </Dropdown>
      }
      description={description(skill)}
      meta={`${owner} · ${skill.enabled ? '已启用' : '已停用'}`}
      tag={visibilityTag(skill)}
    />
  );
}

/** 他人公开的技能：可直接在 AI员工中选用，发布者信息暂未开放。 */
export function SharedSkillCard({ skill }: { skill: SkillSummary }) {
  return (
    <ResourceCard
      icon={<Sparkles size={18} />}
      title={skill.name}
      description={description(skill)}
      meta="发布者 · 暂未开放"
      tag={visibilityTag(skill)}
    />
  );
}
