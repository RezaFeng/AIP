import { App, Button, Dropdown, Tag, Tooltip, Typography, type MenuProps } from 'antd';
import { Ellipsis, Sparkles } from 'lucide-react';
import { useState } from 'react';
import { skillApi, type SkillSummary } from '@/api/extensions';
import { useAction } from '@/hooks/useAction';
import { ResourceCard } from '../ExtensionsLayout';
import { changeSettings, isPublished, republish } from './publish';
import { useRefreshSkills, useUnpublishedReason } from './queries';

const visibilityTag = (skill: SkillSummary) =>
  skill.visibility === 'public' ? (
    <Tag color="blue" variant="filled">
      公开
    </Tag>
  ) : (
    <Tag variant="filled">仅自己</Tag>
  );

interface CardProps {
  skill: SkillSummary;
  owner: string;
  onUploadVersion: () => void;
}

/** 我的技能：“…”菜单为启停、可见范围、上传新版本、删除；未发布时可重新发布。 */
export function MySkillCard({ skill, owner, onUploadVersion }: CardProps) {
  const { modal } = App.useApp();
  const refresh = useRefreshSkills();
  const { run, pending } = useAction(refresh);
  const published = isPublished(skill);

  const remove = () =>
    modal.confirm({
      title: `删除技能“${skill.name}”？`,
      content: '删除后无法恢复，正在使用该技能的 AI员工将无法运行。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => run(() => skillApi.remove(skill.id), '技能已删除'),
    });

  const items: MenuProps['items'] = [
    published
      ? {
          key: 'enabled',
          label: skill.enabled ? '停用' : '启用',
          onClick: () =>
            run(
              () => changeSettings(skill, { enabled: !skill.enabled }),
              skill.enabled ? '技能已停用' : '技能已启用',
            ),
        }
      : {
          key: 'publish',
          label: '重新发布',
          onClick: () => run(() => republish(skill), '技能已发布'),
        },
    published
      ? {
          key: 'visibility',
          label: skill.visibility === 'public' ? '设为仅自己' : '设为公开',
          onClick: () =>
            run(
              () =>
                changeSettings(skill, {
                  visibility: skill.visibility === 'public' ? 'private' : 'public',
                }),
              skill.visibility === 'public' ? '已设为仅自己' : '已设为公开',
            ),
        }
      : null,
    { key: 'upload', label: '上传新版本', onClick: onUploadVersion },
    { type: 'divider' },
    { key: 'remove', label: '删除', danger: true, onClick: remove },
  ];

  return (
    <ResourceCard
      icon={<Sparkles size={18} />}
      title={skill.name}
      extra={
        <Dropdown trigger={['click']} disabled={pending} menu={{ items }}>
          <Button
            type="text"
            size="small"
            loading={pending}
            icon={<Ellipsis size={16} />}
            aria-label="更多操作"
          />
        </Dropdown>
      }
      description={<span title={skill.description}>{skill.description}</span>}
      meta={
        <>
          {owner} · <SkillStatus skill={skill} />
        </>
      }
      tag={visibilityTag(skill)}
    />
  );
}

/** 已启用 / 已停用 / 未发布；未发布时悬停显示后端给出的原因。 */
function SkillStatus({ skill }: { skill: SkillSummary }) {
  const [hovered, setHovered] = useState(false);
  const reason = useUnpublishedReason(skill, hovered);
  if (isPublished(skill)) return skill.enabled ? '已启用' : '已停用';
  return (
    <Tooltip
      title={reason.isPending ? '正在获取原因…' : (reason.data ?? '可重新发布')}
      onOpenChange={(open) => open && setHovered(true)}
    >
      <Typography.Text type="warning">未发布</Typography.Text>
    </Tooltip>
  );
}

/** 他人公开的技能：可直接在 AI员工中选用，发布者信息暂未开放。 */
export function SharedSkillCard({ skill }: { skill: SkillSummary }) {
  return (
    <ResourceCard
      icon={<Sparkles size={18} />}
      title={skill.name}
      description={<span title={skill.description}>{skill.description}</span>}
      meta="发布者 · 暂未开放"
      tag={visibilityTag(skill)}
    />
  );
}
