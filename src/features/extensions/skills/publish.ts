import { ApiError } from '@/api/client';
import { skillApi, type SkillSettings, type SkillSummary } from '@/api/extensions';

const uploadFailed = (error: unknown) => {
  const reason = error instanceof Error ? error.message : String(error);
  return new Error(`上传失败：${reason.replace(/^发布校验未通过：/, '')}`, { cause: error });
};

/** 轻量更新技能启用状态与可见范围（v2 使用元数据乐观锁，不生成新包版本）。 */
export async function changeSettings(skill: SkillSummary, settings: Partial<SkillSettings>) {
  await skillApi.update(skill, settings);
}

/** 上传新版 ZIP 直接发布新不可变版本。 */
export async function uploadVersion(skill: SkillSummary, file: File) {
  try {
    await skillApi.uploadVersion(skill.id, file);
  } catch (error) {
    throw uploadFailed(error);
  }
}

/** 导入标准 Skill ZIP 并直接发布 v1（默认启用、仅自己）。 */
export async function importSkill(file: File) {
  try {
    await skillApi.import(file, { visibility: 'private', enabled: true });
  } catch (error) {
    if (error instanceof ApiError && error.status === 409) {
      throw new Error('已存在同名技能，可在该技能的菜单中上传新版本', { cause: error });
    }
    throw uploadFailed(error);
  }
}
