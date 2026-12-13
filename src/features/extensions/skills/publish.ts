import {
  skillApi,
  type SkillBatchImportResult,
  type SkillImportFailure,
  type SkillSettings,
  type SkillSummary,
} from '@/api/extensions';

const uploadFailed = (error: unknown) => {
  const reason = error instanceof Error ? error.message : String(error);
  return new Error(`上传失败：${reason.replace(/^发布校验未通过：/, '')}`, { cause: error });
};

/** 将后端逐项导入失败原因规整为面向业务用户的文案。 */
export function formatImportFailureDetail(failure: SkillImportFailure): string {
  if (failure.status === 409) {
    return '已存在同名技能，可在该技能的菜单中上传新版本';
  }
  return failure.detail.replace(/^发布校验未通过：/, '').replace(/\bSkill\b/g, '技能');
}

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

/** 批量导入标准技能 ZIP 并直接发布 v1（默认启用、仅自己）。 */
export async function importSkills(files: File[]): Promise<SkillBatchImportResult> {
  try {
    return await skillApi.import(files, { visibility: 'private', enabled: true });
  } catch (error) {
    throw uploadFailed(error);
  }
}
