import {
  skillApi,
  type SkillBatchImportResult,
  type SkillImportFailure,
  type SkillSettings,
  type SkillSummary,
} from '@/api/extensions';
import type { AssetOwnerScope } from '@/api/governance';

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

/** 轻量更新技能启用状态与元数据（v2 使用元数据乐观锁，不生成新包版本）。 */
export async function changeSettings(skill: SkillSummary, settings: Partial<SkillSettings>) {
  await skillApi.update(skill, settings);
}

/** 上传新版 ZIP 生成新不可变版本（作者本人 AI员工自动跟随最新有效版本）。 */
export async function uploadVersion(skill: SkillSummary, file: File) {
  try {
    await skillApi.uploadVersion(skill.id, file);
  } catch (error) {
    throw uploadFailed(error);
  }
}

/** 批量导入标准技能 ZIP（默认启用，草稿态，按需在「发布与共享」中开放使用）。 */
export async function importSkills(
  files: File[],
  scope: AssetOwnerScope = 'tenant',
): Promise<SkillBatchImportResult> {
  try {
    return await skillApi.import(files, { scope, enabled: true });
  } catch (error) {
    throw uploadFailed(error);
  }
}
