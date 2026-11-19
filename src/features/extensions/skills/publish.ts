import { ApiError } from '@/api/client';
import { skillApi, type SkillSettings, type SkillSummary, type Visibility } from '@/api/extensions';

/*
 * 技能的所有修改都要“写入草稿 → 发布”才生效，这里把它们封装成面向用户的操作。
 * 本期不开放在线编辑，草稿只会因“上传新版本”失败而残留未发布内容。
 */

export const isPublished = (skill: SkillSummary) => skill.current_version > 0;

/**
 * 只改设置时，先确保草稿内容与当前发布版本一致：
 * 上次上传新版本未能发布时，草稿里还是那份内容，直接发布会把它一起带出去。
 */
async function draftOfCurrentVersion(skill: SkillSummary) {
  const { draft, versions } = await skillApi.workspace(skill.id);
  if (!draft) return skillApi.draft(skill.id);
  const current = versions.find((v) => v.version === skill.current_version);
  if (!current || current.content_hash === draft.content_hash) return draft;
  return skillApi.draft(skill.id, { fromVersion: skill.current_version, revision: draft.revision });
}

/** 启停、公开：改草稿设置后发布（后端每次发布都会生成新版本）。 */
export async function changeSettings(skill: SkillSummary, settings: Partial<SkillSettings>) {
  const draft = await draftOfCurrentVersion(skill);
  const saved = await skillApi.saveSettings(skill.id, draft.revision, settings);
  await skillApi.publish(skill.id, saved.revision);
}

/** 重新发布未发布的技能。 */
export async function republish(skill: SkillSummary) {
  const draft = await skillApi.draft(skill.id);
  await skillApi.publish(skill.id, draft.revision);
}

/** 上传新版本：用 ZIP 整体替换草稿后发布，设置保持不变。 */
export async function uploadVersion(skill: SkillSummary, file: File) {
  const draft = await skillApi.draft(skill.id);
  const replaced = await skillApi.replace(skill.id, draft.revision, file);
  await skillApi.publish(skill.id, replaced.revision);
}

/** 导入后已创建技能、但发布未通过：技能保留为“未发布”。 */
export class PublishError extends Error {}

/** 导入新技能并按所选可见范围发布。导入本身失败时抛出 ApiError，发布失败时抛出 PublishError。 */
export async function importSkill(file: File, visibility: Visibility) {
  const skill = await skillApi.import(file).catch((error: unknown) => {
    if (error instanceof ApiError && error.status === 409)
      throw new ApiError('已存在同名技能，可在该技能的菜单中上传新版本', error.status, error.code);
    throw error;
  });
  try {
    let draft = await skillApi.draft(skill.id);
    if (visibility !== draft.settings.visibility)
      draft = await skillApi.saveSettings(skill.id, draft.revision, { visibility });
    await skillApi.publish(skill.id, draft.revision);
  } catch (error) {
    throw new PublishError(error instanceof Error ? error.message : String(error));
  }
}

/** 未发布技能当前不能发布的原因；校验已通过时返回 null。 */
export async function unpublishedReason(skill: SkillSummary) {
  const { draft } = await skillApi.workspace(skill.id);
  if (!draft) return null;
  const report = await skillApi.validate(skill.id, draft.revision);
  return report.valid ? null : report.errors.join('；');
}
