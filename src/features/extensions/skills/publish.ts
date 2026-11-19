import { ApiError } from '@/api/client';
import { skillApi, type SkillSettings, type SkillSummary } from '@/api/extensions';

/*
 * 后端的技能修改都要“写入草稿 → 发布”才生效。面向用户只有“上传”和“设置”：
 * 发布在这里自动完成，发布被拒绝即视为上传失败。
 */

/**
 * 只改设置时，先确保草稿内容与当前版本一致：
 * 上次上传新版本失败时，草稿里还是那份内容，直接发布会把它一起带出去。
 */
async function draftOfCurrentVersion(skill: SkillSummary) {
  const { draft, versions } = await skillApi.workspace(skill.id);
  if (!draft) return skillApi.draft(skill.id);
  const current = versions.find((v) => v.version === skill.current_version);
  if (!current || current.content_hash === draft.content_hash) return draft;
  return skillApi.draft(skill.id, { fromVersion: skill.current_version, revision: draft.revision });
}

/** 修改启用状态与可见范围（后端每次发布都会生成新版本）。 */
export async function changeSettings(skill: SkillSummary, settings: Partial<SkillSettings>) {
  const draft = await draftOfCurrentVersion(skill);
  const saved = await skillApi.saveSettings(skill.id, draft.revision, settings);
  await skillApi.publish(skill.id, saved.revision);
}

/** 发布被拒绝即上传失败；去掉后端原因里“发布校验未通过”的前缀，只保留具体原因。 */
const uploadFailed = (error: unknown) => {
  const reason = error instanceof Error ? error.message : String(error);
  return new Error(`上传失败：${reason.replace(/^发布校验未通过：/, '')}`);
};

/** 上传新版本：用 ZIP 整体替换草稿后发布；失败时技能保持原内容。 */
export async function uploadVersion(skill: SkillSummary, file: File) {
  try {
    const draft = await skillApi.draft(skill.id);
    const replaced = await skillApi.replace(skill.id, draft.revision, file);
    await skillApi.publish(skill.id, replaced.revision);
  } catch (error) {
    throw uploadFailed(error);
  }
}

/** 导入新技能（默认启用、仅自己）；发布被拒绝时删除刚创建的技能，不留半成品。 */
export async function importSkill(file: File) {
  const skill = await skillApi.import(file).catch((error: unknown) => {
    throw error instanceof ApiError && error.status === 409
      ? new Error('已存在同名技能，可在该技能的菜单中上传新版本')
      : uploadFailed(error);
  });
  try {
    const draft = await skillApi.draft(skill.id);
    await skillApi.publish(skill.id, draft.revision);
  } catch (error) {
    await skillApi.remove(skill.id).catch(() => undefined);
    throw uploadFailed(error);
  }
}
