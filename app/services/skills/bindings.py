# -*- coding: utf-8 -*-

"""Skill 跨业务域绑定边界：Agent/Run 快照、L1 轻量摘要、L2/L3 实时鉴权解析与沙箱懒水合清单。

app/models/skill.py 严格私有于 app/services/skills/；agents、sessions、workspace 仅通过本模块协作。
"""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import delete, or_, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.settings import AppSettings
from app.models.skill import AgentSkill, RunSkill, Skill, SkillVersion
from app.services.sandbox.sessions import SandboxSkillFileSpec
from app.services.skills.package import read_cached_file_bytes
from app.services.skills.registry import ensure_version_package_dir


@dataclass(frozen=True, slots=True)
class MountedSkillSummary:
    skill_id: int
    owner_id: int
    name: str
    description: str
    category: str | None
    version: int
    content_hash: str
    allowed_tools: tuple[str, ...]
    has_scripts: bool
    file_count: int
    total_bytes: int


@dataclass(frozen=True, slots=True)
class ResolvedRunSkill:
    skill_id: int
    owner_id: int
    name: str
    description: str
    category: str | None
    version: int
    content_hash: str
    package_artifact_id: str
    manifest: tuple[dict[str, Any], ...]
    allowed_tools: tuple[str, ...]
    has_scripts: bool
    mounted: bool
    version_record: SkillVersion


async def agent_skill_ids(db: AsyncSession, agent_id: int) -> list[int]:
    return list((await db.scalars(select(AgentSkill.skill_id).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all())


async def has_active_agent_skills(db: AsyncSession, agent_id: int) -> bool:
    return await db.scalar(select(AgentSkill.id).where(AgentSkill.agent_id == agent_id).limit(1)) is not None


async def _load_selectable_skills(db: AsyncSession, skill_ids: Sequence[int], actor_id: int, *, lock: bool = False) -> list[Skill]:
    ordered = list(skill_ids)
    if len(ordered) != len(set(ordered)):
        raise CustomException(status_code=400, custom_code=10005, detail="不能重复关联相同的 Skill")
    if not ordered:
        return []
    statement = select(Skill).where(Skill.id.in_(ordered))
    if lock:
        statement = statement.with_for_update()
    rows = list((await db.scalars(statement)).all())
    by_id = {item.id: item for item in rows}
    if len(by_id) != len(ordered):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在或不可用")
    selected = [by_id[sid] for sid in ordered]
    for item in selected:
        if (
            item.is_deleted != 0
            or not item.enabled
            or item.current_version < 1
            or (item.owner_id != actor_id and item.visibility != Visibility.PUBLIC)
        ):
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在或不可用")
    if len({item.name for item in selected}) != len(selected):
        raise CustomException(status_code=409, custom_code=10005, detail="关联的 Skill 名称冲突")
    return selected


async def validate_agent_skills(
    db: AsyncSession,
    skill_ids: Sequence[int],
    actor_id: int,
    *,
    lock: bool = False,
) -> list[tuple[int, int]]:
    """校验待绑定 Skill 的可见性与发布版本，返回 (skill_id, pinned_version) 列表。"""
    selected = await _load_selectable_skills(db, skill_ids, actor_id, lock=lock)
    if not selected:
        return []
    pairs = [(item.id, item.current_version) for item in selected]
    existing_pairs = set(
        (
            await db.execute(
                select(SkillVersion.skill_id, SkillVersion.version).where(
                    tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)
                )
            )
        ).all()
    )
    if len(existing_pairs) != len(pairs):
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 发布版本不可用")
    return pairs


async def replace_agent_skills(db: AsyncSession, agent_id: int, bindings: Sequence[tuple[int, int]]) -> None:
    """在既有事务中替换 Agent 绑定的 Skill 固定版本列表。"""
    await db.execute(delete(AgentSkill).where(AgentSkill.agent_id == agent_id))
    if bindings:
        db.add_all(
            [
                AgentSkill(agent_id=agent_id, skill_id=skill_id, skill_version=version, is_deleted=0, status=1)
                for skill_id, version in bindings
            ]
        )


async def list_authorized_agent_skill_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    limit_per_agent: int = 16,
) -> dict[int, list[str]]:
    """批量获取工作区成员名册中当前用户有权使用的 Skill 摘要。"""
    unique_agents = list(dict.fromkeys(agent_ids))
    if not unique_agents:
        return {}
    rows = (
        await db.execute(
            select(AgentSkill.agent_id, Skill.name, Skill.description)
            .join(Skill, Skill.id == AgentSkill.skill_id)
            .where(
                AgentSkill.agent_id.in_(unique_agents),
                Skill.is_deleted == 0,
                Skill.enabled.is_(True),
                Skill.current_version >= 1,
                or_(Skill.owner_id == actor_id, Skill.visibility == Visibility.PUBLIC),
            )
            .order_by(AgentSkill.agent_id, Skill.id)
        )
    ).all()
    summaries: dict[int, list[str]] = {}
    for aid, name, desc in rows:
        bucket = summaries.setdefault(aid, [])
        if len(bucket) >= limit_per_agent:
            continue
        bucket.append(f"{name}: {(desc or '')[:100]}")
    return summaries


async def snapshot_run_skills(
    db: AsyncSession,
    run_id: str,
    agent_id: int | None,
    owner_id: int,
    *,
    extra_skill_ids: Sequence[int] = (),
) -> None:
    """在创建 Run 的事务中批量固定 Agent 绑定与本轮临时挂载的 Skill 版本。"""
    agent_rows = (
        list((await db.scalars(select(AgentSkill).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all())
        if agent_id is not None
        else []
    )
    extra_list = list(extra_skill_ids)
    if len(extra_list) != len(set(extra_list)):
        raise CustomException(status_code=400, custom_code=10005, detail="不能重复挂载相同的 Skill")
    pinned_by_id = {row.skill_id: row.skill_version for row in agent_rows}
    ordered_ids = [row.skill_id for row in agent_rows] + [sid for sid in extra_list if sid not in pinned_by_id]
    if not ordered_ids:
        return
    selected = await _load_selectable_skills(db, ordered_ids, owner_id)
    by_id = {item.id: item for item in selected}
    pairs: list[tuple[int, int]] = []
    for skill_id in ordered_ids:
        item = by_id[skill_id]
        version_num = pinned_by_id.get(skill_id, item.current_version)
        if version_num < 1:
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 尚未发布可用版本")
        pairs.append((skill_id, version_num))
    existing_pairs = set(
        (
            await db.execute(
                select(SkillVersion.skill_id, SkillVersion.version).where(
                    tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs)
                )
            )
        ).all()
    )
    if len(existing_pairs) != len(pairs):
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 发布版本不可用")
    db.add_all(
        [
            RunSkill(run_id=run_id, skill_id=skill_id, skill_version=version_num, is_deleted=0, status=1)
            for skill_id, version_num in pairs
        ]
    )


async def load_run_mounted_summaries(db: AsyncSession, run_id: str, owner_id: int) -> list[MountedSkillSummary]:
    """L1 极速发现查询：单条标量 OUTER JOIN 仅拉取元数据列，零正文、零 YAML 解析、零存储 IO。"""
    rows = (
        await db.execute(
            select(
                RunSkill.skill_id,
                RunSkill.skill_version,
                Skill.owner_id,
                Skill.name,
                Skill.description,
                Skill.category,
                Skill.is_deleted,
                Skill.enabled,
                Skill.visibility,
                SkillVersion.version,
                SkillVersion.content_hash,
                SkillVersion.allowed_tools,
                SkillVersion.has_scripts,
                SkillVersion.file_count,
                SkillVersion.total_bytes,
            )
            .outerjoin(Skill, Skill.id == RunSkill.skill_id)
            .outerjoin(
                SkillVersion,
                (SkillVersion.skill_id == RunSkill.skill_id) & (SkillVersion.version == RunSkill.skill_version),
            )
            .where(RunSkill.run_id == run_id)
            .order_by(RunSkill.id)
        )
    ).all()
    if not rows:
        return []
    summaries: list[MountedSkillSummary] = []
    seen_names: set[str] = set()
    for (
        sid,
        _pinned_ver,
        s_owner,
        s_name,
        s_desc,
        s_cat,
        s_del,
        s_enabled,
        s_vis,
        ver,
        c_hash,
        allowed,
        has_scripts,
        f_cnt,
        t_bytes,
    ) in rows:
        if s_name is None or ver is None:
            raise CustomException(status_code=409, custom_code=10005, detail="Skill 版本不可用")
        if s_del != 0 or not s_enabled or (s_owner != owner_id and s_vis != Visibility.PUBLIC):
            raise CustomException(status_code=404, custom_code=10002, detail="Skill 授权已失效或不可用")
        if s_name in seen_names:
            raise CustomException(status_code=409, custom_code=10005, detail="关联的 Skill 名称冲突")
        seen_names.add(s_name)
        summaries.append(
            MountedSkillSummary(
                skill_id=sid,
                owner_id=s_owner,
                name=s_name,
                description=s_desc,
                category=s_cat,
                version=ver,
                content_hash=c_hash,
                allowed_tools=tuple(str(x) for x in (allowed or ())),
                has_scripts=bool(has_scripts),
                file_count=int(f_cnt or 0),
                total_bytes=int(t_bytes or 0),
            )
        )
    return summaries


async def has_unmounted_visible_skills(db: AsyncSession, run_id: str, owner_id: int) -> bool:
    """检查是否存在尚未挂载的可见已发布 Skill（LIMIT 1 零全表计数）。"""
    mounted_ids = select(RunSkill.skill_id).where(RunSkill.run_id == run_id)
    hit = await db.scalar(
        select(Skill.id)
        .where(
            Skill.is_deleted == 0,
            Skill.enabled.is_(True),
            Skill.current_version >= 1,
            or_(Skill.owner_id == owner_id, Skill.visibility == Visibility.PUBLIC),
            Skill.id.not_in(mounted_ids),
        )
        .limit(1)
    )
    return hit is not None


async def has_accessible_skill_scripts(db: AsyncSession, run_id: str, owner_id: int) -> bool:
    """检查当前运行挂载或可见的已发布 Skill 中是否存在可执行脚本（支持动态激活执行）。"""
    mounted_hit = await db.scalar(
        select(SkillVersion.id)
        .join(
            RunSkill,
            (RunSkill.skill_id == SkillVersion.skill_id) & (RunSkill.skill_version == SkillVersion.version),
        )
        .join(Skill, Skill.id == SkillVersion.skill_id)
        .where(
            RunSkill.run_id == run_id,
            SkillVersion.has_scripts.is_(True),
            Skill.is_deleted == 0,
            Skill.enabled.is_(True),
            or_(Skill.owner_id == owner_id, Skill.visibility == Visibility.PUBLIC),
        )
        .limit(1)
    )
    if mounted_hit is not None:
        return True
    visible_hit = await db.scalar(
        select(SkillVersion.id)
        .join(
            Skill,
            (Skill.id == SkillVersion.skill_id) & (Skill.current_version == SkillVersion.version),
        )
        .where(
            SkillVersion.has_scripts.is_(True),
            Skill.is_deleted == 0,
            Skill.enabled.is_(True),
            Skill.current_version >= 1,
            or_(Skill.owner_id == owner_id, Skill.visibility == Visibility.PUBLIC),
        )
        .limit(1)
    )
    return visible_hit is not None


async def resolve_run_skill(db: AsyncSession, run_id: str, actor_id: int, selector: str | int) -> ResolvedRunSkill:
    """按确定性优先级（本轮挂载 > 本人私有 > 他人公开）实时鉴权解析目标 Skill 与固定版本。"""
    item: Skill | None = None
    pinned_version: int | None = None

    if isinstance(selector, int) or (isinstance(selector, str) and selector.strip().isdigit()):
        target_id = int(selector)
        item = await db.scalar(
            select(Skill).where(
                Skill.id == target_id,
                Skill.is_deleted == 0,
                Skill.enabled.is_(True),
                Skill.current_version >= 1,
                or_(Skill.owner_id == actor_id, Skill.visibility == Visibility.PUBLIC),
            )
        )
        if item is not None:
            pinned_version = await db.scalar(
                select(RunSkill.skill_version).where(RunSkill.run_id == run_id, RunSkill.skill_id == item.id).limit(1)
            )
    else:
        target_name = str(selector).strip()
        if not target_name:
            raise ValueError("请指定有效的 Skill 名称或 ID")
        mounted_row = (
            await db.execute(
                select(Skill, RunSkill.skill_version)
                .join(RunSkill, RunSkill.skill_id == Skill.id)
                .where(
                    RunSkill.run_id == run_id,
                    Skill.name == target_name,
                    Skill.is_deleted == 0,
                    Skill.enabled.is_(True),
                    or_(Skill.owner_id == actor_id, Skill.visibility == Visibility.PUBLIC),
                )
                .limit(1)
            )
        ).first()
        if mounted_row is not None:
            item, pinned_version = mounted_row[0], int(mounted_row[1])
        else:
            own_match = await db.scalar(
                select(Skill).where(
                    Skill.owner_id == actor_id,
                    Skill.name == target_name,
                    Skill.is_deleted == 0,
                    Skill.enabled.is_(True),
                    Skill.current_version >= 1,
                )
            )
            if own_match is not None:
                item = own_match
            else:
                public_matches = list(
                    (
                        await db.scalars(
                            select(Skill)
                            .where(
                                Skill.name == target_name,
                                Skill.visibility == Visibility.PUBLIC,
                                Skill.is_deleted == 0,
                                Skill.enabled.is_(True),
                                Skill.current_version >= 1,
                            )
                            .order_by(Skill.id.desc())
                            .limit(5)
                        )
                    ).all()
                )
                if len(public_matches) > 1:
                    choices = "、".join(f"id={m.id}（{m.description[:40]}）" for m in public_matches)
                    raise ValueError(f"存在多个同名公开 Skill '{target_name}'，请改用 skill_id 精确指定：{choices}")
                if len(public_matches) == 1:
                    item = public_matches[0]

    if item is None:
        raise PermissionError("Skill 授权已失效或不可用")

    mounted = pinned_version is not None
    version_num = pinned_version if pinned_version is not None else item.current_version
    version = await db.scalar(select(SkillVersion).where(SkillVersion.skill_id == item.id, SkillVersion.version == version_num))
    if version is None:
        raise PermissionError("Skill 发布版本不可用")

    return ResolvedRunSkill(
        skill_id=item.id,
        owner_id=item.owner_id,
        name=item.name,
        description=item.description,
        category=item.category,
        version=version.version,
        content_hash=version.content_hash,
        package_artifact_id=version.package_artifact_id,
        manifest=tuple(dict(entry) for entry in (version.manifest or ()) if isinstance(entry, dict)),
        allowed_tools=tuple(str(x) for x in (version.allowed_tools or ())),
        has_scripts=bool(version.has_scripts),
        mounted=mounted,
        version_record=version,
    )


async def pin_dynamic_run_skill(db: AsyncSession, run_id: str, skill_id: int, skill_version: int) -> None:
    """动态激活 Skill 后在 RunSkill 中幂等固定版本，保障中断恢复与跨进程一致性。"""
    existing = await db.scalar(select(RunSkill.id).where(RunSkill.run_id == run_id, RunSkill.skill_id == skill_id).limit(1))
    if existing is not None:
        return
    try:
        async with db.begin_nested():
            db.add(RunSkill(run_id=run_id, skill_id=skill_id, skill_version=skill_version, is_deleted=0, status=1))
            await db.flush()
    except IntegrityError:
        return


async def can_access_skill_result_source(db: AsyncSession, owner_id: int, skill_id: Any) -> bool:
    """供 artifacts 域注册回调使用的实时 Skill 授权检查，避免 artifacts 导入 Skill 模型。"""
    if type(skill_id) is not int:
        return False
    skill = await db.get(Skill, skill_id, populate_existing=True)
    return (
        skill is not None
        and skill.is_deleted == 0
        and skill.enabled
        and (skill.owner_id == owner_id or skill.visibility == Visibility.PUBLIC)
    )


async def load_sandbox_skill_manifest(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int,
    activated_skill_ids: Sequence[int] = (),
    settings: AppSettings | None = None,
) -> list[SandboxSkillFileSpec]:
    """L3 沙箱懒水合清单：仅返回轻量 SHA-256 描述符，沙箱命中缓存时 0 磁盘/S3 读取。

    覆盖本轮挂载（RunSkill）与动态激活（activated_skill_ids）的全部有效技能；
    同一技能多文件并发未命中时通过单技能 asyncio.Lock 合并为最多 1 次 ZIP 读取与解压。
    """
    active_settings = settings if settings is not None else AppSettings()
    async with sessions() as db:
        mounted_rows = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run_id).order_by(RunSkill.id))).all())
        pinned_by_id = {row.skill_id: row.skill_version for row in mounted_rows}
        ordered_ids = [row.skill_id for row in mounted_rows]
        for sid in activated_skill_ids:
            if sid not in pinned_by_id and sid not in ordered_ids:
                ordered_ids.append(sid)
        if not ordered_ids:
            return []

        skills = list(
            (
                await db.scalars(
                    select(Skill).where(
                        Skill.id.in_(ordered_ids),
                        Skill.is_deleted == 0,
                        Skill.enabled.is_(True),
                        Skill.current_version >= 1,
                        or_(Skill.owner_id == owner_id, Skill.visibility == Visibility.PUBLIC),
                    )
                )
            ).all()
        )
        by_id = {item.id: item for item in skills}
        target_pairs: list[tuple[Skill, int]] = []
        seen_names: set[str] = set()
        for sid in ordered_ids:
            item = by_id.get(sid)
            if item is None or item.name in seen_names:
                continue
            seen_names.add(item.name)
            target_pairs.append((item, pinned_by_id.get(sid, item.current_version)))
        if not target_pairs:
            return []

        versions = list(
            (
                await db.scalars(
                    select(SkillVersion).where(
                        tuple_(SkillVersion.skill_id, SkillVersion.version).in_([(s.id, v) for s, v in target_pairs])
                    )
                )
            ).all()
        )
        version_map = {(v.skill_id, v.version): v for v in versions}

    specs: list[SandboxSkillFileSpec] = []
    for skill, version_num in target_pairs:
        version = version_map.get((skill.id, version_num))
        if version is None:
            continue
        # 仅锁定本轮水合内该单个 Skill 的本地解包，避免 asyncio.gather 并发读同包多文件时重复下载 ZIP。
        skill_lock = asyncio.Lock()
        cached_dir_box: list[Path] = []

        async def _ensure_dir(
            _owner_id: int = skill.owner_id,
            _version: SkillVersion = version,
            _lock: asyncio.Lock = skill_lock,
            _box: list[Path] = cached_dir_box,
        ) -> Path:
            if _box:
                return _box[0]
            async with _lock:
                if _box:
                    return _box[0]
                async with sessions() as fetch_db:
                    resolved = await ensure_version_package_dir(
                        fetch_db,
                        _owner_id,
                        _version,
                        sandbox_storage_dir=active_settings.script_sandbox.storage_dir,
                        artifact_settings=active_settings.artifact,
                    )
                _box.append(resolved)
                return resolved

        for entry in version.manifest or ():
            if not isinstance(entry, dict) or not entry.get("path"):
                continue
            rel = str(entry["path"])
            sha = str(entry.get("sha256") or "")
            byte_size = int(entry.get("bytes") or 0)

            async def _read_file(_ensure=_ensure_dir, _rel: str = rel) -> bytes:
                pkg_dir = await _ensure()
                return await asyncio.to_thread(read_cached_file_bytes, pkg_dir, _rel)

            specs.append(
                SandboxSkillFileSpec(
                    rel_path=f"skills/{skill.name}/{rel}",
                    sha256=sha,
                    byte_size=byte_size,
                    read_bytes=_read_file,
                )
            )
    return specs
