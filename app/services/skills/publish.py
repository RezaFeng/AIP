# -*- coding: utf-8 -*-
"""Skill 工作区草稿编辑、校验、原子发布与脚本试运行事务服务。"""

import asyncio
import hashlib
import json
import zipfile
from contextlib import asynccontextmanager
from pathlib import PurePosixPath

import yaml
from jsonschema import Draft202012Validator, ValidationError
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.settings import ArtifactStorageSettings, RunRuntimeSettings, ScriptSandboxSettings
from app.core.enums.common import Visibility
from app.core.enums.tool import ToolEnvironmentState, ToolKind, ToolLeaseKind
from app.models.skill import Skill, SkillVersion
from app.models.skill import SkillDraft, SkillScript, SkillVersionFile
from app.models.skill import SkillTemplate
from app.models.tool import UserTool, UserToolVersion
from app.schemas.skill_package import SkillDraftUpdateIn
from app.services.artifacts.store import ArtifactValidationError
from app.services.auth.identity import audit
from app.services.tools.sandbox.provider import SandboxProvider
from app.services.tools.sandbox.script_runner import run_script
from app.services.skills.access import get_owned_skill
from app.services.skills.packages import (
    MAX_PACKAGE_BYTES,
    check_entries,
    check_quota,
    cleanup_resources,
    draft_texts,
    execution_config,
    file_kind,
    package_digest,
    read_resource,
    replace_draft,
    script_fields,
    store_resource,
    unpack_package,
    validate_draft,
    version_entries,
)
from app.services.skills.reports import validate_fields_schema
from app.services.skills.service import package_path, validate_package
from app.services.tools.sandbox.script_runner import (
    environment_output,
    initial_environment_fields,
    pin_script_image,
    require_script_environment,
)
from app.services.tools.execution import ToolCapacityError, tool_execution_slot


@asynccontextmanager
async def resource_transaction(db: AsyncSession, owner_id: int):
    """统一处理草稿资源配额、事务与失败后的本地或对象存储清理。"""
    saved = []
    try:
        yield saved
        await check_quota(db, owner_id, saved)
        db.add_all([item for item, _ in saved])
        await db.commit()
    except BaseException as exc:
        await db.rollback()
        await cleanup_resources(saved)
        if isinstance(exc, (ValueError, yaml.YAMLError, zipfile.BadZipFile, ArtifactValidationError)):
            raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
        if isinstance(exc, IntegrityError):
            raise CustomException(status_code=409, custom_code=10005, detail="文件包名称或草稿版本冲突，请刷新") from None
        raise


async def get_owned_draft(db: AsyncSession, skill_id: int, owner_id: int, expected_revision: int | None = None) -> tuple[Skill, SkillDraft]:
    """读取所有者工作区并在处理正文前检查预期修订号。"""
    item = await get_owned_skill(db, skill_id, owner_id)
    draft = await db.scalar(select(SkillDraft).where(SkillDraft.skill_id == skill_id))
    if draft is None:
        raise CustomException(status_code=404, custom_code=10002, detail="草稿不存在，请先创建工作区草稿")
    if expected_revision is not None and draft.revision != expected_revision:
        raise CustomException(status_code=409, custom_code=10005, detail="Skill 草稿已变化，请刷新后比较修改")
    return item, draft


async def _create_package_records(db: AsyncSession, owner_id: int, files: dict[str, bytes]) -> Skill:
    """创建尚未发布的私有 Skill，初始资源只属于草稿。"""
    name, description, _, _ = validate_package(
        {
            "SKILL.md": files.get("SKILL.md", b"").decode("utf-8"),
        },
    )
    async with resource_transaction(db, owner_id) as saved:
        item = Skill(
            owner_id=owner_id,
            name=name,
            description=description,
            visibility=Visibility.PRIVATE,
            enabled=False,
            current_version=0,
            status=1,
            is_deleted=0,
        )
        db.add(item)
        await db.flush()
        entries = {path: await store_resource(db, owner_id, path, data, saved) for path, data in files.items()}
        check_entries(entries)
        db.add(
            SkillDraft(
                skill_id=item.id,
                revision=1,
                base_version=0,
                files=entries,
                settings={
                    "category": None,
                    "visibility": Visibility.PRIVATE,
                    "enabled": True,
                },
            ),
        )
        audit(db, "skill.draft_created", actor_id=owner_id, target_id=item.id)
    return item


async def create_skill_package(db: AsyncSession, owner_id: int, name: str, description: str) -> Skill:
    """使用标准入口文件创建未发布草稿。"""
    text = (
        "---\n"
        + yaml.safe_dump(
            {
                "name": name,
                "description": description,
            },
            allow_unicode=True,
        )
        + "---\n\n# 执行步骤\n\n"
    )
    try:
        return await _create_package_records(db, owner_id, {"SKILL.md": text.encode()})
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None


async def import_skill_package(db: AsyncSession, owner_id: int, raw_zip: bytes) -> Skill:
    """导入完整 ZIP 到新 Skill 私有草稿。"""
    try:
        files = unpack_package(raw_zip[: MAX_PACKAGE_BYTES + 1] if len(raw_zip) > MAX_PACKAGE_BYTES else raw_zip)
        return await _create_package_records(db, owner_id, files)
    except (ValueError, zipfile.BadZipFile, yaml.YAMLError) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None


async def start_skill_draft(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    *,
    from_version: int | None = None,
    expected_revision: int | None = None,
) -> SkillDraft:
    """打开或从指定发布版本恢复草稿。"""
    item = await get_owned_skill(db, skill_id, owner_id)
    draft = await db.scalar(select(SkillDraft).where(SkillDraft.skill_id == skill_id))
    if draft is not None and from_version is None:
        return draft
    if draft is not None and draft.revision != expected_revision:
        raise CustomException(status_code=409, custom_code=10005, detail="恢复版本前须确认当前草稿修订号")
    async with resource_transaction(db, owner_id) as saved:
        files = await version_entries(db, item, from_version or item.current_version, saved)
        if draft is None:
            draft = SkillDraft(
                skill_id=skill_id,
                revision=1,
                base_version=item.current_version,
                files=files,
                settings={
                    "category": item.category,
                    "visibility": item.visibility,
                    "enabled": item.enabled,
                },
            )
            db.add(draft)
        else:
            await replace_draft(db, draft, files, expected_revision)
            draft.base_version = item.current_version
    await db.refresh(draft)
    return draft


async def save_skill_draft(db: AsyncSession, skill_id: int, owner_id: int, body: SkillDraftUpdateIn) -> SkillDraft:
    """按预期修订号保存草稿文本变更、重命名、删除与发布设置。"""
    _, draft = await get_owned_draft(db, skill_id, owner_id, body.expected_revision)
    async with resource_transaction(db, owner_id) as saved:
        files = dict(draft.files)
        for path in body.delete_paths:
            files.pop(package_path(path), None)
        for old, new in body.renames.items():
            old, new = package_path(old), package_path(new)
            if old == "SKILL.md" or old not in files or (new != old and new in files):
                raise ValueError("重命名目标已存在、源不存在或试图移动核心文件")
            if PurePosixPath(old).suffix.lower() != PurePosixPath(new).suffix.lower():
                raise ValueError("重命名须保留文件扩展名，修改文件类型请重新上传")
            files[new] = dict(files.pop(old))
            files[new]["kind"] = file_kind(new)
        for path, text in body.files.items():
            clean = package_path(path)
            data = text.encode()
            if files.get(clean, {}).get("sha256") != hashlib.sha256(data).hexdigest():
                files[clean] = await store_resource(db, owner_id, clean, data, saved)
        settings = {
            **draft.settings,
            **body.model_dump(exclude_unset=True, include={"category", "visibility", "enabled"}),
        }
        if settings.get("visibility") is None or settings.get("enabled") is None:
            raise ValueError("可见性和启用设置不能为空")
        await replace_draft(db, draft, files, body.expected_revision, settings)
    await db.refresh(draft)
    return draft


async def upload_draft_files(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    expected_revision: int,
    names: list[str],
    payloads: list[bytes],
) -> SkillDraft:
    """批量校验并替换草稿内指定路径的文件。"""
    _, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    async with resource_transaction(db, owner_id) as saved:
        if not isinstance(names, list) or len(names) != len(payloads) or not 1 <= len(payloads) <= 128:
            raise ValueError("文件与逻辑路径必须一一对应，最多 128 个")
        if any(not isinstance(name, str) for name in names) or len(set(names)) != len(names):
            raise ValueError("本次上传包含重复路径")
        entries = dict(draft.files)
        for path, raw in zip(names, payloads):
            clean = package_path(path)
            entries[clean] = await store_resource(db, owner_id, clean, raw, saved)
        await replace_draft(db, draft, entries, expected_revision)
    await db.refresh(draft)
    return draft


async def replace_draft_package(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    expected_revision: int,
    raw_zip: bytes,
) -> SkillDraft:
    """将完整 ZIP 原子替换到现有草稿。"""
    _, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    async with resource_transaction(db, owner_id) as saved:
        resources = unpack_package(raw_zip)
        entries = {path: await store_resource(db, owner_id, path, data, saved) for path, data in resources.items()}
        await replace_draft(db, draft, entries, expected_revision)
    await db.refresh(draft)
    return draft


async def validate_skill_draft(db: AsyncSession, skill_id: int, owner_id: int, expected_revision: int) -> dict:
    """校验结构、资源引用、模板与脚本验证状态。"""
    item, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    try:
        return await validate_draft(db, item, draft)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None


async def publish_skill_draft(db: AsyncSession, skill_id: int, owner_id: int, expected_revision: int) -> Skill:
    """在单一事务内校验并发布完整文件包、模板映射与脚本绑定。"""
    item, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    async with resource_transaction(db, owner_id):
        report = await validate_draft(db, item, draft)
        if not report["valid"]:
            raise CustomException(status_code=409, custom_code=10005, detail="发布校验未通过：" + "；".join(report["errors"]))
        texts = await draft_texts(db, item, draft.files)
        name, description, _, _ = validate_package({"SKILL.md": texts["SKILL.md"]})
        next_version = draft.base_version + 1
        result = await db.execute(
            update(Skill)
            .where(Skill.id == skill_id, Skill.current_version == draft.base_version, Skill.is_deleted == 0)
            .values(**draft.settings, name=name, description=description, current_version=next_version)
            .execution_options(synchronize_session=False),
        )
        if result.rowcount != 1:
            raise CustomException(status_code=409, custom_code=10005, detail="已发布版本发生变化，请基于最新版创建草稿")
        await replace_draft(db, draft, draft.files, expected_revision)
        draft.base_version = next_version
        manifest = [dict(entry, path=path, package_file=True) for path, entry in sorted(draft.files.items())]
        for path, entry in draft.files.items():
            db.add(SkillVersionFile(skill_id=skill_id, skill_version=next_version, path=path, artifact_id=entry["artifact_id"], sha256=entry["sha256"]))
        for path, schema_path in report["config"].get("templates", {}).items():
            entry = draft.files[path]
            schema = validate_fields_schema(json.loads(texts[schema_path]))
            manifest.append(
                {
                    "path": path,
                    "filename": PurePosixPath(path).name,
                    "bytes": entry["bytes"],
                    "sha256": entry["sha256"],
                    "report_template": True,
                    "template_key": path.casefold(),
                    "artifact_id": entry["artifact_id"],
                    "fields_schema": schema,
                },
            )
            db.add(
                SkillTemplate(
                    skill_id=skill_id,
                    skill_version=next_version,
                    template_key=path.casefold(),
                    artifact_id=entry["artifact_id"],
                    fields_schema=schema,
                ),
            )
        bindings = list(await db.scalars(select(SkillScript).where(SkillScript.skill_id == skill_id, SkillScript.package_hash == report["content_hash"])))
        for binding in bindings:
            tool = await db.get(UserTool, binding.tool_id)
            tool.visibility, tool.enabled = draft.settings["visibility"], True
        db.add(
            SkillVersion(
                skill_id=skill_id,
                version=next_version,
                files=texts,
                manifest=manifest,
                content_hash=report["content_hash"],
                status=1,
                is_deleted=0,
            ),
        )
        audit(db, "skill.package_published", actor_id=owner_id, target_id=skill_id)
    await db.refresh(item)
    return item


async def _script_binding(db: AsyncSession, item: Skill, draft: SkillDraft, path: str) -> tuple[SkillScript, UserToolVersion]:
    """为精确包摘要创建内部 Tool，复用既有依赖准备队列和试运行状态。"""
    texts = await draft_texts(db, item, draft.files)
    config = execution_config(texts)
    if path not in config["scripts"]:
        raise ValueError("脚本未在 y-point.yaml 中登记")
    fields = script_fields(path, config["scripts"][path], texts)
    digest = package_digest(draft.files)
    binding = await db.scalar(select(SkillScript).where(SkillScript.skill_id == item.id, SkillScript.package_hash == digest, SkillScript.path == path))
    if binding:
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == binding.tool_id, UserToolVersion.version == binding.tool_version))
        return binding, version
    tool = UserTool(
        skill_id=item.id,
        owner_id=item.owner_id,
        name=f"skill_{item.id}_{digest[:16]}_{hashlib.sha256(path.encode()).hexdigest()[:8]}",
        description=f"{item.name}: {path}",
        kind=ToolKind.SCRIPT,
        visibility=Visibility.PRIVATE,
        enabled=False,
        current_version=1,
        is_deleted=0,
        status=1,
    )
    db.add(tool)
    await db.flush()
    requires_approval = fields.pop("requires_approval")
    effect = fields.pop("effect")
    version = UserToolVersion(
        tool_id=tool.id,
        version=1,
        content_hash=digest,
        effect=effect,
        requires_approval=requires_approval,
        verified=False,
        is_deleted=0,
        status=1,
        **initial_environment_fields(fields["requirements"]),
        **fields,
    )
    binding = SkillScript(skill_id=item.id, package_hash=digest, path=path, tool_id=tool.id, tool_version=1)
    db.add_all([version, binding])
    await db.commit()
    return binding, version


async def prepare_draft_script(db: AsyncSession, skill_id: int, owner_id: int, expected_revision: int, path: str) -> dict:
    """将草稿脚本接入依赖准备队列。"""
    item, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    try:
        binding, version = await _script_binding(db, item, draft, path)
        if version.environment_state == ToolEnvironmentState.FAILED:
            for key, value in initial_environment_fields(version.requirements).items():
                setattr(version, key, value)
            await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="脚本准备状态已变化，请刷新后重试") from None
    except (ValueError, yaml.YAMLError) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail=str(exc)) from None
    return {
        "path": binding.path,
        "environment": environment_output(version),
        "verified": version.verified,
    }


async def test_draft_script(
    db: AsyncSession,
    skill_id: int,
    owner_id: int,
    expected_revision: int,
    path: str,
    arguments: dict,
    *,
    settings: ScriptSandboxSettings | None = None,
    run_settings: RunRuntimeSettings | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
    sandbox_provider: SandboxProvider | None = None,
) -> dict:
    active = settings or ScriptSandboxSettings()
    item, draft = await get_owned_draft(db, skill_id, owner_id, expected_revision)
    try:
        binding, version = await _script_binding(db, item, draft, path)
        Draft202012Validator(version.input_schema).validate(arguments)
        await pin_script_image(db, version, settings=active)
        environment = await require_script_environment(version, settings=active)
        resources = {entry_path: await read_resource(db, item.owner_id, entry, settings=artifact_settings) for entry_path, entry in draft.files.items()}
        sessions = async_sessionmaker(db.bind, expire_on_commit=False)
        timeout = active.test_timeout_seconds
        async with tool_execution_slot(sessions, owner_id, None, ToolLeaseKind.CALL, timeout, settings=run_settings):
            result = await asyncio.wait_for(
                run_script(
                    version.script_language,
                    version.source_code,
                    arguments,
                    timeout,
                    environment=environment,
                    package_files=resources,
                    entrypoint=path,
                    settings=active,
                    sandbox_provider=sandbox_provider,
                ),
                timeout=timeout,
            )
        await db.refresh(draft)
        if draft.revision != expected_revision or package_digest(draft.files) != binding.package_hash:
            raise CustomException(status_code=409, custom_code=10005, detail="试运行期间草稿已变化，结果不作为新版验证")
        version.verified = True
        audit(db, "skill.script_tested", actor_id=owner_id, target_id=skill_id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="脚本准备状态已变化，请刷新后重试") from None
    except ToolCapacityError as exc:
        raise CustomException(status_code=429, custom_code=10005, detail=str(exc)) from None
    except (ValueError, ValidationError, OSError, TimeoutError, yaml.YAMLError) as exc:
        raise CustomException(status_code=400, custom_code=10006, detail="脚本试运行失败或配置未就绪：" + str(exc)[:200]) from None
    return {
        "path": path,
        "result": result,
        "verified": True,
    }
