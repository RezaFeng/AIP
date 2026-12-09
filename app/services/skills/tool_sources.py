from collections.abc import Mapping, Sequence
import json
from typing import Annotated, Any

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from sqlalchemy import func, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolFeedbackFailure, ToolKind
from app.models.run import AgentRun
from app.models.skill import RunSkill, Skill, SkillScript, SkillVersion
from app.models.tool import UserTool, UserToolVersion
from app.services.skills.package_runtime import (
    load_run_skill_files,
    load_run_skill_package_bytes,
    managed_script_resources,
    package_instructions,
    run_skill_script_resources,
    unmanaged_skill_scripts,
)
from app.services.skills.service import parse_skill_frontmatter
from app.services.tools.builtin.tool_results import deliver_script_result, register_result_producer_check
from app.services.tools.execution import ScriptInputToolError, effective_tool_timeout, extract_tool_runtime
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    register_skill_context_provider,
    register_tool_source,
    supports_tools,
)
from app.services.sandbox.script_runner import ScriptInputRejected, run_script
from app.services.sandbox.sessions import register_sandbox_skill_package_loader
from app.services.tools.user_tools import register_managed_script_resource_resolver

_SEARCH_SKILLS_ENTRY = ToolCatalogEntry(
    model_name="search_skills",
    display_name="检索可用技能",
    description="按关键词检索当前用户可见的已发布 Skill 目录",
    tier="system",
    prompt_group="progressive_loading",
)
_LOAD_SKILL_ENTRY = ToolCatalogEntry(
    model_name="load_skill",
    display_name="加载技能说明",
    description="按需加载指定 Skill 的完整说明与文件清单",
    tier="system",
    prompt_group="progressive_loading",
)
_RUN_SKILL_SCRIPT_ENTRY = ToolCatalogEntry(
    model_name="run_skill_script",
    display_name="运行技能脚本",
    description="在无网络只读沙箱中运行当前已授权 Skill 包内脚本",
    tier="system",
)


def compute_skill_allowed_tools(
    skill_files: Mapping[str, str],
    tools: Sequence[BaseTool],
    aliases: Mapping[str, str],
    raw_to_model: Mapping[str, str],
) -> dict[str, frozenset[str]]:
    authorized_names = {item.name for item in tools}
    result: dict[str, frozenset[str]] = {}
    for path, content in skill_files.items():
        if not path.endswith("/SKILL.md"):
            continue
        parts = path.split("/")
        if len(parts) < 4:
            continue
        skill_name = parts[2]
        try:
            frontmatter = parse_skill_frontmatter(content)
        except ValueError:
            continue
        if not frontmatter.allowed_tools:
            continue
        allowed: set[str] = set()
        for declared in frontmatter.allowed_tools:
            if declared in authorized_names:
                allowed.add(declared)
            elif declared in aliases and aliases[declared] in authorized_names:
                allowed.add(aliases[declared])
            elif declared in raw_to_model and raw_to_model[declared] in authorized_names:
                allowed.add(raw_to_model[declared])
        result[skill_name] = frozenset(allowed)
    return result


def _extract_skill_control_state(
    run_id: str,
    msg: Any,
    state: Mapping[str, Any] | None = None,
    skill_allowed_tools: Mapping[str, frozenset[str]] | None = None,
) -> dict[str, Any]:
    artifact = getattr(msg, "artifact", None)
    if not (isinstance(artifact, dict) and isinstance(artifact.get("skill_name"), str)):
        return {}
    skill_name = artifact["skill_name"]
    allowed_map = skill_allowed_tools or {}
    skill_allowed = allowed_map.get(skill_name)
    if skill_allowed is None:
        return {}
    existing: set[str] = set()
    raw = state.get("active_skill_state") if isinstance(state, Mapping) else None
    if isinstance(raw, dict) and raw.get("run_id") == run_id and isinstance(raw.get("allowed_tools"), list):
        existing.update(name for name in raw["allowed_tools"] if isinstance(name, str))
    existing.update(skill_allowed)
    return {
        "active_skill_state": {
            "run_id": run_id,
            "allowed_tools": sorted(existing),
        },
    }


async def run_unmanaged_skill_script_entries(db: AsyncSession, run_id: str) -> list[tuple[int, str]]:
    rows = list(await db.scalars(select(RunSkill).where(RunSkill.run_id == run_id).order_by(RunSkill.id)))
    if not rows:
        return []
    pairs = [(row.skill_id, row.skill_version) for row in rows]
    versions = list(await db.scalars(select(SkillVersion).where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs))))
    if not versions:
        return []
    hash_pairs = [(version.skill_id, version.content_hash) for version in versions]
    bindings = list(await db.scalars(select(SkillScript).where(tuple_(SkillScript.skill_id, SkillScript.package_hash).in_(hash_pairs))))
    managed_by_skill: dict[int, set[str]] = {}
    for binding in bindings:
        managed_by_skill.setdefault(binding.skill_id, set()).add(binding.path)
    entries: list[tuple[int, str]] = []
    for version in versions:
        for script_path in unmanaged_skill_scripts(version, managed_by_skill.get(version.skill_id, frozenset())):
            entries.append((version.skill_id, script_path))
    return entries


class SkillToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _SEARCH_SKILLS_ENTRY,
        _LOAD_SKILL_ENTRY,
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        mounted_count = await db.scalar(select(func.count(RunSkill.id)).where(RunSkill.run_id == run.id)) or 0
        mounted_ids = select(RunSkill.skill_id).where(RunSkill.run_id == run.id)
        extra_count = (
            await db.scalar(
                select(func.count(Skill.id)).where(
                    Skill.is_deleted == 0,
                    Skill.enabled.is_(True),
                    Skill.current_version >= 1,
                    or_(Skill.owner_id == run.owner_id, Skill.visibility == Visibility.PUBLIC),
                    Skill.id.not_in(mounted_ids),
                )
            )
            or 0
        )
        if not mounted_count and not extra_count:
            return ()

        def search_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "search_skills",
                description=(
                    "按关键词检索当前用户可见的已发布技能目录，返回各技能的 id、name、description、visibility、current_version 与 mounted 挂载状态。\n"
                    "调用时机：当特定专业规范、文档模板或工作流可能有助于当前任务且尚未在 <available_skills> 列出时调用；"
                    "命中后调用 load_skill 加载完整正文。若无相关技能，直接继续推进任务，无需在回复中提及本次检索。"
                ),
            )
            async def search_skills(
                query: Annotated[str, Field(default="", description="用于匹配技能名称或简介的关键词；留空字符串返回最新可用技能列表")] = "",
                limit: Annotated[int, Field(default=10, ge=1, le=50, description="最多返回的技能条目数（1 至 50，默认 10）")] = 10,
            ) -> str:
                bounded_limit = max(1, min(int(limit), 50))
                async with tool_ctx.sessions() as current_db:
                    await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    mounted = set(await current_db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == tool_ctx.run_id)))
                    stmt = select(Skill).where(
                        Skill.is_deleted == 0,
                        Skill.enabled.is_(True),
                        Skill.current_version >= 1,
                        or_(Skill.owner_id == tool_ctx.owner_id, Skill.visibility == Visibility.PUBLIC),
                    )
                    if query and query.strip():
                        pattern = f"%{query.strip()}%"
                        stmt = stmt.where(or_(Skill.name.ilike(pattern), Skill.description.ilike(pattern)))
                    items = list((await current_db.scalars(stmt.order_by(Skill.id.desc()).limit(bounded_limit))).all())
                return json.dumps(
                    {
                        "skills": [
                            {
                                "id": item.id,
                                "name": item.name,
                                "description": item.description,
                                "visibility": item.visibility,
                                "current_version": item.current_version,
                                "mounted": item.id in mounted,
                            }
                            for item in items
                        ]
                    },
                    ensure_ascii=False,
                )

            return search_skills

        def load_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "load_skill",
                description=(
                    "加载指定技能的完整操作指南（默认 SKILL.md）或包内其他文本参考文件（如 references/...，可用文件清单见返回结果的 files 字段）。\n"
                    "调用规范：当任务命中 <available_skills> 或 search_skills 发现的技能时优先调用并严格按其指令执行；"
                    "若本轮上下文已完整加载过同一技能正文则直接遵循，切勿重复加载。\n"
                    "分页与资产说明：offset 与 limit 按文本行号分页（默认起始行 0、单次最多 2000 行，区别于文件工具的字符分页）；"
                    "已挂载技能（mounted=True）的静态模板与资产会同步挂载至沙箱 /workspace/skills/<技能名>/ 供 execute_python 或 execute_bash 使用。"
                ),
                response_format="content_and_artifact",
            )
            async def load_skill(
                skill: Annotated[
                    str | int | None,
                    Field(default=None, description="技能名称（来自 <available_skills> 或 search_skills）或整数 ID；与 skill_id 二选一"),
                ] = None,
                skill_id: Annotated[int | None, Field(default=None, description="可选；技能整数 ID（与 skill 二选一，优先使用 skill 参数）")] = None,
                path: Annotated[
                    str,
                    Field(default="SKILL.md", description="技能包内相对文本文件路径，默认 SKILL.md，可按返回 files 字段读取其他参考文件"),
                ] = "SKILL.md",
                offset: Annotated[int, Field(default=0, ge=0, description="起始行号（从 0 开始，按行分页；续读时传入上次返回的 next_offset）")] = 0,
                limit: Annotated[int, Field(default=2000, ge=1, description="单次最多读取的行数（默认 2000 行）")] = 2000,
            ) -> tuple[str, dict[str, Any] | None]:
                selector = skill if skill is not None else skill_id
                if selector is None or (isinstance(selector, str) and not selector.strip()):
                    raise ToolException("请指定 skill 名称或 skill_id")
                cleaned_path = (path or "SKILL.md").strip().lstrip("/")
                async with tool_ctx.sessions() as current_db:
                    await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    if isinstance(selector, int) or (isinstance(selector, str) and selector.strip().isdigit()):
                        target_id = int(selector)
                        item = await current_db.scalar(
                            select(Skill).where(
                                Skill.id == target_id,
                                Skill.is_deleted == 0,
                                Skill.enabled.is_(True),
                                Skill.current_version >= 1,
                                or_(Skill.owner_id == tool_ctx.owner_id, Skill.visibility == Visibility.PUBLIC),
                            )
                        )
                    else:
                        target_name = str(selector).strip()
                        mounted_row = await current_db.scalar(
                            select(Skill)
                            .join(RunSkill, RunSkill.skill_id == Skill.id)
                            .where(
                                RunSkill.run_id == tool_ctx.run_id,
                                Skill.name == target_name,
                                Skill.is_deleted == 0,
                                Skill.enabled.is_(True),
                                or_(Skill.owner_id == tool_ctx.owner_id, Skill.visibility == Visibility.PUBLIC),
                            )
                            .limit(1)
                        )
                        if mounted_row is not None:
                            item = mounted_row
                        else:
                            item = await current_db.scalar(
                                select(Skill).where(
                                    Skill.name == target_name,
                                    Skill.is_deleted == 0,
                                    Skill.enabled.is_(True),
                                    Skill.current_version >= 1,
                                    or_(Skill.owner_id == tool_ctx.owner_id, Skill.visibility == Visibility.PUBLIC),
                                ).limit(1)
                            )
                    if item is None:
                        raise ToolException("Skill 授权已失效或不可用")
                    pinned = await current_db.scalar(
                        select(RunSkill).where(RunSkill.run_id == tool_ctx.run_id, RunSkill.skill_id == item.id).limit(1)
                    )
                    version_num = pinned.skill_version if pinned is not None else item.current_version
                    version = await current_db.scalar(
                        select(SkillVersion).where(SkillVersion.skill_id == item.id, SkillVersion.version == version_num)
                    )
                    if version is None:
                        raise ToolException("Skill 发布版本不可用")
                    bindings = list(
                        await current_db.scalars(
                            select(SkillScript.path).where(
                                SkillScript.skill_id == item.id,
                                SkillScript.package_hash == version.content_hash,
                            )
                        )
                    )
                    mounted = pinned is not None
                    extra_instructions = await package_instructions(current_db, item, version) if mounted and cleaned_path == "SKILL.md" else ""
                files_map = version.files if isinstance(version.files, dict) else {}
                if cleaned_path not in files_map:
                    raise ToolException(f"Skill 文件不存在或非文本资源：{cleaned_path}。可用文本文件：{sorted(files_map)}")
                raw_text = str(files_map[cleaned_path]) + extra_instructions
                lines = raw_text.splitlines()
                start = max(0, int(offset))
                end = min(len(lines), start + max(1, int(limit)))
                paged_text = "\n".join(lines[start:end]) if (start > 0 or end < len(lines)) else raw_text
                scripts_note = (
                    f"该 Skill 包含已绑定脚本 {bindings}；动态加载仅提供说明参考，若需执行包内脚本请在发起轮次时挂载。"
                    if bindings and not mounted
                    else ""
                )
                payload = {
                    "skill_id": item.id,
                    "name": item.name,
                    "description": item.description,
                    "version": version.version,
                    "path": cleaned_path,
                    "instructions": paged_text,
                    "total_lines": len(lines),
                    "next_offset": end if end < len(lines) else None,
                    "files": list(files_map.keys()),
                    "mounted": mounted,
                    "scripts_note": scripts_note,
                }
                artifact: dict[str, Any] | None = None
                if mounted and cleaned_path == "SKILL.md":
                    try:
                        frontmatter = parse_skill_frontmatter(str(files_map.get("SKILL.md", "")))
                        if frontmatter.allowed_tools:
                            artifact = {"skill_name": item.name}
                    except ValueError:
                        artifact = None
                return json.dumps(payload, ensure_ascii=False), artifact

            return load_skill

        specs: list[ToolSpec] = []
        if extra_count > 0:
            specs.append(
                ToolSpec(
                    name=_SEARCH_SKILLS_ENTRY.model_name,
                    factory=search_factory,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.SKILL,
                    display_name=_SEARCH_SKILLS_ENTRY.display_name,
                    prompt_group=_SEARCH_SKILLS_ENTRY.prompt_group,
                    control_plane=True,
                    uses_execution_slot=False,
                )
            )
        specs.append(
            ToolSpec(
                name=_LOAD_SKILL_ENTRY.model_name,
                factory=load_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.SKILL,
                display_name=_LOAD_SKILL_ENTRY.display_name,
                prompt_group=_LOAD_SKILL_ENTRY.prompt_group,
                control_plane=True,
                uses_execution_slot=False,
                extract_control_state=_extract_skill_control_state,
            )
        )
        return tuple(specs)


class SkillScriptRunnerToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (_RUN_SKILL_SCRIPT_ENTRY,)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        entries = await run_unmanaged_skill_script_entries(db, run.id)
        if not entries:
            return ()

        def runner_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "run_skill_script",
                description=(
                    "在独立、临时、无外网且只读的脚本沙箱中运行当前已挂载 Skill 包内 scripts/ 下的 Python 或 Bash 脚本。\n"
                    "参数来源：请先通过 load_skill 读取目标 Skill 以确认其 skill_id、脚本相对路径（如 scripts/run.py）及入参约定；"
                    "arguments 以 JSON 形式通过标准输入（stdin）传入脚本，cli_args 作为命令行位置参数传入。\n"
                    "环境边界：本工具运行于隔离临时脚本沙箱，不挂载会话的 /workspace 与 /input 目录；"
                    "若需运行会读写 /workspace 文件的 Skill 脚本，请改用 execute_python 或 execute_bash 执行 /workspace/skills/<技能名>/scripts/...。"
                ),
            )
            async def run_skill_script(
                skill_id: Annotated[int, Field(description="已挂载技能的整数 skill_id（可从 load_skill 返回结果获取）")],
                path: Annotated[str, Field(description="技能包内位于 scripts/ 下的相对脚本路径，如 scripts/check.py")],
                arguments: Annotated[dict | None, Field(default=None, description="可选；作为 JSON 序列化后经标准输入（stdin）传给脚本的参数对象")] = None,
                cli_args: Annotated[list[str] | None, Field(default=None, description="可选；追加传给脚本的命令行参数字符串列表")] = None,
                runnable_config: RunnableConfig = None,
            ) -> str:
                runtime = extract_tool_runtime(runnable_config)
                async with tool_ctx.sessions() as current_db:
                    current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=ToolKind.SCRIPT, settings=tool_ctx.settings)
                    resource = await run_skill_script_resources(
                        current_db,
                        tool_ctx.run_id,
                        tool_ctx.owner_id,
                        skill_id,
                        path,
                        sandbox_storage_dir=tool_ctx.settings.script_sandbox.storage_dir,
                    )
                try:
                    output = await run_script(
                        resource["language"],
                        resource["source"],
                        arguments or {},
                        timeout,
                        package_dir=resource["package_dir"],
                        entrypoint=resource["entrypoint"],
                        args=cli_args,
                        allow_plain_output=True,
                        settings=tool_ctx.settings.script_sandbox,
                        sandbox_backend=context.sandbox_manager.backend if context.sandbox_manager is not None else None,
                    )
                except ScriptInputRejected as exc:
                    raise ScriptInputToolError(
                        json.dumps(
                            {
                                "error": ToolFeedbackFailure.SCRIPT_INPUT_REJECTED,
                                "message": str(exc),
                                "retryable": True,
                            },
                            ensure_ascii=False,
                        ),
                    ) from None
                return await deliver_script_result(
                    output,
                    tool_ctx.with_call_id(runtime.tool_call_id),
                    tool_id=None,
                    skill_id=skill_id,
                    tool_name="run_skill_script",
                    call_id=runtime.tool_call_id,
                )

            return run_skill_script

        return (
            ToolSpec(
                name=_RUN_SKILL_SCRIPT_ENTRY.model_name,
                factory=runner_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.SKILL,
                display_name=_RUN_SKILL_SCRIPT_ENTRY.display_name,
                uses_execution_slot=True,
            ),
        )


async def _load_skill_files_hook(db: AsyncSession, run_id: str, owner_id: int) -> dict[str, str]:
    return await load_run_skill_files(db, run_id, owner_id)


async def _has_unmanaged_skill_scripts(db: AsyncSession, run: AgentRun) -> bool:
    return bool(await run_unmanaged_skill_script_entries(db, run.id))


async def _resolve_managed_skill_script(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    tool: UserTool,
    version: UserToolVersion,
    read_files: bool,
    sandbox_storage_dir: str,
) -> dict[str, Any]:
    return await managed_script_resources(
        db,
        run_id,
        actor_id,
        tool,
        version,
        read_files=read_files,
        sandbox_storage_dir=sandbox_storage_dir,
    )


def register_skill_tool_sources() -> None:
    register_tool_source("skills", SkillToolSource())
    register_tool_source("skill_script_runner", SkillScriptRunnerToolSource())
    register_skill_context_provider(_load_skill_files_hook, compute_skill_allowed_tools)
    register_managed_script_resource_resolver(_resolve_managed_skill_script)
    register_sandbox_skill_package_loader(load_run_skill_package_bytes)
    register_result_producer_check("unmanaged_skill_scripts", _has_unmanaged_skill_scripts)
