# -*- coding: utf-8 -*-

"""Skill 插件工具源：L1 目录片段、L2/L3 按需加载与控制面状态同步、L3 无网只读脚本运行器。"""

import asyncio
from collections.abc import Mapping, Sequence
import json
from pathlib import PurePosixPath
from typing import Annotated, Any

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallKind
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ScriptLanguage, ToolEffect, ToolFeedbackFailure, ToolKind
from app.models.run import AgentRun
from app.models.skill import RunSkill
from app.services.artifacts.store import register_result_source_authorizer
from app.services.sandbox.script_runner import ScriptInputRejected, run_script
from app.services.sandbox.sessions import register_sandbox_skill_package_loader
from app.services.skills.bindings import (
    MountedSkillSummary,
    can_access_skill_result_source,
    has_accessible_skill_scripts,
    has_unmounted_visible_skills,
    load_run_mounted_summaries,
    load_sandbox_skill_manifest,
    pin_dynamic_run_skill,
    resolve_run_skill,
)
from app.services.skills.package import (
    is_executable_script_path,
    normalize_package_path,
    parse_skill_frontmatter,
    read_cached_file_bytes,
)
from app.services.skills.registry import ensure_version_package_dir, search_visible_skills
from app.services.tools.builtin.tool_results import deliver_script_result, register_result_producer_check
from app.services.tools.execution import ScriptInputToolError, effective_tool_timeout, extract_tool_runtime
from app.services.tools.registry import (
    ControlStateContext,
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    register_tool_source,
    supports_tools,
)

MAX_L1_PROMPT_CHARS = 12_000
MAX_LOAD_OUTPUT_CHARS = 32_000
DEFAULT_LOAD_LINE_LIMIT = 500
MAX_LOAD_LINE_LIMIT = 2000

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
    description="按需加载指定 Skill 的操作指南或包内文本参考文件",
    tier="system",
    prompt_group="progressive_loading",
)
_RUN_SKILL_SCRIPT_ENTRY = ToolCatalogEntry(
    model_name="run_skill_script",
    display_name="运行技能脚本",
    description="在无网络只读沙箱中运行当前用户有权访问的 Skill 包内脚本",
    tier="system",
)


def format_available_skills_fragment(summaries: Sequence[MountedSkillSummary]) -> str:
    """以确定性顺序生成 L1 紧凑技能索引，保持系统提示 KV-Cache 前缀 100% 稳定。"""
    if not summaries:
        return ""
    ordered = sorted(summaries, key=lambda item: item.name)
    full_lines = [
        f"- {item.name}: {item.description}" if item.description else f"- {item.name}"
        for item in ordered
    ]
    joined = "\n".join(full_lines)
    if len(joined) <= MAX_L1_PROMPT_CHARS:
        return f"# 可用技能目录\n<available_skills>\n{joined}\n</available_skills>"

    per_desc_budget = max(48, (MAX_L1_PROMPT_CHARS // max(1, len(ordered))) - 40)
    compact_lines: list[str] = []
    used = 0
    truncated_count = 0
    for item in ordered:
        desc = item.description.strip()
        if len(desc) > per_desc_budget:
            desc = desc[: per_desc_budget - 1].rstrip() + "…"
        line = f"- {item.name}: {desc}" if desc else f"- {item.name}"
        if used + len(line) + 1 > MAX_L1_PROMPT_CHARS and compact_lines:
            truncated_count += 1
            continue
        compact_lines.append(line)
        used += len(line) + 1
    if truncated_count:
        compact_lines.append(f"- ... 另有 {truncated_count} 个已挂载技能可用 search_skills 检索")
    return "# 可用技能目录\n<available_skills>\n" + "\n".join(compact_lines) + "\n</available_skills>"


def _resolve_allowed_tool_names(declared: Sequence[str], ctx: ControlStateContext) -> frozenset[str]:
    """将 Skill frontmatter 的 allowed-tools 与本轮已授权工具及别名取交集（绝不扩权）。"""
    alias_to_model: dict[str, str] = dict(ctx.tool_aliases)
    for spec in ctx.tool_specs.values():
        if spec.search_metadata and spec.search_metadata.raw_name:
            alias_to_model.setdefault(spec.search_metadata.raw_name, spec.name)
        for alias in spec.alias_names:
            alias_to_model.setdefault(alias, spec.name)
    resolved: set[str] = set()
    for raw in declared:
        if raw in ctx.allowed_names:
            resolved.add(raw)
        elif raw in alias_to_model and alias_to_model[raw] in ctx.allowed_names:
            resolved.add(alias_to_model[raw])
    return frozenset(resolved)


def _extract_skill_control_state(
    ctx: ControlStateContext,
    msg: Any,
    state: Mapping[str, Any],
) -> dict[str, Any]:
    """将 load_skill 激活的技能 ID 与 allowed-tools 约束持久化写入 HarnessState。"""
    artifact = getattr(msg, "artifact", None)
    if not isinstance(artifact, dict):
        return {}
    skill_id = artifact.get("skill_id")
    raw_allowed = artifact.get("allowed_tools")
    has_skill_id = isinstance(skill_id, int)
    has_allowed = isinstance(raw_allowed, list) and len(raw_allowed) > 0
    if not has_skill_id and not has_allowed:
        return {}

    prev = state.get("active_skill_state") if isinstance(state, Mapping) else None
    same_run = isinstance(prev, dict) and prev.get("run_id") == ctx.run_id

    existing_allowed: set[str] | None = None
    if same_run and isinstance(prev.get("allowed_tools"), list):
        existing_allowed = {name for name in prev["allowed_tools"] if isinstance(name, str)}
    if has_allowed:
        narrowed = _resolve_allowed_tool_names([str(x) for x in raw_allowed if isinstance(x, str)], ctx)
        existing_allowed = (existing_allowed or set()) | set(narrowed)

    activated: list[int] = []
    if same_run and isinstance(prev.get("activated_skill_ids"), list):
        activated = [int(x) for x in prev["activated_skill_ids"] if isinstance(x, int)]
    if has_skill_id and skill_id not in activated:
        activated.append(skill_id)

    return {
        "active_skill_state": {
            "run_id": ctx.run_id,
            "allowed_tools": sorted(existing_allowed) if existing_allowed is not None else None,
            "activated_skill_ids": activated,
        },
    }


def _paginate_text_lines(text: str, offset: int, limit: int, *, char_budget: int = MAX_LOAD_OUTPUT_CHARS) -> tuple[str, int, int, bool]:
    lines = text.splitlines()
    total_lines = len(lines)
    if total_lines == 0:
        return "", 0, 0, False
    start = max(0, offset)
    if start >= total_lines:
        return "", total_lines, total_lines, False
    requested_end = min(total_lines, start + max(1, min(limit, MAX_LOAD_LINE_LIMIT)))
    selected: list[str] = []
    chars = 0
    end = start
    for idx in range(start, requested_end):
        line = lines[idx]
        added = len(line) + (1 if selected else 0)
        if selected and chars + added > char_budget:
            break
        if not selected and len(line) > char_budget:
            selected.append(line[: max(0, char_budget - 16)] + "... [已截断]")
            end = idx + 1
            break
        selected.append(line)
        chars += added
        end = idx + 1
    return "\n".join(selected), total_lines, end, end < total_lines


def _grouped_resources(manifest: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {"references": [], "scripts": [], "assets": [], "other": []}
    for entry in manifest:
        path = str(entry.get("path") or "")
        if not path or path == "SKILL.md":
            continue
        item: dict[str, Any] = {"path": path, "bytes": int(entry.get("bytes") or 0)}
        if entry.get("is_text") and entry.get("lines") is not None:
            item["lines"] = int(entry["lines"])
        if path.startswith("references/"):
            groups["references"].append(item)
        elif path.startswith("scripts/"):
            groups["scripts"].append(item)
        elif path.startswith("assets/"):
            groups["assets"].append(item)
        else:
            groups["other"].append(item)
    return {key: value for key, value in groups.items() if value}


class SkillToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _SEARCH_SKILLS_ENTRY,
        _LOAD_SKILL_ENTRY,
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        mounted = await load_run_mounted_summaries(db, run.id, run.owner_id)
        has_extra = await has_unmounted_visible_skills(db, run.id, run.owner_id)
        if not mounted and not has_extra:
            return ()

        has_sandbox = bool(
            context.settings.code_sandbox.enabled
            and (
                run.session_id is not None
                or BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())
            )
        )
        prompt_fragment = format_available_skills_fragment(mounted) or None

        def search_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "search_skills",
                description=(
                    "按关键词检索当前用户可见的已发布技能目录（支持多关键词与名称/分组/简介相关性排序），"
                    "返回各技能的 id、name、description、category、visibility、current_version 与 mounted 状态。\n"
                    "调用时机：当专业规范、文档模板或特定工作流可能有助于当前任务且尚未在 <available_skills> 列出时调用；"
                    "命中后调用 load_skill 加载完整操作指南。若无相关技能，直接继续推进任务，无需向用户提及本次检索。"
                ),
            )
            async def search_skills(
                query: Annotated[str, Field(default="", description="用于匹配技能名称、分组或简介的关键词（支持空格分隔多词）；留空返回最新可用列表")] = "",
                limit: Annotated[int, Field(default=10, ge=1, le=50, description="最多返回的技能条目数（1 至 50，默认 10）")] = 10,
            ) -> str:
                bounded_limit = max(1, min(int(limit), 50))
                async with tool_ctx.sessions() as current_db:
                    await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    mounted_ids = set(await current_db.scalars(select(RunSkill.skill_id).where(RunSkill.run_id == tool_ctx.run_id)))
                    items = await search_visible_skills(
                        current_db,
                        tool_ctx.owner_id,
                        query=query,
                        limit=bounded_limit,
                        published_only=True,
                        mounted_ids=mounted_ids,
                    )
                return json.dumps(
                    {
                        "skills": [
                            {
                                "id": item.id,
                                "name": item.name,
                                "description": item.description,
                                "category": item.category,
                                "visibility": item.visibility,
                                "current_version": item.current_version,
                                "mounted": item.id in mounted_ids,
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
                    "按需加载指定技能的完整操作指南（默认 SKILL.md）或包内其他文本参考文件（如 references/...，可用清单见返回结果的 resources 字段）。\n"
                    "调用规范：当任务命中 <available_skills> 或 search_skills 发现的技能时优先调用并严格遵循其步骤；"
                    "若本轮上下文已完整加载同一路径则直接遵循，切勿重复加载。\n"
                    "分页与资产说明：offset 与 limit 按 0-based 行号分页（默认 500 行，单页上限 32000 字符）；"
                    "激活技能后，若本轮启用沙箱，其静态模板、参考资料与脚本将按需只读挂载于 /workspace/skills/<技能名>/。"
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
                    Field(default="SKILL.md", description="技能包内相对文本文件路径，默认 SKILL.md，可按返回 resources 清单读取参考文件"),
                ] = "SKILL.md",
                offset: Annotated[int, Field(default=0, ge=0, description="起始行号（0-based；续读时传入上次返回的 next_offset）")] = 0,
                limit: Annotated[
                    int,
                    Field(default=DEFAULT_LOAD_LINE_LIMIT, ge=1, le=MAX_LOAD_LINE_LIMIT, description="单次最多读取行数（默认 500，最大 2000）"),
                ] = DEFAULT_LOAD_LINE_LIMIT,
            ) -> tuple[str, dict[str, Any]]:
                selector = skill if skill is not None else skill_id
                if selector is None or (isinstance(selector, str) and not selector.strip()):
                    raise ToolException("请指定 skill 名称或 skill_id")
                try:
                    cleaned_path = normalize_package_path((path or "SKILL.md").strip().lstrip("/"))
                except ValueError as exc:
                    raise ToolException(str(exc)) from None

                async with tool_ctx.sessions() as current_db:
                    await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    try:
                        resolved = await resolve_run_skill(current_db, tool_ctx.run_id, tool_ctx.owner_id, selector)
                    except (PermissionError, ValueError) as exc:
                        raise ToolException(str(exc)) from None

                    entry = next((row for row in resolved.manifest if row.get("path") == cleaned_path), None)
                    text_paths = sorted(row["path"] for row in resolved.manifest if row.get("is_text"))
                    if entry is None or not entry.get("is_text"):
                        raise ToolException(f"Skill 文件不存在或非文本资源：{cleaned_path}。可用文本文件：{text_paths}")

                    try:
                        package_dir = await ensure_version_package_dir(
                            current_db,
                            resolved.owner_id,
                            resolved.version_record,
                            sandbox_storage_dir=tool_ctx.settings.script_sandbox.storage_dir,
                            artifact_settings=tool_ctx.settings.artifact,
                        )
                        raw_bytes = await asyncio.to_thread(read_cached_file_bytes, package_dir, cleaned_path)
                    except (ValueError, FileNotFoundError, OSError) as exc:
                        raise ToolException(f"Skill 文件暂不可读：{exc}") from None

                    if not resolved.mounted:
                        await pin_dynamic_run_skill(current_db, tool_ctx.run_id, resolved.skill_id, resolved.version)
                        await current_db.commit()

                decoded = raw_bytes.decode("utf-8")
                is_instructions = cleaned_path == "SKILL.md"
                if is_instructions:
                    try:
                        content_text = parse_skill_frontmatter(decoded).body
                    except ValueError:
                        content_text = decoded
                else:
                    content_text = decoded

                paged_text, total_lines, end_line, has_more = _paginate_text_lines(content_text, int(offset), int(limit))

                if tool_ctx.sandbox_manager is not None:
                    tool_ctx.sandbox_manager.activate_run_skill(tool_ctx.run_id, resolved.skill_id)

                payload: dict[str, Any] = {
                    "skill_id": resolved.skill_id,
                    "name": resolved.name,
                    "version": resolved.version,
                    "path": cleaned_path,
                    "instructions": paged_text,
                    "total_lines": total_lines,
                    "next_offset": end_line if has_more else None,
                    "has_more": has_more,
                    "mounted": resolved.mounted,
                }
                if is_instructions:
                    payload["description"] = resolved.description
                    resources = _grouped_resources(resolved.manifest)
                    if resources:
                        payload["resources"] = resources
                    if has_sandbox:
                        payload["sandbox_root"] = f"/workspace/skills/{resolved.name}/"
                    if resolved.allowed_tools:
                        payload["allowed_tools"] = list(resolved.allowed_tools)
                    if resolved.has_scripts:
                        payload["scripts_hint"] = (
                            f"可通过 run_skill_script(skill='{resolved.name}', path='scripts/...', arguments={{...}}) 在无网只读沙箱执行脚本"
                            + (
                                f"，或通过 execute_bash / execute_python 访问 /workspace/skills/{resolved.name}/scripts/。"
                                if has_sandbox
                                else "。"
                            )
                        )
                payload["files"] = text_paths

                phase = SkillActivityPhase.INSTRUCTIONS if is_instructions else SkillActivityPhase.RESOURCE
                artifact: dict[str, Any] = {
                    "skill_id": resolved.skill_id,
                    "skill_name": resolved.name,
                    "skill_phase": phase.value,
                    "display_name": f"{resolved.name}@v{resolved.version} / {cleaned_path}",
                    "reload_hint": f"如需回顾技能内容，请重新调用 load_skill(skill='{resolved.name}', path='{cleaned_path}')。",
                    "preserve_priority": "high" if is_instructions else "normal",
                }
                if is_instructions and resolved.allowed_tools:
                    artifact["allowed_tools"] = list(resolved.allowed_tools)
                return json.dumps(payload, ensure_ascii=False), artifact

            return load_skill

        specs: list[ToolSpec] = []
        if has_extra or len(mounted) > 8:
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
                prompt_fragment=prompt_fragment,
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
        if not await has_accessible_skill_scripts(db, run.id, run.owner_id):
            return ()

        def runner_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "run_skill_script",
                description=(
                    "在独立、临时、无外网且只读的脚本沙箱中运行当前用户有权访问的 Skill 包内 scripts/ 下的 Python 或 Bash 脚本。\n"
                    "参数来源：请先通过 load_skill 读取目标 Skill 以确认技能名/ID、脚本相对路径（如 scripts/check.py）及入参约定；"
                    "arguments 以 JSON 形式经 stdin 传入，cli_args 作为命令行位置参数传入。\n"
                    "环境边界：本工具运行于隔离临时脚本沙箱，不挂载会话的 /workspace 与 /input 目录；"
                    "若需读写 /workspace 文件或读取 /input 附件，请使用 execute_python 或 execute_bash 执行 /workspace/skills/<技能名>/scripts/...。"
                ),
                response_format="content_and_artifact",
            )
            async def run_skill_script(
                path: Annotated[str, Field(description="技能包内位于 scripts/ 下的相对脚本路径，如 scripts/check.py")],
                skill: Annotated[str | int | None, Field(default=None, description="技能名称或整数 ID（与 skill_id 二选一）")] = None,
                skill_id: Annotated[int | None, Field(default=None, description="可选；技能整数 ID（与 skill 二选一）")] = None,
                arguments: Annotated[dict | None, Field(default=None, description="可选；作为 JSON 序列化后经标准输入（stdin）传给脚本的参数对象")] = None,
                cli_args: Annotated[list[str] | None, Field(default=None, description="可选；追加传给脚本的命令行参数字符串列表")] = None,
                runnable_config: RunnableConfig = None,
            ) -> tuple[str, dict[str, Any]]:
                selector = skill if skill is not None else skill_id
                if selector is None or (isinstance(selector, str) and not selector.strip()):
                    raise ToolException("请指定 skill 名称或 skill_id")
                try:
                    clean_path = normalize_package_path(path)
                except ValueError as exc:
                    raise ToolException(str(exc)) from None
                if not is_executable_script_path(clean_path):
                    raise ToolException("仅可执行 Skill 包内 scripts/ 下的 Python 或 Bash 脚本")

                runtime = extract_tool_runtime(runnable_config)
                async with tool_ctx.sessions() as current_db:
                    current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=ToolKind.SCRIPT, settings=tool_ctx.settings)
                    try:
                        resolved = await resolve_run_skill(current_db, tool_ctx.run_id, tool_ctx.owner_id, selector)
                    except (PermissionError, ValueError) as exc:
                        raise ToolException(str(exc)) from None
                    entry = next((row for row in resolved.manifest if row.get("path") == clean_path), None)
                    if entry is None:
                        raise ToolException(f"Skill 固定版本中不存在脚本：{clean_path}")
                    try:
                        package_dir = await ensure_version_package_dir(
                            current_db,
                            resolved.owner_id,
                            resolved.version_record,
                            sandbox_storage_dir=tool_ctx.settings.script_sandbox.storage_dir,
                            artifact_settings=tool_ctx.settings.artifact,
                        )
                        source_bytes = await asyncio.to_thread(read_cached_file_bytes, package_dir, clean_path)
                    except (ValueError, FileNotFoundError, OSError) as exc:
                        raise ToolException(f"Skill 脚本资源暂不可用：{exc}") from None

                language = ScriptLanguage.PYTHON if PurePosixPath(clean_path).suffix.lower() == ".py" else ScriptLanguage.BASH
                try:
                    output = await run_script(
                        language,
                        source_bytes.decode("utf-8"),
                        arguments or {},
                        timeout,
                        package_dir=package_dir,
                        entrypoint=clean_path,
                        args=cli_args,
                        allow_plain_output=True,
                        settings=tool_ctx.settings.script_sandbox,
                        sandbox_backend=tool_ctx.sandbox_manager.backend if tool_ctx.sandbox_manager is not None else None,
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
                delivered = await deliver_script_result(
                    output,
                    tool_ctx.with_call_id(runtime.tool_call_id),
                    tool_id=None,
                    skill_id=resolved.skill_id,
                    tool_name="run_skill_script",
                    call_id=runtime.tool_call_id,
                )
                return delivered, {
                    "skill_id": resolved.skill_id,
                    "skill_name": resolved.name,
                    "skill_phase": SkillActivityPhase.SCRIPT.value,
                    "display_name": f"{resolved.name}@v{resolved.version} / {clean_path}",
                }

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


async def _has_run_skill_scripts(db: AsyncSession, run: AgentRun) -> bool:
    return await has_accessible_skill_scripts(db, run.id, run.owner_id)


def register_skill_tool_sources() -> None:
    register_tool_source("skills", SkillToolSource())
    register_tool_source("skill_script_runner", SkillScriptRunnerToolSource())
    register_sandbox_skill_package_loader(load_sandbox_skill_manifest)
    register_result_producer_check("skill_scripts", _has_run_skill_scripts)
    register_result_source_authorizer("skill_id", can_access_skill_result_source)
