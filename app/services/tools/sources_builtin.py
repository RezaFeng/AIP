import json
from collections.abc import Mapping, Sequence
from typing import Annotated, Any

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallKind
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect
from app.core.enums.workspace import WorkspaceCoordination
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.skill import RunSkill, Skill, SkillScript, SkillVersion
from app.models.workspace import WorkspaceDispatch
from app.schemas.ask_user import ASK_USER_TOOL_NAME
from app.services.skills.package_runtime import package_instructions
from app.services.skills.service import parse_skill_frontmatter
from app.services.tools.builtin.ask_user import ask_user_tool
from app.services.tools.builtin.code_execution import bash_execution_tool, code_execution_tool
from app.services.tools.builtin.session_files import (
    delete_session_file_tool,
    list_session_files_tool,
    publish_workspace_file_tool,
    read_session_file_tool,
)
from app.services.tools.builtin.task_list import build_task_list_spec
from app.services.tools.builtin.workspace import (
    edit_workspace_file_tool,
    glob_workspace_files_tool,
    grep_workspace_files_tool,
    read_workspace_file_tool,
    write_workspace_file_tool,
)
from app.services.tools.registry import ToolContext, ToolSourceContext, ToolSpec
from app.services.workspace.handoff import read_workspace_delivery_tool
from app.services.workspace.orchestrator import DELEGATE_TO_AGENT_TOOL, workspace_delegation_tool


def supports_tools(model: ModelCatalog | None) -> bool:
    return model is not None and ModelCapability.TOOLS in (model.verified_capabilities or [])


async def has_workspace_file_access(db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> bool:
    if not supports_tools(context.model):
        return False
    workspace_chat = run.session_id is None and await db.scalar(
        select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id),
    )
    has_code_exec = (
        context.settings.code_sandbox.enabled
        and BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())
    )
    return not (run.session_id is None and not workspace_chat and not has_code_exec)


class SessionFileToolSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        return (
            ToolSpec(
                name="list_session_files",
                factory=list_session_files_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="列出会话文件",
            ),
            ToolSpec(
                name="read_session_file",
                factory=read_session_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="读取会话文件",
            ),
            ToolSpec(
                name="publish_workspace_file",
                factory=lambda tool_context: publish_workspace_file_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                staged=True,
                display_name="发布工作区文件",
            ),
            ToolSpec(
                name="delete_session_file",
                factory=delete_session_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name="删除待发布文件",
            ),
        )


class WorkspaceToolSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        return (
            ToolSpec(
                name="write_workspace_file",
                factory=lambda tool_context: write_workspace_file_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name="写入工作区文件",
            ),
            ToolSpec(
                name="edit_workspace_file",
                factory=lambda tool_context: edit_workspace_file_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name="编辑工作区文件",
            ),
            ToolSpec(
                name="read_workspace_file",
                factory=lambda tool_context: read_workspace_file_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="读取工作区文件",
            ),
            ToolSpec(
                name="glob_workspace_files",
                factory=lambda tool_context: glob_workspace_files_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="匹配工作区文件",
            ),
            ToolSpec(
                name="grep_workspace_files",
                factory=lambda tool_context: grep_workspace_files_tool(tool_context, sandbox_manager=context.sandbox_manager),
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="检索工作区内容",
            ),
        )


class WorkspaceDelegationToolSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or run.agent_id is not None or run.session_id is not None:
            return ()
        dispatch = await db.scalar(select(WorkspaceDispatch).where(WorkspaceDispatch.fallback_run_id == run.id))
        if dispatch is None or dispatch.coordination != WorkspaceCoordination.PENDING:
            return ()
        routing = dispatch.routing or {}
        allowed_ids = frozenset(
            int(item)
            for item in (routing.get("allowed_agent_ids") or ())
            if isinstance(item, int) and item > 0
        )
        if not allowed_ids:
            return ()
        thread_id = dispatch.thread_id
        turn = dispatch.turn

        def delegation_factory(tool_ctx: ToolContext) -> BaseTool:
            return workspace_delegation_tool(
                tool_ctx,
                thread_id=thread_id,
                turn=turn,
                allowed_agent_ids=allowed_ids,
            )

        return (
            ToolSpec(
                name=DELEGATE_TO_AGENT_TOOL,
                factory=delegation_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                call_kind=RunCallKind.TOOL,
                display_name="委派专职成员",
                consumes_tool_budget=False,
                uses_execution_slot=False,
                exclusive_scope="action",
            ),
        )


class WorkspaceDeliveryToolSource:
    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        if run.workspace_predecessor_id is None and not bool(run.workspace_source_ids):
            return ()
        return (
            ToolSpec(
                name="read_workspace_delivery",
                factory=read_workspace_delivery_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="读取工作区交付",
            ),
        )


class CodeExecutionToolSource:
    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        if not context.settings.code_sandbox.enabled:
            return ()
        if BuiltinCapability.CODE_EXECUTION.value not in (run.agent_builtin_capabilities or ()):
            return ()
        return (
            ToolSpec(
                name="execute_python",
                factory=lambda tool_context: code_execution_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.model_id is not None
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                staged=True,
                display_name="Python 代码执行",
            ),
            ToolSpec(
                name="execute_bash",
                factory=lambda tool_context: bash_execution_tool(
                    tool_context,
                    sandbox_manager=context.sandbox_manager,
                ),
                enabled=lambda current: current.model_id is not None
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                staged=True,
                display_name="沙箱 Bash 命令",
            ),
        )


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


class SkillToolSource:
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
                skill: Annotated[str | int | None, Field(default=None, description="技能名称（来自 <available_skills> 或 search_skills）或整数 ID；与 skill_id 二选一")] = None,
                skill_id: Annotated[int | None, Field(default=None, description="可选；技能整数 ID（与 skill 二选一，优先使用 skill 参数）")] = None,
                path: Annotated[str, Field(default="SKILL.md", description="技能包内相对文本文件路径，默认 SKILL.md，可按返回 files 字段读取其他参考文件")] = "SKILL.md",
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
                    name="search_skills",
                    factory=search_factory,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.SKILL,
                    display_name="搜索 Skill 目录",
                    control_plane=True,
                )
            )
        specs.append(
            ToolSpec(
                name="load_skill",
                factory=load_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.SKILL,
                display_name="加载 Skill 说明",
                control_plane=True,
                extract_control_state=_extract_skill_control_state,
            )
        )
        return tuple(specs)


class TaskListToolSource:
    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        return (build_task_list_spec(run.id),)


class AskUserToolSource:
    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        return (
            ToolSpec(
                name=ASK_USER_TOOL_NAME,
                factory=ask_user_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name="向用户确认",
                consumes_tool_budget=False,
                uses_execution_slot=False,
                exclusive_scope="turn",
            ),
        )
