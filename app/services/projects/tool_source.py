# -*- coding: utf-8 -*-
"""项目工作区内置工具插件（ProjectToolSource）：仅向项目内交互式主运行开放，写操作一律走人工审批确认。"""

from __future__ import annotations

from collections.abc import Callable, Sequence
import json
from typing import Any, Literal

from pydantic import BaseModel, Field
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.base import shanghai_now
from app.models.project import Project
from app.models.run import AgentRun
from app.services.artifacts.access import find_readable_session_file, get_owned_artifact
from app.services.artifacts.codecs import ArtifactNotFoundError
from app.services.auth.identity import audit
from app.services.projects.files import bind_project_files
from app.services.projects.service import MAX_PROJECT_INSTRUCTIONS_CHARS
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
    supports_tools,
)

PROJECT_PROMPT_FRAGMENT = (
    "## 项目工作区工具使用指南\n"
    "- 当用户希望沉淀长期规范、约定或上下文到当前项目工作区时，可调用 `update_project_instructions`（支持 `append` 追加或 `replace` 替换）。\n"
    "- 当用户希望将本轮上传或生成的参考文件固定为项目共享文件时，可调用 `pin_project_file`。\n"
    "- 两项写操作均需用户审批确认后才会生效；请填写清晰准确的变更摘要或文件用途说明。"
)

UPDATE_PROJECT_INSTRUCTIONS_ENTRY = ToolCatalogEntry(
    model_name="update_project_instructions",
    display_name="更新项目工作区指令",
    description="在用户确认后追加或替换当前项目工作区的规范指令（Markdown）",
    tier="system",
)

PIN_PROJECT_FILE_ENTRY = ToolCatalogEntry(
    model_name="pin_project_file",
    display_name="固定文件至项目工作区",
    description="在用户确认后将当前会话中的可读文件固定为项目工作区共享参考文件",
    tier="system",
)


class _UpdateProjectInstructionsArgs(BaseModel):
    mode: Literal["append", "replace"] = Field(
        default="append",
        description="更新模式：append 追加至现有指令末尾，replace 全量替换",
    )
    content: str = Field(
        min_length=1,
        max_length=MAX_PROJECT_INSTRUCTIONS_CHARS,
        description="要写入的项目规范指令内容（Markdown）",
    )
    summary: str = Field(
        min_length=1,
        max_length=200,
        description="本次修改的简短变更摘要，将展示在审批卡片中",
    )


class _PinProjectFileArgs(BaseModel):
    artifact_id: str = Field(
        min_length=1,
        max_length=64,
        description="要固定到项目工作区的产物或附件 ID",
    )
    note: str | None = Field(
        default=None,
        max_length=255,
        description="可选文件用途简注",
    )


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _make_update_instructions_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        mode: Literal["append", "replace"] = args["mode"]
        content: str = args["content"]
        summary: str = args["summary"].strip()
        cleaned_content = content.strip()
        if not cleaned_content:
            raise ModelRetry("指令内容不能为空，请提供具体的项目规范内容")
        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.project_id:
                raise ModelRetry("当前运行未关联项目工作区，无法更新项目指令")
            project = await db.scalar(
                select(Project)
                .where(
                    Project.id == current_run.project_id,
                    Project.owner_id == ctx.owner_id,
                    Project.is_deleted == 0,
                )
                .with_for_update()
            )
            if project is None:
                raise ModelRetry("所属项目工作区不存在或已删除")
            if project.archived:
                raise ModelRetry("所属项目工作区已归档，无法修改指令")

            if mode == "replace":
                new_instructions = cleaned_content
            else:
                existing = (project.instructions or "").rstrip()
                new_instructions = f"{existing}\n\n{cleaned_content}" if existing else cleaned_content

            if len(new_instructions) > MAX_PROJECT_INSTRUCTIONS_CHARS:
                raise ModelRetry(
                    f"更新后的项目指令总长度（{len(new_instructions)} 字符）超过上限 "
                    f"{MAX_PROJECT_INSTRUCTIONS_CHARS} 字符，请精简内容或改用 replace 模式"
                )

            project.instructions = new_instructions
            project.version = int(project.version or 1) + 1
            project.last_activity_at = shanghai_now(naive=True)
            audit(
                db,
                "project.instructions_updated_by_tool",
                actor_id=ctx.owner_id,
                target_id=None,
                subject=project.id,
            )
            await db.commit()
            return _dump(
                {
                    "project_id": project.id,
                    "mode": mode,
                    "summary": summary,
                    "instructions_length": len(new_instructions),
                    "version": project.version,
                }
            )

    return make_native_tool(
        name=UPDATE_PROJECT_INSTRUCTIONS_ENTRY.model_name,
        description=UPDATE_PROJECT_INSTRUCTIONS_ENTRY.description,
        handler=_run,
        args_model=_UpdateProjectInstructionsArgs,
        base_context=context,
    )


def _make_pin_file_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        artifact_id: str = args["artifact_id"].strip()
        note: str | None = args["note"]
        max_bytes = ctx.settings.code_sandbox.max_input_bytes
        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None or not current_run.project_id:
                raise ModelRetry("当前运行未关联项目工作区，无法固定项目文件")
            readable = await find_readable_session_file(
                db,
                current_run,
                ctx.owner_id,
                artifact_id,
                media_types=None,
                max_bytes=max_bytes,
                settings=ctx.settings.artifact,
            )
            if readable is None:
                try:
                    readable = await get_owned_artifact(db, artifact_id, ctx.owner_id)
                except ArtifactNotFoundError:
                    raise ModelRetry("指定文件不存在或当前无权访问，请核对 artifact_id 后重试") from None
            try:
                files = await bind_project_files(
                    db,
                    current_run.project_id,
                    ctx.owner_id,
                    artifact_ids=[readable.id],
                    note=note,
                    max_input_bytes=max_bytes,
                    commit=True,
                )
            except CustomException as exc:
                raise ModelRetry(str(exc.detail)) from None

        matched = next((item for item in files if item.artifact_id == readable.id), None)
        return _dump(
            {
                "project_id": current_run.project_id,
                "artifact_id": readable.id,
                "filename": matched.filename if matched is not None else readable.filename,
                "sandbox_path": matched.sandbox_path if matched is not None else f"/input/{readable.filename}",
                "note": matched.note if matched is not None else note,
            }
        )

    return make_native_tool(
        name=PIN_PROJECT_FILE_ENTRY.model_name,
        description=PIN_PROJECT_FILE_ENTRY.description,
        handler=_run,
        args_model=_PinProjectFileArgs,
        base_context=context,
    )


def make_project_approval_preview_provider(tool_name: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """为项目工作区写工具构造受控审批预览摘要。"""

    def _preview(arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == UPDATE_PROJECT_INSTRUCTIONS_ENTRY.model_name:
            mode = str(arguments.get("mode") or "append")
            summary = str(arguments.get("summary") or "").strip()[:200]
            content = str(arguments.get("content") or "")
            return {
                "mode": mode,
                "summary": summary,
                "content_length": len(content),
            }
        if tool_name == PIN_PROJECT_FILE_ENTRY.model_name:
            preview: dict[str, Any] = {}
            artifact_id = arguments.get("artifact_id")
            if isinstance(artifact_id, str) and artifact_id.strip():
                preview["artifact_id"] = artifact_id.strip()[:64]
            note = arguments.get("note")
            if isinstance(note, str) and note.strip():
                preview["note"] = note.strip()[:255]
            return preview
        return {}

    return _preview


class ProjectToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        UPDATE_PROJECT_INSTRUCTIONS_ENTRY,
        PIN_PROJECT_FILE_ENTRY,
    )

    async def specs(self, _db: Any, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if (
            not supports_tools(context.model)
            or run.project_id is None
            or run.parent_run_id is not None
            or run.automation_id is not None
            or run.space_id is not None
        ):
            return ()
        return (
            ToolSpec(
                name=UPDATE_PROJECT_INSTRUCTIONS_ENTRY.model_name,
                factory=_make_update_instructions_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=UPDATE_PROJECT_INSTRUCTIONS_ENTRY.display_name,
                prompt_fragment=PROJECT_PROMPT_FRAGMENT,
                prompt_group="projects",
            ),
            ToolSpec(
                name=PIN_PROJECT_FILE_ENTRY.model_name,
                factory=_make_pin_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name=PIN_PROJECT_FILE_ENTRY.display_name,
            ),
        )
