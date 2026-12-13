# -*- coding: utf-8 -*-
"""项目工作区跨域插件注册：向 agents / artifacts / runs / tools 注入零反向依赖扩展钩子。"""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.agents.service import register_agent_deleted_listener
from app.services.artifacts.access import register_scoped_artifact_ids_provider
from app.services.projects.files import (
    find_owned_project,
    load_active_project_file_items,
    load_project_active_artifact_ids,
)
from app.services.projects.service import clear_deleted_agent_from_projects
from app.services.projects.tool_source import (
    PIN_PROJECT_FILE_ENTRY,
    UPDATE_PROJECT_INSTRUCTIONS_ENTRY,
    ProjectToolSource,
    make_project_approval_preview_provider,
)
from app.services.runs.hooks import (
    ContextDocumentItem,
    RunContextContribution,
    register_run_context_provider,
)
from app.services.tools.approval import register_approval_preview_provider
from app.services.tools.registry import register_tool_source

PROJECT_PLUGIN_NAME = "projects"


async def _load_project_scoped_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    """为项目工作区运行提供共享参考文件作用域（非项目运行返回 None 交由其他提供方处理）。"""
    if run.project_id is None:
        return None
    return await load_project_active_artifact_ids(db, run.project_id, run.owner_id)


async def _project_run_context_provider(
    db: AsyncSession,
    run: AgentRun,
    *,
    catalog_model: ModelCatalog | None,
    resume: bool,
) -> list[RunContextContribution]:
    """按渐进式披露向项目工作区运行注入共享文件索引（仅在项目存在有效共享文件时输出）。"""
    del catalog_model, resume
    if run.project_id is None:
        return []
    project = await find_owned_project(db, run.project_id, run.owner_id)
    if project is None:
        return []
    file_items = await load_active_project_file_items(db, run.project_id, run.owner_id)
    if not file_items:
        return []
    lines: list[str] = []
    for item in file_items:
        entry = (
            f"- {item.sandbox_path} | 文件名={item.filename} | 类型={item.media_type}"
            f" | 大小={item.byte_size} B | artifact_id={item.artifact_id}"
        )
        if item.note:
            entry = f"{entry} | 备注={item.note}"
        lines.append(entry)
    return [
        RunContextContribution(
            header=f"项目工作区共享文件（{project.name}）",
            documents=(
                ContextDocumentItem(
                    source="project_files",
                    title="项目工作区共享参考文件（已自动挂载至只读 /input 目录，按需使用 read_file 或代码沙箱读取）",
                    content="\n".join(lines),
                ),
            ),
            guidance="以上为当前项目工作区挂载的共享参考文件索引，请按需读取具体内容，无需一次性全量展开。",
        )
    ]


def register_project_plugins() -> None:
    """幂等注册项目工作区域全部解耦扩展钩子（API 与 Worker 对称调用）。"""
    register_agent_deleted_listener(PROJECT_PLUGIN_NAME, clear_deleted_agent_from_projects)
    register_scoped_artifact_ids_provider(PROJECT_PLUGIN_NAME, _load_project_scoped_artifact_ids)
    register_run_context_provider(PROJECT_PLUGIN_NAME, _project_run_context_provider)
    register_tool_source(PROJECT_PLUGIN_NAME, ProjectToolSource())
    for entry in (UPDATE_PROJECT_INSTRUCTIONS_ENTRY, PIN_PROJECT_FILE_ENTRY):
        register_approval_preview_provider(entry.model_name, make_project_approval_preview_provider(entry.model_name))
