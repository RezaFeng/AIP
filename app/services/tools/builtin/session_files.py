from collections.abc import Sequence
import json
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect, ToolFeedbackFailure
from app.core.settings import AppSettings, ArtifactStorageSettings
from app.models.run import AgentRun
from app.services.artifacts.access import (
    find_readable_session_file,
    list_scoped_session_files,
    record_run_artifact_read,
    safe_input_filename,
)
from app.services.artifacts.blob import artifact_root, delete_blob
from app.services.artifacts.codecs import (
    MAX_GENERATED_FILE_BYTES,
    ArtifactNotFoundError,
    ArtifactValidationError,
    artifact_read_max_bytes,
    build_no_text_layer_pdf_fields,
    is_no_text_layer_pdf,
)
from app.services.artifacts.derived import read_paginated_text
from app.services.artifacts.store import stage_generated_artifact, withdraw_pending_artifact
from app.services.sandbox.contract import validate_sandbox_relpath
from app.services.tools.execution import ToolFeedbackError
from app.services.tools.registry import (
    BoundTool,
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_bound_tool,
    supports_tools,
)

_LIST_SESSION_FILES_ENTRY = ToolCatalogEntry(
    model_name="list_session_files",
    display_name="列出会话文件",
    description="列出当前会话（及授权工作区交接）内的历史上传附件与已生成产物",
    tier="system",
)
_READ_SESSION_FILE_ENTRY = ToolCatalogEntry(
    model_name="read_session_file",
    display_name="分页读取会话文件",
    description="按字符偏移分页读取当前会话内的历史上传附件或生成产物正文",
    tier="system",
)
_PUBLISH_WORKSPACE_FILE_ENTRY = ToolCatalogEntry(
    model_name="publish_workspace_file",
    display_name="发布工作区文件",
    description="将 /workspace 中的任意文本或二进制文件发布为可下载交付物卡片",
    tier="system",
    prompt_group="sandbox",
)
_DELETE_SESSION_FILE_ENTRY = ToolCatalogEntry(
    model_name="delete_session_file",
    display_name="删除待发布文件",
    description="撤回本轮待发布生成产物",
    tier="system",
)


def is_readonly_workspace_run(run: AgentRun) -> bool:
    """判断运行是否处于工作区只读模式（结构化剥离写/改/删/发布工具）。"""
    return run.workspace_mode == AgentWorkspaceMode.READONLY.value


async def has_workspace_file_access(db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> bool:
    if not supports_tools(context.model):
        return False
    has_scope = run.session_id is not None
    has_code_exec = (
        context.settings.code_sandbox.enabled
        and BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())
    )
    return has_scope or has_code_exec


class _ListSessionFilesArgs(BaseModel):
    pass


class _ReadSessionFileArgs(BaseModel):
    artifact_id: str = Field(description="来自 list_session_files 或上下文附件元信息的有效文件 artifact_id")
    offset: int = Field(default=0, ge=0, description="起始字符偏移量（非负整数，默认 0）")
    max_chars: int = Field(default=8000, ge=1, le=16000, description="单次最多读取字符数（1 至 16000，默认 8000）")


class _PublishWorkspaceFileArgs(BaseModel):
    path: str = Field(description="已存在的 /workspace 相对路径（如 reports/summary.md 或 report.docx）")
    filename: str | None = Field(default=None, description="可选；展示给用户的单级交付文件名（不含路径分隔符），缺省时沿用原文件名")
    overwrite: bool = Field(default=True, description="为 True（默认）时覆盖本轮同名待发布交付物")
    visibility: Literal["deliverable", "internal"] = Field(
        default="deliverable",
        description=(
            "交付可见范围：deliverable（默认，直接发布为用户可见的交付卡片，子代理发布时自动同步到主对话）"
            "或 internal（仅同会话内部 Agent 间交接，不向主对话展示卡片）"
        ),
    )


class _DeleteSessionFileArgs(BaseModel):
    artifact_id: str = Field(description="本轮待撤回的 PENDING 生成产物 artifact_id")


async def _resolve_active_run(db: AsyncSession, context: ToolContext) -> AgentRun:
    if context.runtime.active_run_verified:
        run = await db.get(AgentRun, context.run_id)
        if run is not None and run.owner_id == context.owner_id and run.state == RunState.RUNNING and run.lease_token == context.lease_token:
            return run
    return await context.require_active(db, enabled=lambda current: current.id == context.run_id)


def list_session_files_tool(context: ToolContext) -> BoundTool:
    async def list_session_files(ctx: ToolContext, _args: dict[str, Any]) -> str:
        async with ctx.sessions() as db:
            run = await _resolve_active_run(db, ctx)
            items = await list_scoped_session_files(db, run, ctx.owner_id)
        return json.dumps(
            [
                {
                    "artifact_id": item.id,
                    "filename": item.filename,
                    "media_type": item.media_type,
                    "origin": item.source,
                    "byte_size": item.byte_size,
                }
                for item in items
            ],
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="list_session_files",
        description=(
            "列出本会话及已授权工作区协作步骤内可用的用户上传附件与已生成交付物清单，返回各文件的 artifact_id、filename、media_type、origin 与 byte_size。\n"
            "调用时机：本轮用户上传的短文本附件已直接内联在消息上下文的 <environment_context>（参考文件内容）中，无需重复查询；"
            "仅当需要查阅历史轮次文件、工作区前序交付产物、大附件 ID（供 read_session_file 读取或传给 execute_python 的 input_artifact_ids）时调用。"
            "若本轮未涉及任何附件或历史文件请勿盲目调用；查看沙箱 /workspace 本地工作文件请改用 glob_workspace_files。"
        ),
        handler=list_session_files,
        args_model=_ListSessionFilesArgs,
        base_context=context,
    )


def read_session_file_tool(context: ToolContext) -> BoundTool:
    async def read_session_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        artifact_id: str = args["artifact_id"]
        offset: int = args["offset"]
        max_chars: int = args["max_chars"]
        if type(offset) is not int or offset < 0 or type(max_chars) is not int or not 1 <= max_chars <= 16000:
            raise ToolFeedbackError("offset 须为非负整数且 max_chars 须在 1 至 16000 之间")
        artifact_settings = ctx.settings.artifact if hasattr(ctx, "settings") else ArtifactStorageSettings()
        async with ctx.sessions() as db:
            run = await _resolve_active_run(db, ctx)
            item = await find_readable_session_file(db, run, ctx.owner_id, artifact_id, settings=artifact_settings)
            if item is None:
                raise ToolFeedbackError(
                    json.dumps(
                        {
                            "error": ToolFeedbackFailure.GENERATED_ARTIFACT_UNAVAILABLE,
                            "message": "该 ID 不是当前会话可读取的文件。请先调用 list_session_files 选择可用文件 ID；"
                            "若短附件已包含在用户消息‘参考文件内容’中可直接使用。没有可用正文时说明缺失，不能编造。",
                            "retryable": True,
                        },
                        ensure_ascii=False,
                    )
                )
            key, filename, media_type, origin = item.storage_key, item.filename, item.media_type, item.source
            byte_size, expected_hash = item.byte_size, item.sha256
        try:
            sliced = await read_paginated_text(
                artifact_root(artifact_settings),
                key,
                expected_sha256=expected_hash,
                expected_size=byte_size,
                media_type=media_type,
                offset=offset,
                max_chars=max_chars,
                max_bytes=max(artifact_read_max_bytes(artifact_settings), artifact_settings.attachment_context_max_bytes),
                settings=artifact_settings,
            )
        except ArtifactValidationError as exc:
            raise ToolFeedbackError(str(exc)) from None
        except ValueError as exc:
            if "偏移" in str(exc):
                raise ToolFeedbackError("offset 超出文件总字符长度，请先调用不大于总长度的偏移量") from None
            raise ValueError("文件不可读取") from None
        except Exception:
            raise ValueError("文件不可读取") from None
        async with ctx.sessions.begin() as db:
            run = await _resolve_active_run(db, ctx)
            verified = await find_readable_session_file(db, run, ctx.owner_id, artifact_id, settings=artifact_settings)
            if verified is None:
                raise ValueError("文件不可读取")
            await record_run_artifact_read(db, run.id, ctx.owner_id, [artifact_id])
        payload = {
            "artifact_id": artifact_id,
            "filename": filename,
            "media_type": media_type,
            "origin": origin,
            "total_chars": sliced.total_chars,
            "offset": sliced.offset,
            "end_offset": sliced.end_offset,
            "has_more": sliced.has_more,
            "next_offset": sliced.next_offset,
            "content": sliced.text_fragment,
        }
        if is_no_text_layer_pdf(sliced.metadata):
            payload.update(
                build_no_text_layer_pdf_fields(
                    sandbox_path=f"/input/{safe_input_filename(filename, set())}",
                    outline=sliced.outline,
                    warnings=sliced.warnings,
                    metadata=sliced.metadata,
                )
            )
        else:
            if sliced.truncated and sliced.outline:
                payload["truncated"] = True
                payload["outline"] = sliced.outline
            if sliced.warnings:
                payload["warnings"] = list(sliced.warnings)
        return json.dumps(payload, ensure_ascii=False)

    return make_bound_tool(
        name="read_session_file",
        description=(
            "按字符偏移分页读取 list_session_files 或上下文元信息提供的上传附件或已生成交付物文本正文（支持 UTF-8 文本及常见 Office/PDF 文档正文抽取）。\n"
            "返回 JSON 包含 total_chars、offset、end_offset、has_more、next_offset 与 content；如 has_more 为 True，可按 next_offset 继续分页读取。\n"
            "职责边界：严禁猜测不存在的 artifact_id；读取沙箱 /workspace 文本文件请用 read_workspace_file，"
            "读取返回了 delivery=stored 的超大 MCP/脚本工具输出请用 read_tool_result。"
        ),
        handler=read_session_file,
        args_model=_ReadSessionFileArgs,
        base_context=context,
    )


def publish_workspace_file_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def publish_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        path: str = args["path"]
        filename: str | None = args["filename"]
        overwrite: bool = args["overwrite"]
        visibility: Literal["deliverable", "internal"] = args["visibility"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        cleaned = path.strip() if isinstance(path, str) else ""
        if not cleaned:
            raise ToolFeedbackError("path 不能为空")
        if cleaned.startswith("/workspace/"):
            cleaned = cleaned.removeprefix("/workspace/")

        async with ctx.sessions() as db:
            run = await _resolve_active_run(db, ctx)
        try:
            rel_posix = validate_sandbox_relpath(cleaned)
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None
        handle = await active_manager.acquire_for_run(ctx.sessions, run, active_settings)
        source_path = f"/workspace/{rel_posix}"
        default_name = Path(rel_posix).name
        try:
            data = await handle.instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolFeedbackError(f"工作区文件不存在：{rel_posix}") from None

        if len(data) == 0 or len(data) > MAX_GENERATED_FILE_BYTES:
            raise ToolFeedbackError(f"待发布文件为空或超过 {MAX_GENERATED_FILE_BYTES} 字节限制：{source_path}")

        if filename is not None:
            clean_name = filename.strip() if isinstance(filename, str) else ""
            if (
                not clean_name
                or "/" in clean_name
                or "\\" in clean_name
                or "\x00" in clean_name
                or Path(clean_name).name != clean_name
                or clean_name in {".", ".."}
            ):
                raise ToolFeedbackError("filename 必须是单级合法文件名，不能包含路径分隔符")
        else:
            clean_name = default_name

        try:
            artifact = await stage_generated_artifact(
                ctx.sessions,
                ctx.run_id,
                ctx.owner_id,
                ctx.lease_token,
                clean_name,
                data,
                artifact_root(active_settings.artifact),
                replace_pending=bool(overwrite),
                visibility=ArtifactVisibility(visibility),
                source_path=rel_posix,
                settings=active_settings.artifact,
                redis_enabled=active_settings.run.redis_enabled,
            )
        except ArtifactValidationError as exc:
            raise ToolFeedbackError(str(exc)) from None

        return json.dumps(
            {
                "artifact_id": artifact.id,
                "filename": artifact.filename,
                "source_path": source_path,
                "media_type": artifact.media_type,
                "byte_size": artifact.byte_size,
                "visibility": artifact.visibility,
                "state": artifact.state,
            },
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="publish_workspace_file",
        description=(
            "将沙箱 /workspace 中已存在的文本或二进制文件发布为正式交付物或跨成员内部交接产物（全局唯一交付发布入口，暂存为 PENDING 并在本轮完成后固化）。\n"
            "何时必须调用：仅在对话正文中提及 /workspace/... 路径无法让用户下载文件；"
            "凡用户要求的报告、图表、表格、文档或成品文件在 /workspace 中生成并自检无误后，必须调用本工具以默认 visibility='deliverable' 正式发布"
            "（子代理发布后会自动呈现在主对话交付卡片中，主控无需重复发布相同副本）。\n"
            "可见范围选择：deliverable（默认）直接向用户展示交付卡片；internal 仅用于隔离沙箱子代理向主控/其他成员传递中间数据文件（不向用户界面刷卡片）。\n"
            "一致性保障：若本轮发布后又用 write_workspace_file / edit_workspace_file 修订了同一源文件，系统会自动同步刷新待发布快照；切勿发布零散调试日志。"
        ),
        handler=publish_workspace_file,
        args_model=_PublishWorkspaceFileArgs,
        base_context=context,
    )


def delete_session_file_tool(context: ToolContext) -> BoundTool:
    async def delete_session_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        artifact_id: str = args["artifact_id"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        clean_id = artifact_id.strip() if isinstance(artifact_id, str) else ""
        if not clean_id:
            raise ToolFeedbackError("artifact_id 不能为空")
        storage_key: str | None = None
        filename = ""
        async with ctx.sessions.begin() as db:
            await _resolve_active_run(db, ctx)
            try:
                filename, storage_key = await withdraw_pending_artifact(db, ctx.run_id, ctx.owner_id, clean_id)
            except ArtifactNotFoundError as exc:
                raise ToolFeedbackError(str(exc)) from None
        if storage_key:
            with suppress(OSError, ValueError):
                await delete_blob(artifact_root(active_settings.artifact), storage_key, settings=active_settings.artifact)
        return json.dumps(
            {
                "deleted": True,
                "artifact_id": clean_id,
                "filename": filename,
            },
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="delete_session_file",
        description=(
            "按 artifact_id 撤回本轮已暂存但尚未随终态固化的待发布生成交付卡片（仅限本轮 PENDING 状态生成产物）。\n"
            "边界说明：不可删除用户上传附件或历史已完成轮次的 READY 文件；撤回仅移除待发布交付卡片，不会删除沙箱 /workspace 内的源文件。"
        ),
        handler=delete_session_file,
        args_model=_DeleteSessionFileArgs,
        base_context=context,
    )


class SessionFileToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _LIST_SESSION_FILES_ENTRY,
        _READ_SESSION_FILE_ENTRY,
        _PUBLISH_WORKSPACE_FILE_ENTRY,
        _DELETE_SESSION_FILE_ENTRY,
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        base_specs = [
            ToolSpec(
                name=_LIST_SESSION_FILES_ENTRY.model_name,
                factory=list_session_files_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_LIST_SESSION_FILES_ENTRY.display_name,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_READ_SESSION_FILE_ENTRY.model_name,
                factory=read_session_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_READ_SESSION_FILE_ENTRY.display_name,
                uses_execution_slot=False,
            ),
        ]
        if is_readonly_workspace_run(run):
            return tuple(base_specs)
        base_specs.extend(
            [
                ToolSpec(
                    name=_PUBLISH_WORKSPACE_FILE_ENTRY.model_name,
                    factory=publish_workspace_file_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    staged=True,
                    display_name=_PUBLISH_WORKSPACE_FILE_ENTRY.display_name,
                    prompt_group=_PUBLISH_WORKSPACE_FILE_ENTRY.prompt_group,
                    uses_execution_slot=False,
                ),
                ToolSpec(
                    name=_DELETE_SESSION_FILE_ENTRY.model_name,
                    factory=delete_session_file_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_DELETE_SESSION_FILE_ENTRY.display_name,
                    uses_execution_slot=False,
                ),
            ]
        )
        return tuple(base_specs)
