import asyncio
import hashlib
import json
from collections.abc import Set as AbstractSet
from langchain_core.tools import BaseTool, ToolException, tool
from pathlib import Path
from pydantic import Field
from sqlalchemy import and_, delete, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Annotated

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.run import RunState
from app.core.enums.tool import ToolFeedbackFailure
from app.core.settings import AppSettings, ArtifactStorageSettings
from app.models.artifact import Artifact, ArtifactSource
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.models.workspace import WorkspaceDispatch
from app.services.artifacts.attachment_text import (
    GENERATED_CONTEXT_MEDIA_TYPES,
    UTF8_TEXT_MEDIA_TYPES,
    extract_context_text,
)
from app.services.artifacts.private_blob_store import delete_blob, read_blob, using_s3
from app.services.artifacts.store import (
    ArtifactValidationError,
    MAX_GENERATED_FILE_BYTES,
    artifact_read_max_bytes,
    artifact_root,
    can_access_result_source,
    stage_generated_artifact,
    storage_path,
)
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox.provider import validate_output_filename, validate_sandbox_relpath
from app.services.tools.sandbox.sessions import SandboxSessionManager
from app.services.workspace.handoff import (
    WorkspaceHandoffUnavailable,
    can_read_workspace_sources,
    workspace_predecessors,
    workspace_run_visible,
)


async def session_file_run_scope(db: AsyncSession, run: AgentRun):
    if not await can_read_workspace_sources(db, run):
        raise WorkspaceHandoffUnavailable("交付资料的访问权限已变化")
    source_ids = set(run.workspace_source_ids or ())
    source_ids.update(item.id for item in await workspace_predecessors(db, run))
    if run.session_id is not None:
        return or_(AgentRun.session_id == run.session_id, AgentRun.id.in_(source_ids))
    thread_id = await db.scalar(select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id))
    if thread_id is None:
        raise ValueError("当前运行未关联会话")
    return or_(
        AgentRun.id.in_(source_ids),
        AgentRun.id.in_(select(WorkspaceDispatch.fallback_run_id).where(WorkspaceDispatch.thread_id == thread_id)),
    )


async def _list_scoped_session_files(db: AsyncSession, run: AgentRun, context: ToolContext, *, limit: int = 50) -> list[Artifact]:
    scope = await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    generated = (
        await db.scalars(
            select(Artifact)
            .join(AgentRun, Artifact.run_id == AgentRun.id)
            .where(
                scope,
                AgentRun.owner_id == context.owner_id,
                or_(
                    and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                    and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
                ),
                Artifact.owner_id == context.owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
            .order_by(Artifact.create_time.desc(), Artifact.id.desc())
            .limit(limit),
        )
    ).all()
    uploads = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                scope,
                AgentRun.owner_id == context.owner_id,
                Artifact.owner_id == context.owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
            .order_by(Artifact.create_time.desc(), Artifact.id.desc())
            .limit(limit),
        )
    ).all()
    candidates: dict[str, Artifact] = {}
    for item in generated:
        if item.tool_result is not None and not await can_access_result_source(db, item.run_id, run.owner_id, item.tool_result):
            continue
        owner_run = await db.get(AgentRun, item.run_id)
        if owner_run is None or not await workspace_run_visible(db, owner_run):
            continue
        candidates[item.id] = item
    for item, owner_run in uploads:
        if not await workspace_run_visible(db, owner_run):
            continue
        candidates.setdefault(item.id, item)
    ordered = sorted(candidates.values(), key=lambda item: (item.create_time, item.id), reverse=True)
    return ordered[:limit]


async def find_readable_session_file(
    db: AsyncSession,
    run: AgentRun,
    context: ToolContext,
    artifact_id: str,
    *,
    media_types: AbstractSet[str] | None = GENERATED_CONTEXT_MEDIA_TYPES,
    max_bytes: int | None = None,
) -> Artifact | None:
    scope = await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    common = [
        Artifact.id == artifact_id,
        Artifact.owner_id == context.owner_id,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.byte_size <= (artifact_read_max_bytes() if max_bytes is None else max_bytes),
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if media_types is not None:
        common.append(Artifact.media_type.in_(media_types))
    generated = await db.scalar(
        select(Artifact)
        .join(AgentRun, Artifact.run_id == AgentRun.id)
        .where(
            *common,
            scope,
            Artifact.source == ArtifactOrigin.GENERATED,
            AgentRun.owner_id == context.owner_id,
            or_(
                and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
            ),
        )
    )
    if generated is not None:
        owner_run = await db.get(AgentRun, generated.run_id)
        if owner_run is None or not await workspace_run_visible(db, owner_run):
            return None
        if generated.tool_result is not None and not await can_access_result_source(db, generated.run_id, run.owner_id, generated.tool_result):
            return None
        return generated
    uploaded = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                *common,
                scope,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                AgentRun.owner_id == context.owner_id,
            )
            .limit(1)
        )
    ).first()
    if uploaded is None:
        return None
    upload_item, owner_run = uploaded
    if not await workspace_run_visible(db, owner_run):
        return None
    return upload_item


def list_session_files_tool(context: ToolContext) -> BaseTool:
    @tool(
        "list_session_files",
        description=(
            "列出本会话及已授权工作区协作步骤内可用的用户上传附件与已生成交付物清单，返回各文件的 artifact_id、filename、media_type、origin 与 byte_size。\n"
            "调用时机：本轮用户上传的短文本附件已直接内联在消息上下文的 <environment_context>（参考文件内容）中，无需重复查询；"
            "仅当需要查阅历史轮次文件、工作区前序交付产物、大附件 ID（供 read_session_file 读取或传给 execute_python 的 input_artifact_ids）时调用。"
            "若本轮未涉及任何附件或历史文件请勿盲目调用；查看沙箱 /workspace 本地工作文件请改用 list_workspace_files。"
        ),
    )
    async def list_session_files() -> str:
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            items = await _list_scoped_session_files(db, run, context)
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

    return list_session_files


def read_session_file_tool(context: ToolContext) -> BaseTool:
    @tool(
        "read_session_file",
        description=(
            "按字符偏移分页读取 list_session_files 或上下文元信息提供的上传附件或已生成交付物文本正文（支持 UTF-8 文本及常见 Office/PDF 文档正文抽取）。\n"
            "返回 JSON 包含 total_chars、offset、end_offset、has_more、next_offset 与 content；如 has_more 为 True，可按 next_offset 继续分页读取。\n"
            "职责边界：严禁猜测不存在的 artifact_id；读取沙箱 /workspace 文本文件请用 read_workspace_file，读取返回了 delivery=stored 的超大 MCP/脚本工具输出请用 read_tool_result。"
        ),
    )
    async def read_session_file(
        artifact_id: Annotated[str, Field(description="来自 list_session_files 或上下文附件元信息的有效文件 artifact_id")],
        offset: Annotated[int, Field(default=0, ge=0, description="起始字符偏移量（非负整数，默认 0）")] = 0,
        max_chars: Annotated[int, Field(default=8000, ge=1, le=16000, description="单次最多读取字符数（1 至 16000，默认 8000）")] = 8000,
    ) -> str:
        if type(offset) is not int or offset < 0 or type(max_chars) is not int or not 1 <= max_chars <= 16000:
            raise ToolException("offset 须为非负整数且 max_chars 须在 1 至 16000 之间")
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            item = await find_readable_session_file(db, run, context, artifact_id)
            if item is None:
                raise ToolException(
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
        artifact_settings = context.settings.artifact if hasattr(context, "settings") else ArtifactStorageSettings()
        try:
            content = await read_blob(
                artifact_root(artifact_settings),
                key,
                max_bytes=artifact_read_max_bytes(artifact_settings),
                settings=artifact_settings,
            )
            if len(content) != byte_size or hashlib.sha256(content).hexdigest() != expected_hash:
                raise ValueError("文件不可读取")
            if media_type in UTF8_TEXT_MEDIA_TYPES:
                extracted = content.decode("utf-8")
            else:
                extracted = await asyncio.to_thread(
                    extract_context_text,
                    content,
                    media_type,
                    max_bytes=artifact_settings.attachment_context_max_bytes,
                )
        except Exception:
            raise ValueError("文件不可读取") from None
        if offset > len(extracted):
            raise ToolException("offset 超出文件总字符长度，请先调用不大于总长度的偏移量")
        chunk = extracted[offset : offset + max_chars]
        end_offset = offset + len(chunk)
        has_more = end_offset < len(extracted)
        async with context.sessions.begin() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            verified = await find_readable_session_file(db, run, context, artifact_id)
            if verified is None:
                raise ValueError("文件不可读取")
            already_recorded = await db.scalar(
                select(RunArtifactRead.id)
                .where(RunArtifactRead.run_id == run.id, RunArtifactRead.source_artifact_id == artifact_id)
                .limit(1)
            )
            if already_recorded is None:
                db.add(RunArtifactRead(run_id=run.id, owner_id=context.owner_id, source_artifact_id=artifact_id))
        return json.dumps(
            {
                "artifact_id": artifact_id,
                "filename": filename,
                "media_type": media_type,
                "origin": origin,
                "total_chars": len(extracted),
                "offset": offset,
                "end_offset": end_offset,
                "has_more": has_more,
                "next_offset": end_offset if has_more else None,
                "content": chunk,
            },
            ensure_ascii=False,
        )

    read_session_file.handle_tool_error = True
    return read_session_file


def publish_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=settings)

    @tool(
        "publish_workspace_file",
        description=(
            "将沙箱 /workspace（或 /output）中已存在的文本或二进制文件发布为用户可见的可下载交付物卡片（PENDING 状态产物）。\n"
            "何时必须调用：仅在对话正文中提及 /workspace/... 路径无法让用户下载文件；凡用户要求的报告、图表、表格、文档或成品文件在 /workspace 中生成或实质更新后，须及时调用本工具正式发布。\n"
            "何时避免调用：切勿发布临时草稿、调试日志、零散片段或仍在高频编辑中的中间版本以免向界面刷出多余卡片；"
            "由 execute_python 或 execute_bash 写入 /output/<文件名> 或通过 publish_files 指定的文件已自动暂存为交付物，除非需要通过 filename 重命名或重新发布更新版本，否则无需重复调用本工具。"
        ),
    )
    async def publish_workspace_file(
        path: Annotated[str, Field(description="已存在的 /workspace 相对路径（如 reports/summary.md）或 /output/<文件名>")],
        filename: Annotated[str | None, Field(default=None, description="可选；展示给用户的单级交付文件名（不含路径分隔符），缺省时沿用原文件名")] = None,
        overwrite: Annotated[bool, Field(default=True, description="为 True（默认）时覆盖本轮同名待发布交付物")] = True,
    ) -> str:
        cleaned = path.strip() if isinstance(path, str) else ""
        if not cleaned:
            raise ToolException("path 不能为空")
        if cleaned.startswith("/workspace/"):
            cleaned = cleaned.removeprefix("/workspace/")

        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        handle = await manager.acquire_for_run(context.sessions, run, settings)

        if cleaned.startswith("/output/"):
            try:
                out_name = validate_output_filename(cleaned.removeprefix("/output/"))
                data = await handle.instance.read_output_file(out_name)
            except (ValueError, FileNotFoundError) as exc:
                raise ToolException(str(exc)) from None
            source_path = f"/output/{out_name}"
            default_name = out_name
        else:
            try:
                rel_posix = validate_sandbox_relpath(cleaned, allow_inputs=False)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            source_path = f"/workspace/{rel_posix}"
            default_name = Path(rel_posix).name
            try:
                data = await handle.instance.read_file(rel_posix)
            except FileNotFoundError:
                if rel_posix.startswith("output/") and "/" not in rel_posix.removeprefix("output/"):
                    try:
                        out_name = validate_output_filename(rel_posix.removeprefix("output/"))
                        data = await handle.instance.read_output_file(out_name)
                        source_path = f"/output/{out_name}"
                        default_name = out_name
                    except (ValueError, FileNotFoundError) as exc:
                        raise ToolException(str(exc)) from None
                else:
                    raise ToolException(f"工作区文件不存在：{rel_posix}") from None

        if len(data) == 0 or len(data) > MAX_GENERATED_FILE_BYTES:
            raise ToolException(f"待发布文件为空或超过 {MAX_GENERATED_FILE_BYTES} 字节限制：{source_path}")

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
                raise ToolException("filename 必须是单级合法文件名，不能包含路径分隔符")
        else:
            clean_name = default_name

        try:
            artifact = await stage_generated_artifact(
                context.sessions,
                context.run_id,
                context.owner_id,
                context.lease_token,
                clean_name,
                data,
                artifact_root(settings.artifact),
                replace_pending=bool(overwrite),
                settings=settings.artifact,
                redis_enabled=settings.run.redis_enabled,
            )
        except ArtifactValidationError as exc:
            raise ToolException(str(exc)) from None

        return json.dumps(
            {
                "artifact_id": artifact.id,
                "filename": artifact.filename,
                "source_path": source_path,
                "media_type": artifact.media_type,
                "byte_size": artifact.byte_size,
                "state": artifact.state,
            },
            ensure_ascii=False,
        )

    publish_workspace_file.handle_tool_error = True
    return publish_workspace_file


def delete_session_file_tool(context: ToolContext) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()

    @tool(
        "delete_session_file",
        description=(
            "按 artifact_id 撤回本轮已暂存但尚未随终态固化的待发布生成交付卡片（仅限本轮 PENDING 状态生成产物）。\n"
            "边界说明：不可删除用户上传附件或历史已完成轮次的 READY 文件；撤回仅移除待发布交付卡片，不会删除沙箱 /workspace 内的源文件。"
        ),
    )
    async def delete_session_file(
        artifact_id: Annotated[str, Field(description="本轮待撤回的 PENDING 生成产物 artifact_id")],
    ) -> str:
        clean_id = artifact_id.strip() if isinstance(artifact_id, str) else ""
        if not clean_id:
            raise ToolException("artifact_id 不能为空")
        storage_key: str | None = None
        filename = ""
        async with context.sessions.begin() as db:
            await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            item = await db.scalar(
                select(Artifact).where(
                    Artifact.id == clean_id,
                    Artifact.run_id == context.run_id,
                    Artifact.owner_id == context.owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state == ArtifactState.PENDING,
                    Artifact.tool_result.is_(None),
                    Artifact.is_deleted == 0,
                    Artifact.status == 1,
                )
            )
            if item is None:
                raise ToolException("未找到本轮可撤回的待发布交付文件（仅支持删除本轮 PENDING 状态生成产物）")
            storage_key = item.storage_key
            filename = item.filename
            await db.execute(delete(ArtifactSource).where(ArtifactSource.target_artifact_id == item.id))
            await db.delete(item)
        if storage_key:
            root = artifact_root(settings.artifact)
            try:
                if using_s3(settings.artifact):
                    await delete_blob(root, storage_key, settings=settings.artifact)
                else:
                    storage_path(root, storage_key).unlink(missing_ok=True)
            except OSError:
                pass
        return json.dumps(
            {
                "deleted": True,
                "artifact_id": clean_id,
                "filename": filename,
            },
            ensure_ascii=False,
        )

    delete_session_file.handle_tool_error = True
    return delete_session_file
