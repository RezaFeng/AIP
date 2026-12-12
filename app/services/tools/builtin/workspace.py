from collections.abc import Sequence
import json
from typing import Any

from pydantic import BaseModel, Field
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from pydantic_ai_harness import FileSystem
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.model import ModelCapability
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.artifacts.blob import artifact_root
from app.services.artifacts.store import sync_pending_workspace_artifacts
from app.services.sandbox.contract import MAX_WORKSPACE_IMAGE_BYTES, SandboxInstance
from app.services.sandbox.grep_kernel import normalize_workspace_relpath
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability, build_run_workspace
from app.services.tools.builtin.session_files import has_workspace_file_access, is_readonly_workspace_run
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
)

READONLY_INPUT_ERROR = "/input 为只读外部输入目录，请将生成或修改后的文件写入 /workspace"
READONLY_SKILLS_ERROR = "/skills 为只读技能包目录，请将生成或修改后的文件写入 /workspace"

_WORKSPACE_ALLOWED_PATTERNS = ("workspace", "workspace/**", "input", "input/**", "skills", "skills/**")
_WORKSPACE_READONLY_PATTERNS = ("input", "input/**", "skills", "skills/**")

def _fs_entry(model_name: str, display_name: str, description: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(
        model_name=model_name,
        display_name=display_name,
        description=description,
        tier="system",
        prompt_group="sandbox",
    )


_NATIVE_FS_READ_ENTRIES: tuple[ToolCatalogEntry, ...] = (
    _fs_entry("read_file", "读取工作区文件", "按行号范围读取 /workspace、只读 /input 或 /skills 文件，视觉模型下可直接查看图片"),
    _fs_entry("list_directory", "列出工作区目录", "列出 /workspace、只读 /input 或 /skills 目录条目"),
    _fs_entry("search_files", "检索工作区内容", "按正则表达式检索 /workspace、只读 /input 或 /skills 文本内容"),
    _fs_entry("find_files", "匹配工作区文件", "按通配符查找 /workspace、只读 /input 或 /skills 文件清单"),
    _fs_entry("file_info", "查看文件元信息", "查看 /workspace、/input 或 /skills 文件路径与体积信息"),
)
_NATIVE_FS_WRITE_ENTRIES: tuple[ToolCatalogEntry, ...] = (
    _fs_entry("write_file", "写入工作区文件", "在会话沙箱 /workspace 中创建或覆写 UTF-8 文本文件（拒绝写入 /input 与 /skills）"),
    _fs_entry("edit_file", "编辑工作区文件", "对会话沙箱 /workspace 文本文件执行精确片段替换"),
    _fs_entry("create_directory", "创建工作区目录", "在会话沙箱 /workspace 内创建目录"),
)
_DELETE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="delete_workspace_file",
    display_name="删除工作区文件",
    description="删除会话沙箱 /workspace 中的指定文件（拒绝操作只读 /input 与 /skills）",
    tier="system",
    prompt_group="sandbox",
)
_MOVE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="move_workspace_file",
    display_name="移动工作区文件",
    description="在会话沙箱 /workspace 内移动或重命名指定文件（拒绝操作只读 /input 与 /skills）",
    tier="system",
    prompt_group="sandbox",
)


def _resolve_writable_relpath(raw_path: str) -> str:
    stripped = raw_path.strip() if isinstance(raw_path, str) else ""
    if stripped == "/input" or stripped.startswith("/input/"):
        raise ModelRetry(READONLY_INPUT_ERROR)
    if stripped == "/skills" or stripped.startswith("/skills/"):
        raise ModelRetry(READONLY_SKILLS_ERROR)
    try:
        return normalize_workspace_relpath(raw_path)
    except ValueError as exc:
        raise ModelRetry(str(exc)) from None


async def acquire_workspace_instance(
    context: ToolContext,
    manager: SandboxSessionManager,
    settings: AppSettings,
) -> SandboxInstance:
    async with context.sessions() as db:
        run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
    handle = await manager.acquire_for_run(context.sessions, run, settings)
    return handle.instance


class _DeleteWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的待删除文件路径（不允许目录或 /input、/skills 路径）")


class _MoveWorkspaceFileArgs(BaseModel):
    source_path: str = Field(description="相对于 /workspace 的源文件路径")
    destination_path: str = Field(description="相对于 /workspace 的目标文件路径（自动创建父目录）")
    overwrite: bool = Field(default=False, description="为 True 时允许覆盖已存在的目标文件；为 False（默认）时目标已存在则拒绝")


def delete_workspace_file_tool(context: ToolContext) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def delete_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        rel_posix = _resolve_writable_relpath(args["path"])
        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            await instance.delete_file(rel_posix)
        except FileNotFoundError:
            raise ModelRetry(f"工作区文件不存在：{rel_posix}") from None
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        return json.dumps({"deleted": True, "path": rel_posix, "workspace_path": f"/workspace/{rel_posix}"}, ensure_ascii=False)

    return make_native_tool(
        name=_DELETE_WORKSPACE_ENTRY.model_name,
        description=(
            "删除会话沙箱 /workspace 内的单个工作文件（不支持删除目录，拒绝操作只读 /input 与 /skills 目录）。\n"
            "若需撤回已调用 publish_workspace_file 暂存的待发布交付卡片（PENDING 产物），请使用 delete_session_file。"
        ),
        handler=delete_workspace_file,
        args_model=_DeleteWorkspaceFileArgs,
        base_context=context,
    )


def move_workspace_file_tool(context: ToolContext) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def move_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        src_rel = _resolve_writable_relpath(args["source_path"])
        dst_rel = _resolve_writable_relpath(args["destination_path"])
        overwrite = bool(args["overwrite"])
        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            byte_size = await instance.move_file(src_rel, dst_rel, overwrite=overwrite)
        except FileNotFoundError:
            raise ModelRetry(f"工作区源文件不存在：{src_rel}") from None
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        return json.dumps(
            {
                "moved": True,
                "source_path": src_rel,
                "source_workspace_path": f"/workspace/{src_rel}",
                "destination_path": dst_rel,
                "destination_workspace_path": f"/workspace/{dst_rel}",
                "byte_size": byte_size,
                "overwrite": overwrite,
            },
            ensure_ascii=False,
        )

    return make_native_tool(
        name=_MOVE_WORKSPACE_ENTRY.model_name,
        description=(
            "在会话沙箱 /workspace 内移动或重命名单个文件（自动创建目标父目录，拒绝操作只读 /input 与 /skills 目录；默认 overwrite=False 不覆盖已有目标）。"
        ),
        handler=move_workspace_file,
        args_model=_MoveWorkspaceFileArgs,
        base_context=context,
    )


class WorkspaceToolSource:
    """基于 pydantic_ai_harness.FileSystem + 原生 WorkspaceBackend 的沙箱工作区工具源。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        *_NATIVE_FS_READ_ENTRIES,
        *_NATIVE_FS_WRITE_ENTRIES,
        _DELETE_WORKSPACE_ENTRY,
        _MOVE_WORKSPACE_ENTRY,
    )

    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        if context.sandbox_manager is None:
            return ()
        readonly = is_readonly_workspace_run(run)
        supports_vision = context.model is not None and ModelCapability.VISION in (context.model.verified_capabilities or ())

        async def _on_write(rel_posix: str, data: bytes) -> None:
            await sync_pending_workspace_artifacts(
                context.sessions,
                run.id,
                run.owner_id,
                run.lease_token or "",
                rel_posix,
                data,
                artifact_root(context.settings.artifact),
                settings=context.settings.artifact,
                redis_enabled=context.settings.run.redis_enabled,
            )

        workspace = build_run_workspace(
            manager=context.sandbox_manager,
            sessions=context.sessions,
            run=run,
            settings=context.settings,
            readonly=readonly,
            on_workspace_write=None if readonly else _on_write,
        )
        fs_capability = FileSystem(
            root_dir="/",
            allowed_patterns=_WORKSPACE_ALLOWED_PATTERNS,
            read_only_patterns=_WORKSPACE_READONLY_PATTERNS,
            read_only=readonly,
            max_read_lines=500,
            max_read_chars=32000,
            max_line_chars=2000,
            max_media_bytes=MAX_WORKSPACE_IMAGE_BYTES if supports_vision else 1,
            max_find_results=500,
            max_search_results=200,
        )
        return (SandboxWorkspaceCapability(workspace), fs_capability)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        readonly = is_readonly_workspace_run(run)
        specs: list[ToolSpec] = [
            ToolSpec(
                name=entry.model_name,
                factory=None,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=entry.display_name,
                prompt_group=entry.prompt_group,
                require_active_on_resolve=False,
                uses_execution_slot=False,
            )
            for entry in _NATIVE_FS_READ_ENTRIES
        ]
        if readonly:
            return tuple(specs)
        specs.extend(
            ToolSpec(
                name=entry.model_name,
                factory=None,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name=entry.display_name,
                prompt_group=entry.prompt_group,
                require_active_on_resolve=False,
                uses_execution_slot=False,
            )
            for entry in _NATIVE_FS_WRITE_ENTRIES
        )
        specs.extend(
            (
                ToolSpec(
                    name=_DELETE_WORKSPACE_ENTRY.model_name,
                    factory=delete_workspace_file_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_DELETE_WORKSPACE_ENTRY.display_name,
                    prompt_group=_DELETE_WORKSPACE_ENTRY.prompt_group,
                    uses_execution_slot=False,
                ),
                ToolSpec(
                    name=_MOVE_WORKSPACE_ENTRY.model_name,
                    factory=move_workspace_file_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_MOVE_WORKSPACE_ENTRY.display_name,
                    prompt_group=_MOVE_WORKSPACE_ENTRY.prompt_group,
                    uses_execution_slot=False,
                ),
            )
        )
        return tuple(specs)
