import json
from typing import Annotated

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field

from app.core.settings import AppSettings
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox_provider import MAX_WORKSPACE_TEXT_BYTES, validate_sandbox_relpath
from app.services.tools.sandbox_sessions import SandboxSessionManager


def _apply_exact_text_edit(current: str, old_text: str, new_text: str, *, replace_all: bool) -> tuple[str, int]:
    if not isinstance(old_text, str) or not old_text:
        raise ValueError("old_text 不能为空")
    if not isinstance(new_text, str):
        raise ValueError("new_text 必须为字符串")
    if old_text == new_text:
        raise ValueError("new_text 与 old_text 相同，无需修改")
    occurrences = current.count(old_text)
    if occurrences == 0:
        raise ValueError("未在文件中找到匹配的 old_text，请先用 read_workspace_file 核对原文")
    if occurrences > 1 and not replace_all:
        raise ValueError(f"old_text 在文件中出现 {occurrences} 次，请补充上下文使其唯一或设 replace_all=True")
    updated = current.replace(old_text, new_text) if replace_all else current.replace(old_text, new_text, 1)
    return updated, occurrences if replace_all else 1


def _resolve_manager(settings: AppSettings, sandbox_manager: SandboxSessionManager | None) -> SandboxSessionManager:
    return sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=settings)


def write_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = _resolve_manager(settings, sandbox_manager)

    @tool(
        "write_workspace_file",
        description="写入或追加 /workspace 中间文本文件（支持子目录，不自动入交付卡片；交付请用 publish_workspace_file）。",
    )
    async def write_workspace_file(
        path: Annotated[str, Field(description="相对路径，如 drafts/outline.md")],
        content: Annotated[str, Field(description="UTF-8 文本")],
        append: Annotated[bool, Field(default=False, description="是否追加写入")] = False,
    ) -> str:
        if not isinstance(content, str) or not content:
            raise ToolException("content 不能为空")
        data = content.encode("utf-8")
        if len(data) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException(f"单次写入内容不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
        try:
            rel_posix = validate_sandbox_relpath(path, allow_inputs=False)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        handle = await manager.acquire_for_run(context.sessions, run, settings)
        try:
            byte_size = await handle.instance.write_file(rel_posix, data, append=bool(append))
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "byte_size": byte_size,
                "mode": "append" if append else "overwrite",
            },
            ensure_ascii=False,
        )

    write_workspace_file.handle_tool_error = True
    return write_workspace_file


def edit_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = _resolve_manager(settings, sandbox_manager)

    @tool(
        "edit_workspace_file",
        description="精确替换 /workspace 文本文件局部内容（改代码或改稿优先用此工具，勿用 sed）。",
    )
    async def edit_workspace_file(
        path: Annotated[str, Field(description="相对路径")],
        old_text: Annotated[str, Field(description="待替换原文片段")],
        new_text: Annotated[str, Field(description="替换后新文本")],
        replace_all: Annotated[bool, Field(default=False, description="是否替换全部匹配")] = False,
    ) -> str:
        try:
            rel_posix = validate_sandbox_relpath(path, allow_inputs=False)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        handle = await manager.acquire_for_run(context.sessions, run, settings)
        try:
            raw = await handle.instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolException(f"工作区文件不存在：{rel_posix}") from None
        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException("该文件体积过大，请通过 execute_python 处理")
        current = raw.decode("utf-8", errors="replace")
        try:
            updated, replaced = _apply_exact_text_edit(current, old_text, new_text, replace_all=bool(replace_all))
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        data = updated.encode("utf-8")
        if len(data) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException(f"单个工作区文本文件不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
        try:
            byte_size = await handle.instance.write_file(rel_posix, data, append=False)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "replacements": replaced,
                "byte_size": byte_size,
            },
            ensure_ascii=False,
        )

    edit_workspace_file.handle_tool_error = True
    return edit_workspace_file


def read_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = _resolve_manager(settings, sandbox_manager)

    @tool(
        "read_workspace_file",
        description="分页读取 /workspace 文本文件。",
    )
    async def read_workspace_file(
        path: Annotated[str, Field(description="相对路径")],
        offset: Annotated[int, Field(default=0, ge=0, description="字符偏移")] = 0,
        max_chars: Annotated[int, Field(default=8000, ge=1, le=16000, description="最多字符数")] = 8000,
    ) -> str:
        if type(offset) is not int or offset < 0 or type(max_chars) is not int or not 1 <= max_chars <= 16000:
            raise ToolException("offset 须为非负整数且 max_chars 须在 1 至 16000 之间")
        try:
            rel_posix = validate_sandbox_relpath(path, allow_inputs=True)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        handle = await manager.acquire_for_run(context.sessions, run, settings)
        try:
            raw = await handle.instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolException(f"工作区文件不存在：{rel_posix}") from None
        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException("该文件体积过大，请通过 execute_python 处理")
        text = raw.decode("utf-8", errors="replace")
        if offset > len(text):
            raise ToolException("offset 超出文件总字符长度")
        chunk = text[offset : offset + max_chars]
        end_offset = offset + len(chunk)
        has_more = end_offset < len(text)
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "total_chars": len(text),
                "offset": offset,
                "end_offset": end_offset,
                "has_more": has_more,
                "next_offset": end_offset if has_more else None,
                "content": chunk,
            },
            ensure_ascii=False,
        )

    read_workspace_file.handle_tool_error = True
    return read_workspace_file


def list_workspace_files_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = _resolve_manager(settings, sandbox_manager)

    @tool(
        "list_workspace_files",
        description="列出 /workspace 文件及大小。",
    )
    async def list_workspace_files() -> str:
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        handle = await manager.acquire_for_run(context.sessions, run, settings)
        entries = await handle.instance.list_files(include_inputs=True)
        return json.dumps(
            [
                {
                    "path": item.path,
                    "workspace_path": f"/workspace/{item.path}",
                    "byte_size": item.byte_size,
                }
                for item in entries
            ],
            ensure_ascii=False,
        )

    list_workspace_files.handle_tool_error = True
    return list_workspace_files
