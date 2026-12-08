import json
from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from typing import Annotated

from app.core.settings import AppSettings
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox.provider import MAX_WORKSPACE_TEXT_BYTES, validate_sandbox_relpath
from app.services.tools.sandbox.sessions import SandboxSessionManager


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
        description=(
            "在会话持久化工作区 /workspace 中创建、覆写或追加 UTF-8 文本文件（自动创建子目录）。\n"
            "使用规范：append=False（默认）将整文件覆盖已有目标；修改已有文件时优先使用 edit_workspace_file 做局部精确替换，"
            "确需整文件覆盖已有文件前须先用 read_workspace_file 核对现有内容，避免误覆盖前序成果。\n"
            "格式与交付边界：仅用于 UTF-8 文本文件（如 .md、.txt、.json、.csv、.py、.html），严禁将纯文本伪装写入 .docx、.xlsx、.pptx、.pdf 等二进制后缀"
            "（二进制文档必须通过 execute_python 生成）；/workspace 文件为中间工作文件，不会自动生成用户下载卡片，确认作为最终交付物时请调用 publish_workspace_file。"
            "除非任务需要或用户明确要求，不要擅自创建 README.md 或多余说明文档。"
        ),
    )
    async def write_workspace_file(
        path: Annotated[str, Field(description="相对于 /workspace 的目标文件路径，如 drafts/outline.md")],
        content: Annotated[str, Field(description="待写入的非空 UTF-8 文本正文")],
        append: Annotated[bool, Field(default=False, description="为 True 时追加到文件末尾；为 False（默认）时创建或覆写整文件")] = False,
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
        description=(
            "对 /workspace 中已有 UTF-8 文本文件执行精确字符串替换。修改已有脚本、数据或文稿时，始终优先使用本工具而非 write_workspace_file 整文件覆写或 execute_bash 的 sed。\n"
            "匹配规则：若尚未查看目标文件最新原文，编辑前须先调用 read_workspace_file 核对内容；old_text 必须与原文字符、空格及缩进完全一致。"
            "默认 replace_all=False 时要求 old_text 在文件中唯一出现一次（如出现多处请补充前后文使其唯一，或将 replace_all 设为 True 执行全文件批量替换）。"
        ),
    )
    async def edit_workspace_file(
        path: Annotated[str, Field(description="相对于 /workspace 的已有文本文件路径")],
        old_text: Annotated[str, Field(description="待替换的精确原文片段（须保留原缩进与换行）")],
        new_text: Annotated[str, Field(description="替换后的新文本片段（须与 old_text 不同）")],
        replace_all: Annotated[bool, Field(default=False, description="为 True 时替换文件中全部匹配项；为 False（默认）时要求仅唯一匹配一次")] = False,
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
        description=(
            "按字符偏移分页读取会话沙箱 /workspace 内的 UTF-8 文本文件（同时支持读取已挂载的 inputs/<文件名> 文本文件）。\n"
            "返回 JSON 包含 total_chars、offset、end_offset、has_more、next_offset 与 content；若 has_more 为 True，可按返回的 next_offset 续读后续分片。\n"
            "边界说明：仅支持读取单个文件（查看目录列表请调用 list_workspace_files）；二进制文件或超大文件请通过 execute_python 解析，按 artifact_id 读取会话附件或交付物请调用 read_session_file。"
        ),
    )
    async def read_workspace_file(
        path: Annotated[str, Field(description="相对于 /workspace 的文件路径（可包含 inputs/<文件名> 或 skills/<技能名>/...）")],
        offset: Annotated[int, Field(default=0, ge=0, description="起始字符偏移量（非负整数，默认 0）")] = 0,
        max_chars: Annotated[int, Field(default=8000, ge=1, le=16000, description="单次最多读取字符数（1 至 16000，默认 8000）")] = 8000,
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
        description=(
            "列出会话沙箱 /workspace 目录中当前存在的所有文件相对路径、沙箱路径与字节大小（包含已同步的 inputs/ 输入文件与已挂载的 skills/<技能名>/ 静态资产）。\n"
            "职责边界：查看沙箱内中间草稿、脚本或待发布的本地文件时使用本工具；若需查询会话级用户上传附件或已发布交付产物的 artifact_id，请改用 list_session_files。"
        ),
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
