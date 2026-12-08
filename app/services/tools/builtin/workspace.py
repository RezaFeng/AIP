import json
import re
from typing import Annotated, Literal

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field

from app.core.settings import AppSettings
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox.contract import MAX_WORKSPACE_TEXT_BYTES, SandboxInstance
from app.services.tools.sandbox.grep_kernel import (
    DEFAULT_GREP_RESULTS,
    MAX_GREP_CONTEXT_LINES,
    MAX_GREP_RESULTS_LIMIT,
    WorkspaceGrepQuery,
    compile_workspace_glob,
    is_binary_bytes,
    is_noise_relpath,
    normalize_workspace_relpath,
)
from app.services.tools.sandbox.sessions import SandboxSessionManager, resolve_tool_sandbox_manager


DEFAULT_READ_MAX_LINES = 200
MAX_READ_LINES_LIMIT = 500
MAX_READ_LINE_CHARS = 2000
MAX_READ_OUTPUT_CHARS = 32000
DEFAULT_GLOB_MAX_RESULTS = 100
MAX_GLOB_RESULTS_LIMIT = 500
EDIT_PREVIEW_CONTEXT_LINES = 3
_LINE_PREFIX_RE = re.compile(r"^\s*\d+\t")


async def acquire_workspace_instance(
    context: ToolContext,
    manager: SandboxSessionManager,
    settings: AppSettings,
) -> SandboxInstance:
    async with context.sessions() as db:
        run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
    handle = await manager.acquire_for_run(context.sessions, run, settings)
    return handle.instance


def _format_numbered_lines(lines: list[str], start_line: int, end_line: int) -> tuple[str, int]:
    rendered: list[str] = []
    total_chars = 0
    actual_end = start_line - 1
    for line_no in range(start_line, end_line + 1):
        raw_line = lines[line_no - 1]
        if len(raw_line) > MAX_READ_LINE_CHARS:
            raw_line = f"{raw_line[:MAX_READ_LINE_CHARS]}... [单行超长已截断，原长 {len(raw_line)} 字符]"
        formatted = f"{line_no:>4}\t{raw_line}"
        projected = total_chars + len(formatted) + (1 if rendered else 0)
        if rendered and projected > MAX_READ_OUTPUT_CHARS:
            break
        if not rendered and len(formatted) > MAX_READ_OUTPUT_CHARS:
            formatted = formatted[: MAX_READ_OUTPUT_CHARS - 24] + "... [已按上限截断]"
            rendered.append(formatted)
            actual_end = line_no
            break
        rendered.append(formatted)
        total_chars = projected
        actual_end = line_no
    return "\n".join(rendered), actual_end


def _apply_workspace_edit(
    raw: bytes,
    old_text: str,
    new_text: str,
    *,
    replace_all: bool,
) -> tuple[bytes, int, int, int, str]:
    if not isinstance(old_text, str) or not old_text:
        raise ValueError("old_text 不能为空")
    if not isinstance(new_text, str):
        raise ValueError("new_text 必须为字符串")
    if old_text == new_text:
        raise ValueError("new_text 与 old_text 相同，无需修改")
    if is_binary_bytes(raw):
        raise ValueError("该文件为二进制格式，无法作为纯文本编辑，请通过 execute_python 处理")

    current = raw.decode("utf-8", errors="replace")
    uses_crlf = "\r\n" in current and "\r\n" not in old_text
    working_current = current.replace("\r\n", "\n") if uses_crlf else current
    working_old = old_text.replace("\r\n", "\n") if uses_crlf else old_text
    working_new = new_text.replace("\r\n", "\n") if uses_crlf else new_text

    occurrences = working_current.count(working_old)
    if occurrences == 0:
        old_lines = working_old.splitlines(keepends=True)
        if old_lines and any(_LINE_PREFIX_RE.match(line) for line in old_lines):
            stripped_old = "".join(_LINE_PREFIX_RE.sub("", line, count=1) for line in old_lines)
            if stripped_old != working_old and working_current.count(stripped_old) > 0:
                raise ValueError(
                    "未在文件中找到匹配的 old_text；检测到传入内容包含 read_workspace_file 的行号前缀（'行号\\t'），"
                    "请去掉行号前缀仅保留纯原文后重试"
                )
        raise ValueError("未在文件中找到匹配的 old_text，请先用 read_workspace_file 核对原文")
    if occurrences > 1 and not replace_all:
        raise ValueError(f"old_text 在文件中出现 {occurrences} 次，请补充上下文使其唯一或设 replace_all=True")

    first_pos = working_current.find(working_old)
    first_edit_line = working_current.count("\n", 0, first_pos) + 1
    updated_working = (
        working_current.replace(working_old, working_new)
        if replace_all
        else working_current.replace(working_old, working_new, 1)
    )
    replaced = occurrences if replace_all else 1

    updated_lines = updated_working.splitlines()
    total_lines = len(updated_lines)
    new_span = max(1, len(working_new.splitlines()))
    preview_start = max(1, first_edit_line - EDIT_PREVIEW_CONTEXT_LINES)
    preview_end = min(total_lines, first_edit_line + new_span - 1 + EDIT_PREVIEW_CONTEXT_LINES)
    preview, _ = _format_numbered_lines(updated_lines, preview_start, preview_end) if total_lines else ("", 0)

    final_text = updated_working.replace("\n", "\r\n") if uses_crlf else updated_working
    return final_text.encode("utf-8"), replaced, first_edit_line, total_lines, preview


def write_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = resolve_tool_sandbox_manager(context, sandbox_manager)

    @tool(
        "write_workspace_file",
        description=(
            "在会话持久化工作区 /workspace 中创建、覆写或追加 UTF-8 文本文件（自动创建子目录），返回路径、字节大小与总行数。\n"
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
            rel_posix = normalize_workspace_relpath(path)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        instance = await acquire_workspace_instance(context, manager, settings)
        try:
            byte_size = await instance.write_file(rel_posix, data, append=bool(append))
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        if append:
            try:
                saved = await instance.read_file(rel_posix)
                total_lines = len(saved.decode("utf-8", errors="replace").splitlines())
            except FileNotFoundError:
                total_lines = len(content.splitlines())
        else:
            total_lines = len(content.splitlines())
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "byte_size": byte_size,
                "total_lines": total_lines,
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
    manager = resolve_tool_sandbox_manager(context, sandbox_manager)

    @tool(
        "edit_workspace_file",
        description=(
            "对 /workspace 中已有 UTF-8 文本文件执行精确字符串替换，并返回修改位置附近的带行号预览片段（preview）与最新总行数。\n"
            "匹配规则：修改已有脚本、数据或文稿时始终优先使用本工具而非 write_workspace_file 整文件覆写或 execute_bash 的 sed；"
            "编辑前须先用 read_workspace_file 核对最新原文，old_text 必须与纯原文字符、空格和缩进完全一致（严禁把 read_workspace_file 返回的 '行号\\t' 前缀带入 old_text）。"
            "默认 replace_all=False 时要求 old_text 唯一匹配一次（出现多处请补充上下文或设 replace_all=True）；自动兼容 CRLF/LF 行尾并保留原文件换行风格。"
        ),
    )
    async def edit_workspace_file(
        path: Annotated[str, Field(description="相对于 /workspace 的已有文本文件路径")],
        old_text: Annotated[str, Field(description="待替换的精确纯原文片段（保留原缩进与换行，勿包含 read_workspace_file 的行号前缀）")],
        new_text: Annotated[str, Field(description="替换后的新文本片段（须与 old_text 不同）")],
        replace_all: Annotated[bool, Field(default=False, description="为 True 时替换文件中全部匹配项；为 False（默认）时要求仅唯一匹配一次")] = False,
    ) -> str:
        try:
            rel_posix = normalize_workspace_relpath(path)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        instance = await acquire_workspace_instance(context, manager, settings)
        try:
            raw = await instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolException(f"工作区文件不存在：{rel_posix}") from None
        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException("该文件体积过大，请通过 execute_python 处理")
        try:
            updated_bytes, replaced, first_edit_line, total_lines, preview = _apply_workspace_edit(
                raw,
                old_text,
                new_text,
                replace_all=bool(replace_all),
            )
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        if len(updated_bytes) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException(f"单个工作区文本文件不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
        try:
            byte_size = await instance.write_file(rel_posix, updated_bytes, append=False)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "replacements": replaced,
                "first_edit_line": first_edit_line,
                "total_lines": total_lines,
                "byte_size": byte_size,
                "preview": preview,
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
    manager = resolve_tool_sandbox_manager(context, sandbox_manager)

    @tool(
        "read_workspace_file",
        description=(
            "按 1-based 行号范围分页读取会话沙箱 /workspace 内的 UTF-8 文本文件（包含已挂载的 skills/<技能名>/ 静态参考文档），"
            "输出带 '行号\\t原文' 视图（行号前缀仅供定位，传给 edit_workspace_file 时须去除前缀）。\n"
            "返回 JSON 包含 total_lines、start_line、end_line、has_more、next_start_line 与 content；单行超 2000 字符或单页总长超 32000 字符时自动安全截断并在完整行收口。"
            "边界说明：先用 grep_workspace_files 定位行号再用本工具精准读取片段可大幅节省上下文；二进制文档（.docx/.xlsx/.pptx/.pdf/图片）无法直接文本读取，请改用 execute_python；"
            "外部上传附件位于只读 /input/<文件名> 或按 artifact_id 调用 read_session_file 读取。"
        ),
    )
    async def read_workspace_file(
        path: Annotated[str, Field(description="相对于 /workspace 的文件路径（如 drafts/outline.md 或 skills/<技能名>/references/guide.md）")],
        start_line: Annotated[int, Field(default=1, ge=1, description="起始行号（从 1 开始，默认 1）")] = 1,
        max_lines: Annotated[int, Field(default=DEFAULT_READ_MAX_LINES, ge=1, le=MAX_READ_LINES_LIMIT, description="单次最多读取行数（1 至 500，默认 200）")] = DEFAULT_READ_MAX_LINES,
    ) -> str:
        if type(start_line) is not int or start_line < 1 or type(max_lines) is not int or not 1 <= max_lines <= MAX_READ_LINES_LIMIT:
            raise ToolException(f"start_line 须为不小于 1 的整数且 max_lines 须在 1 至 {MAX_READ_LINES_LIMIT} 之间")
        try:
            rel_posix = normalize_workspace_relpath(path)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        instance = await acquire_workspace_instance(context, manager, settings)
        try:
            raw = await instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolException(f"工作区文件不存在：{rel_posix}") from None
        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolException("该文件体积过大，请通过 execute_python 处理")
        if is_binary_bytes(raw):
            raise ToolException("该文件为二进制格式（如 Office、PDF 或图片），无法作为纯文本直接读取，请通过 execute_python 解析处理")

        lines = raw.decode("utf-8", errors="replace").splitlines()
        total_lines = len(lines)
        if total_lines == 0:
            return json.dumps(
                {
                    "path": rel_posix,
                    "workspace_path": f"/workspace/{rel_posix}",
                    "total_lines": 0,
                    "start_line": 1,
                    "end_line": 0,
                    "has_more": False,
                    "next_start_line": None,
                    "content": "",
                },
                ensure_ascii=False,
            )
        if start_line > total_lines:
            raise ToolException(f"start_line={start_line} 超出文件总行数（共 {total_lines} 行）")

        requested_end = min(total_lines, start_line + max_lines - 1)
        content, actual_end = _format_numbered_lines(lines, start_line, requested_end)
        has_more = actual_end < total_lines
        return json.dumps(
            {
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
                "total_lines": total_lines,
                "start_line": start_line,
                "end_line": actual_end,
                "has_more": has_more,
                "next_start_line": actual_end + 1 if has_more else None,
                "content": content,
            },
            ensure_ascii=False,
        )

    read_workspace_file.handle_tool_error = True
    return read_workspace_file


def glob_workspace_files_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = resolve_tool_sandbox_manager(context, sandbox_manager)

    @tool(
        "glob_workspace_files",
        description=(
            "按通配符模式与目录范围检索会话沙箱 /workspace 内的工作区文件清单（包含已挂载的 skills/<技能名>/ 静态资产，不含外部只读 /input 目录），"
            "结果按最近修改时间倒序排列。\n"
            "使用方式：省略参数调用即列出 /workspace 全部文件；支持 ** 递归目录、* 单段通配与 {py,md,json} 大括号扩展，"
            "自动过滤 .git/__pycache__ 等噪音目录。若需查询会话级用户上传附件或已发布交付产物的 artifact_id，请改用 list_session_files。"
        ),
    )
    async def glob_workspace_files(
        pattern: Annotated[str, Field(default="**/*", description="通配符匹配模式（默认 '**/*' 列出全部文件，支持 '**/*.md'、'*.{py,json}' 等）")] = "**/*",
        path: Annotated[str, Field(default="", description="可选；限定搜索的 /workspace 子目录相对路径（留空表示整个 /workspace）")] = "",
        max_results: Annotated[int, Field(default=DEFAULT_GLOB_MAX_RESULTS, ge=1, le=MAX_GLOB_RESULTS_LIMIT, description="最多返回的文件数量（1 至 500，默认 100）")] = DEFAULT_GLOB_MAX_RESULTS,
    ) -> str:
        if type(max_results) is not int or not 1 <= max_results <= MAX_GLOB_RESULTS_LIMIT:
            raise ToolException(f"max_results 须在 1 至 {MAX_GLOB_RESULTS_LIMIT} 之间")
        try:
            base = normalize_workspace_relpath(path, allow_root=True)
            matcher = compile_workspace_glob(pattern)
        except ValueError as exc:
            raise ToolException(str(exc)) from None

        instance = await acquire_workspace_instance(context, manager, settings)
        entries = await instance.list_files()
        matched = []
        for entry in entries:
            rel = entry.path
            if base:
                if rel == base:
                    rel_for_match = rel
                elif rel.startswith(f"{base}/"):
                    rel_for_match = rel[len(base) + 1 :]
                else:
                    continue
            else:
                rel_for_match = rel
            if is_noise_relpath(rel, explicit_base=base):
                continue
            if matcher.match(rel_for_match) or matcher.match(rel):
                matched.append(entry)

        matched.sort(key=lambda item: (-item.mtime_ns, item.path))
        total_matches = len(matched)
        truncated = total_matches > max_results
        sliced = matched[:max_results]
        return json.dumps(
            {
                "path": f"/workspace/{base}" if base else "/workspace",
                "pattern": pattern,
                "total_matches": total_matches,
                "truncated": truncated,
                "files": [
                    {
                        "path": item.path,
                        "workspace_path": f"/workspace/{item.path}",
                        "byte_size": item.byte_size,
                    }
                    for item in sliced
                ],
            },
            ensure_ascii=False,
        )

    glob_workspace_files.handle_tool_error = True
    return glob_workspace_files


def grep_workspace_files_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = resolve_tool_sandbox_manager(context, sandbox_manager)

    @tool(
        "grep_workspace_files",
        description=(
            "在会话沙箱 /workspace 文本文件（含已挂载的 skills/<技能名>/ 参考文档）中按正则表达式或精确字面量检索内容，"
            "返回 1-based 行号与可选上下文行（命中行标 '行号:'，上下文行标 '行号-'），自动跳过二进制文件与噪音目录。\n"
            "使用技巧：检索代码符号或含括号/方括号的文本时设 fixed_strings=True 可避免正则转义出错；大范围定位文件时先用 output_mode='files_with_matches' 节省上下文，"
            "命中具体行号后再配合 read_workspace_file(start_line, max_lines) 精读片段。"
        ),
    )
    async def grep_workspace_files(
        pattern: Annotated[str, Field(description="待检索的正则表达式或字面量关键词（非空字符串）")],
        path: Annotated[str, Field(default="", description="可选；限定检索的 /workspace 子目录或单文件相对路径，留空检索整个 /workspace")] = "",
        include: Annotated[str, Field(default="", description="可选；按文件名通配符过滤（如 '*.py'、'**/*.{md,json}'）")] = "",
        fixed_strings: Annotated[bool, Field(default=False, description="为 True 时按字面量精确子串匹配，不解析正则元字符")] = False,
        case_sensitive: Annotated[bool, Field(default=True, description="是否区分大小写（默认 True）")] = True,
        context_lines: Annotated[int, Field(default=0, ge=0, le=MAX_GREP_CONTEXT_LINES, description="命中行前后各展示的上下文行数（0 至 5，默认 0）")] = 0,
        output_mode: Annotated[Literal["content", "files_with_matches", "count"], Field(default="content", description="输出模式：content（带行号命中正文）、files_with_matches（仅命中文件路径）或 count（按文件统计命中次数）")] = "content",
        max_results: Annotated[int, Field(default=DEFAULT_GREP_RESULTS, ge=1, le=MAX_GREP_RESULTS_LIMIT, description="最多返回的命中条目或文件数（1 至 200，默认 50）")] = DEFAULT_GREP_RESULTS,
    ) -> str:
        query = WorkspaceGrepQuery(
            pattern=pattern,
            path=path,
            include=include,
            fixed_strings=bool(fixed_strings),
            case_sensitive=bool(case_sensitive),
            context_lines=context_lines,
            output_mode=output_mode,
            max_results=max_results,
        )
        instance = await acquire_workspace_instance(context, manager, settings)
        try:
            result = await instance.grep_files(query)
        except (FileNotFoundError, ValueError) as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(result, ensure_ascii=False)

    grep_workspace_files.handle_tool_error = True
    return grep_workspace_files
