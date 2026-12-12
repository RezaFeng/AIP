from collections.abc import Sequence
import json
from pathlib import Path
import re
from typing import Any, Literal

from pydantic import BaseModel, Field
from pydantic_ai.messages import BinaryContent
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.model import ModelCapability
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.artifacts.blob import artifact_root
from app.services.artifacts.store import sync_pending_workspace_artifacts
from app.services.sandbox.contract import MAX_WORKSPACE_IMAGE_BYTES, MAX_WORKSPACE_TEXT_BYTES, SandboxInstance
from app.services.sandbox.grep_kernel import (
    DEFAULT_GREP_RESULTS,
    MAX_GREP_CONTEXT_LINES,
    MAX_GREP_RESULTS_LIMIT,
    WorkspaceGrepQuery,
    compile_workspace_glob,
    is_binary_bytes,
    is_noise_relpath,
    normalize_input_relpath,
    normalize_skill_relpath,
    normalize_workspace_relpath,
)
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.builtin.session_files import has_workspace_file_access, is_readonly_workspace_run
from app.services.tools.execution import ToolFeedbackError
from app.services.tools.registry import (
    BoundTool,
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_bound_tool,
)


DEFAULT_READ_MAX_LINES = 200
MAX_READ_LINES_LIMIT = 500
MAX_READ_LINE_CHARS = 2000
MAX_READ_OUTPUT_CHARS = 32000
DEFAULT_GLOB_MAX_RESULTS = 100
MAX_GLOB_RESULTS_LIMIT = 500
EDIT_PREVIEW_CONTEXT_LINES = 3
MAX_WORKSPACE_EDIT_ITEMS = 50
READONLY_INPUT_ERROR = "/input 为只读外部输入目录，请将生成或修改后的文件写入 /workspace"
READONLY_SKILLS_ERROR = "/skills 为只读技能包目录，请将生成或修改后的文件写入 /workspace"
NO_VISION_ERROR = "当前模型不支持视觉图片直接查看，请改用 execute_python（如 Pillow）检查图片尺寸或像素属性"
_LINE_PREFIX_RE = re.compile(r"^\s*\d+\t")
_IMAGE_MIME_BY_SUFFIX: dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
}


class WorkspaceEditItem(BaseModel):
    old_text: str = Field(description="待替换的精确纯原文片段（保留原缩进与换行，勿包含 read_workspace_file 的行号前缀）")
    new_text: str = Field(description="替换后的新文本片段（须与 old_text 不同）")
    replace_all: bool = Field(default=False, description="为 True 时替换文件中全部匹配项；为 False（默认）时要求仅唯一匹配一次")


def _is_input_path(raw_path: str) -> bool:
    if not isinstance(raw_path, str):
        return False
    stripped = raw_path.strip()
    return stripped == "/input" or stripped.startswith("/input/")


def _is_skills_path(raw_path: str) -> bool:
    if not isinstance(raw_path, str):
        return False
    stripped = raw_path.strip()
    return stripped == "/skills" or stripped.startswith("/skills/")


def _resolve_writable_relpath(raw_path: str) -> str:
    if _is_input_path(raw_path):
        raise ToolFeedbackError(READONLY_INPUT_ERROR)
    if _is_skills_path(raw_path):
        raise ToolFeedbackError(READONLY_SKILLS_ERROR)
    try:
        return normalize_workspace_relpath(raw_path)
    except ValueError as exc:
        raise ToolFeedbackError(str(exc)) from None


def _resolve_readable_target(raw_path: str, *, allow_root: bool) -> tuple[Literal["workspace", "input", "skills"], str]:
    try:
        if _is_input_path(raw_path):
            return "input", normalize_input_relpath(raw_path, allow_root=allow_root)
        if _is_skills_path(raw_path):
            return "skills", normalize_skill_relpath(raw_path, allow_root=allow_root)
        return "workspace", normalize_workspace_relpath(raw_path, allow_root=allow_root)
    except ValueError as exc:
        raise ToolFeedbackError(str(exc)) from None


async def _acquire_workspace_run_and_instance(
    context: ToolContext,
    manager: SandboxSessionManager,
    settings: AppSettings,
) -> tuple[AgentRun, SandboxInstance]:
    async with context.sessions() as db:
        run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
    handle = await manager.acquire_for_run(context.sessions, run, settings)
    return run, handle.instance


async def acquire_workspace_instance(
    context: ToolContext,
    manager: SandboxSessionManager,
    settings: AppSettings,
) -> SandboxInstance:
    _, instance = await _acquire_workspace_run_and_instance(context, manager, settings)
    return instance


def _format_numbered_lines(lines: list[str], start_line: int, end_line: int, *, char_budget: int = MAX_READ_OUTPUT_CHARS) -> tuple[str, int]:
    rendered: list[str] = []
    total_chars = 0
    actual_end = start_line - 1
    for line_no in range(start_line, end_line + 1):
        raw_line = lines[line_no - 1]
        if len(raw_line) > MAX_READ_LINE_CHARS:
            raw_line = f"{raw_line[:MAX_READ_LINE_CHARS]}... [单行超长已截断，原长 {len(raw_line)} 字符]"
        formatted = f"{line_no:>4}\t{raw_line}"
        projected = total_chars + len(formatted) + (1 if rendered else 0)
        if rendered and projected > char_budget:
            break
        if not rendered and len(formatted) > char_budget:
            formatted = formatted[: max(0, char_budget - 24)] + "... [已按上限截断]"
            rendered.append(formatted)
            actual_end = line_no
            break
        rendered.append(formatted)
        total_chars = projected
        actual_end = line_no
    return "\n".join(rendered), actual_end


class _WriteWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的目标文件路径，如 drafts/outline.md")
    content: str = Field(description="待写入的非空 UTF-8 文本正文")
    append: bool = Field(default=False, description="为 True 时追加到文件末尾；为 False（默认）时创建或覆写整文件")


class _EditWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的已有文本文件路径")
    old_text: str | None = Field(default=None, description="单次替换模式下的待替换精确纯原文片段（与 edits 二选一）")
    new_text: str | None = Field(default=None, description="单次替换模式下的替换后新文本片段（与 edits 二选一）")
    replace_all: bool = Field(
        default=False,
        description="单次替换模式下为 True 时替换文件中全部匹配项；为 False（默认）时要求仅唯一匹配一次",
    )
    edits: list[WorkspaceEditItem] | None = Field(
        default=None,
        description="批量原子替换项列表（最多 50 项，按顺序依次应用；任一项失败则整批中止且不落盘）",
    )


class _ReadWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的文件路径，或 /workspace/...、/input/<文件名>、/skills/<技能名>/... 路径")
    start_line: int = Field(default=1, ge=1, description="起始行号（从 1 开始，默认 1）")
    max_lines: int = Field(
        default=DEFAULT_READ_MAX_LINES,
        ge=1,
        le=MAX_READ_LINES_LIMIT,
        description="单次最多读取行数（1 至 500，默认 200）",
    )


class _GlobWorkspaceFilesArgs(BaseModel):
    pattern: str = Field(default="**/*", description="通配符匹配模式（默认 '**/*' 列出全部文件，支持 '**/*.md'、'*.{py,json}' 等）")
    path: str = Field(
        default="",
        description="可选；限定搜索的 /workspace 子目录相对路径，或 /input、/skills、/skills/<技能名>（留空表示整个 /workspace）",
    )
    max_results: int = Field(
        default=DEFAULT_GLOB_MAX_RESULTS,
        ge=1,
        le=MAX_GLOB_RESULTS_LIMIT,
        description="最多返回的文件数量（1 至 500，默认 100）",
    )


class _GrepWorkspaceFilesArgs(BaseModel):
    pattern: str = Field(description="待检索的正则表达式或字面量关键词（非空字符串）")
    path: str = Field(
        default="",
        description=(
            "可选；限定检索的 /workspace 子目录/单文件相对路径，"
            "或 /input、/input/<文件名>、/skills、/skills/<技能名>（留空检索整个 /workspace）"
        ),
    )
    include: str = Field(default="", description="可选；按文件名通配符过滤（如 '*.py'、'**/*.{md,json}'）")
    fixed_strings: bool = Field(default=False, description="为 True 时按字面量精确子串匹配，不解析正则元字符")
    case_sensitive: bool = Field(default=True, description="是否区分大小写（默认 True）")
    context_lines: int = Field(default=0, ge=0, le=MAX_GREP_CONTEXT_LINES, description="命中行前后各展示的上下文行数（0 至 5，默认 0）")
    output_mode: Literal["content", "files_with_matches", "count"] = Field(
        default="content",
        description="输出模式：content（带行号命中正文）、files_with_matches（仅命中文件路径）或 count（按文件统计命中次数）",
    )
    max_results: int = Field(
        default=DEFAULT_GREP_RESULTS,
        ge=1,
        le=MAX_GREP_RESULTS_LIMIT,
        description="最多返回的命中条目或文件数（1 至 200，默认 50）",
    )


class _DeleteWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的待删除文件路径（不允许目录或 /input 路径）")


class _MoveWorkspaceFileArgs(BaseModel):
    source_path: str = Field(description="相对于 /workspace 的源文件路径")
    destination_path: str = Field(description="相对于 /workspace 的目标文件路径（自动创建父目录）")
    overwrite: bool = Field(default=False, description="为 True 时允许覆盖已存在的目标文件；为 False（默认）时目标已存在则拒绝")


def write_workspace_file_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def write_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        path: str = args["path"]
        content: str = args["content"]
        append: bool = args["append"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        rel_posix = _resolve_writable_relpath(path)
        if not isinstance(content, str) or not content:
            raise ToolFeedbackError("content 不能为空")
        data = content.encode("utf-8")
        if len(data) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolFeedbackError(f"单次写入内容不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            byte_size = await instance.write_file(rel_posix, data, append=bool(append))
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None
        latest_bytes = data
        if append:
            try:
                saved = await instance.read_file(rel_posix)
                latest_bytes = saved
                total_lines = len(saved.decode("utf-8", errors="replace").splitlines())
            except FileNotFoundError:
                total_lines = len(content.splitlines())
        else:
            total_lines = len(content.splitlines())
        refreshed = await sync_pending_workspace_artifacts(
            ctx.sessions,
            ctx.run_id,
            ctx.owner_id,
            ctx.lease_token,
            rel_posix,
            latest_bytes,
            artifact_root(active_settings.artifact),
            settings=active_settings.artifact,
            redis_enabled=active_settings.run.redis_enabled,
        )
        payload: dict[str, Any] = {
            "path": rel_posix,
            "workspace_path": f"/workspace/{rel_posix}",
            "byte_size": byte_size,
            "total_lines": total_lines,
            "mode": "append" if append else "overwrite",
        }
        if refreshed:
            payload["refreshed_deliverables"] = refreshed
        return json.dumps(payload, ensure_ascii=False)

    return make_bound_tool(
        name="write_workspace_file",
        description=(
            "在会话持久化工作区 /workspace 中创建、覆写或追加 UTF-8 文本文件（自动创建子目录，拒绝写入只读 /input 与 /skills），返回路径、字节大小与总行数。\n"
            "使用规范：append=False（默认）将整文件覆盖已有目标；修改已有文件时优先使用 edit_workspace_file 做局部精确替换，"
            "确需整文件覆盖已有文件前须先用 read_workspace_file 核对现有内容，避免误覆盖前序成果。\n"
            "格式与交付边界：仅用于 UTF-8 文本文件（如 .md、.txt、.json、.csv、.py、.html），严禁将纯文本伪装写入 .docx、.xlsx、.pptx、.pdf 等二进制后缀"
            "（二进制文档必须通过 execute_python 生成）；/workspace 文件为中间工作文件，"
            "不会自动生成用户下载卡片，确认作为最终交付物时请调用 publish_workspace_file。"
            "除非任务需要或用户明确要求，不要擅自创建 README.md 或多余说明文档。"
        ),
        handler=write_workspace_file,
        args_model=_WriteWorkspaceFileArgs,
        base_context=context,
    )


def edit_workspace_file_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def edit_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        path: str = args["path"]
        old_text: str | None = args["old_text"]
        new_text: str | None = args["new_text"]
        replace_all: bool = args["replace_all"]
        edits: list[WorkspaceEditItem] | None = args["edits"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        rel_posix = _resolve_writable_relpath(path)
        is_batch = edits is not None
        normalized_edits: list[WorkspaceEditItem] = []
        if is_batch:
            if old_text is not None or new_text is not None:
                raise ToolFeedbackError("请仅选择单次替换（old_text/new_text）或批量替换（edits）之一，勿同时传入")
            if not isinstance(edits, list) or len(edits) == 0:
                raise ToolFeedbackError("edits 不能为空列表")
            if len(edits) > MAX_WORKSPACE_EDIT_ITEMS:
                raise ToolFeedbackError(f"edits 最多包含 {MAX_WORKSPACE_EDIT_ITEMS} 项")
            for idx, item in enumerate(edits, start=1):
                if isinstance(item, WorkspaceEditItem):
                    parsed_item = item
                elif isinstance(item, dict):
                    try:
                        parsed_item = WorkspaceEditItem.model_validate(item)
                    except Exception as exc:
                        raise ToolFeedbackError(f"第 {idx} 项编辑参数无效：{exc}") from None
                else:
                    raise ToolFeedbackError(f"第 {idx} 项编辑参数无效")
                if not parsed_item.old_text:
                    raise ToolFeedbackError(f"第 {idx} 项编辑失败：old_text 不能为空")
                if parsed_item.old_text == parsed_item.new_text:
                    raise ToolFeedbackError(f"第 {idx} 项编辑失败：new_text 与 old_text 相同，无需修改")
                normalized_edits.append(parsed_item)
        else:
            if not isinstance(old_text, str) or not old_text:
                raise ToolFeedbackError("old_text 不能为空")
            if not isinstance(new_text, str):
                raise ToolFeedbackError("new_text 必须为字符串")
            if old_text == new_text:
                raise ToolFeedbackError("new_text 与 old_text 相同，无需修改")
            normalized_edits.append(
                WorkspaceEditItem(old_text=old_text, new_text=new_text, replace_all=bool(replace_all))
            )

        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            raw = await instance.read_file(rel_posix)
        except FileNotFoundError:
            raise ToolFeedbackError(f"工作区文件不存在：{rel_posix}") from None
        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolFeedbackError("该文件体积过大，请通过 execute_python 处理")
        if is_binary_bytes(raw):
            raise ToolFeedbackError("该文件为二进制格式，无法作为纯文本编辑，请通过 execute_python 处理")

        current = raw.decode("utf-8", errors="replace")
        uses_crlf = "\r\n" in current and all("\r\n" not in item.old_text for item in normalized_edits)
        working = current.replace("\r\n", "\n") if uses_crlf else current

        intervals: list[tuple[int, int]] = []
        total_replacements = 0
        for idx, item in enumerate(normalized_edits, start=1):
            err_prefix = f"第 {idx} 项编辑失败：" if is_batch else ""
            working_old = item.old_text.replace("\r\n", "\n") if uses_crlf else item.old_text
            working_new = item.new_text.replace("\r\n", "\n") if uses_crlf else item.new_text

            occurrences = working.count(working_old)
            if occurrences == 0:
                old_lines = working_old.splitlines(keepends=True)
                if old_lines and any(_LINE_PREFIX_RE.match(line) for line in old_lines):
                    stripped_old = "".join(_LINE_PREFIX_RE.sub("", line, count=1) for line in old_lines)
                    if stripped_old != working_old and working.count(stripped_old) > 0:
                        raise ToolFeedbackError(
                            f"{err_prefix}未在文件中找到匹配的 old_text；检测到传入内容包含 read_workspace_file 的行号前缀（'行号\\t'），"
                            "请去掉行号前缀仅保留纯原文后重试"
                        )
                raise ToolFeedbackError(f"{err_prefix}未在文件中找到匹配的 old_text，请先用 read_workspace_file 核对原文")
            if occurrences > 1 and not item.replace_all:
                raise ToolFeedbackError(
                    f"{err_prefix}old_text 在文件中出现 {occurrences} 次，请补充上下文使其唯一或设 replace_all=True"
                )

            old_nl = working_old.count("\n")
            new_nl = working_new.count("\n")
            search_from = 0
            while True:
                pos = working.find(working_old, search_from)
                if pos == -1:
                    break
                edit_start = working.count("\n", 0, pos) + 1
                old_end = edit_start + old_nl
                new_end = edit_start + new_nl
                delta = new_end - old_end
                shifted: list[tuple[int, int]] = []
                for start, end in intervals:
                    if end < edit_start:
                        shifted.append((start, end))
                    elif start > old_end:
                        shifted.append((start + delta, end + delta))
                    else:
                        shifted.append((min(start, edit_start), max(end + delta, new_end)))
                shifted.append((edit_start, new_end))
                intervals = shifted
                working = working[:pos] + working_new + working[pos + len(working_old) :]
                search_from = pos + len(working_new)
                total_replacements += 1
                if not item.replace_all:
                    break

        updated_lines = working.splitlines()
        total_lines = len(updated_lines)
        first_edit_line = min(start for start, _ in intervals) if intervals else 1
        preview = ""
        if total_lines > 0 and intervals:
            expanded = sorted(
                (max(1, start - EDIT_PREVIEW_CONTEXT_LINES), min(total_lines, end + EDIT_PREVIEW_CONTEXT_LINES))
                for start, end in intervals
            )
            merged: list[tuple[int, int]] = []
            for start, end in expanded:
                if merged and start <= merged[-1][1] + 1:
                    merged[-1] = (merged[-1][0], max(merged[-1][1], end))
                else:
                    merged.append((start, end))
            chunks: list[str] = []
            remaining = MAX_READ_OUTPUT_CHARS
            for start, end in merged:
                sep_cost = 5 if chunks else 0
                if remaining - sep_cost < 64:
                    break
                chunk, _ = _format_numbered_lines(updated_lines, start, end, char_budget=remaining - sep_cost)
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk) + sep_cost
            preview = "\n...\n".join(chunks)
        final_text = working.replace("\n", "\r\n") if uses_crlf else working
        updated_bytes = final_text.encode("utf-8")
        if len(updated_bytes) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolFeedbackError(f"单个工作区文本文件不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
        try:
            byte_size = await instance.write_file(rel_posix, updated_bytes, append=False)
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None
        refreshed = await sync_pending_workspace_artifacts(
            ctx.sessions,
            ctx.run_id,
            ctx.owner_id,
            ctx.lease_token,
            rel_posix,
            updated_bytes,
            artifact_root(active_settings.artifact),
            settings=active_settings.artifact,
            redis_enabled=active_settings.run.redis_enabled,
        )
        payload: dict[str, Any] = {
            "path": rel_posix,
            "workspace_path": f"/workspace/{rel_posix}",
            "replacements": total_replacements,
            "edits_applied": len(normalized_edits),
            "first_edit_line": first_edit_line,
            "total_lines": total_lines,
            "byte_size": byte_size,
            "preview": preview,
        }
        if refreshed:
            payload["refreshed_deliverables"] = refreshed
        return json.dumps(payload, ensure_ascii=False)

    return make_bound_tool(
        name="edit_workspace_file",
        description=(
            "对 /workspace 中已有 UTF-8 文本文件执行单次或批量原子精确字符串替换（拒绝修改只读 /input 与 /skills），"
            "并返回合并后的带行号预览片段（preview）与最新总行数。\n"
            "匹配规则：修改已有脚本、数据或文稿时始终优先使用本工具而非 write_workspace_file 整文件覆写或 execute_bash 的 sed；"
            "编辑前须先用 read_workspace_file 核对最新原文，old_text 必须与纯原文字符、空格和缩进完全一致"
            "（严禁把 read_workspace_file 返回的 '行号\\t' 前缀带入 old_text）。"
            "支持传入 edits（最多 50 项）在同一文件内按顺序原子应用多处替换，任一项失败则整批中止且不落盘；自动兼容 CRLF/LF 行尾并保留原文件换行风格。"
        ),
        handler=edit_workspace_file,
        args_model=_EditWorkspaceFileArgs,
        base_context=context,
    )


def read_workspace_file_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def read_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str | list[str | BinaryContent]:
        path: str = args["path"]
        start_line: int = args["start_line"]
        max_lines: int = args["max_lines"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        if type(start_line) is not int or start_line < 1 or type(max_lines) is not int or not 1 <= max_lines <= MAX_READ_LINES_LIMIT:
            raise ToolFeedbackError(f"start_line 须为不小于 1 的整数且 max_lines 须在 1 至 {MAX_READ_LINES_LIMIT} 之间")
        root, rel_posix = _resolve_readable_target(path, allow_root=False)
        run, instance = await _acquire_workspace_run_and_instance(ctx, active_manager, active_settings)
        root_prefix = "/input" if root == "input" else "/skills" if root == "skills" else "/workspace"
        display_path = f"{root_prefix}/{rel_posix}" if root in {"input", "skills"} else rel_posix
        full_path = f"{root_prefix}/{rel_posix}"
        try:
            if root == "input":
                raw = await instance.read_input_file(rel_posix)
            elif root == "skills":
                raw = await instance.read_skill_file(rel_posix)
            else:
                raw = await instance.read_file(rel_posix)
        except FileNotFoundError:
            if root == "input":
                missing_label = f"输入文件不存在：{full_path}"
            elif root == "skills":
                missing_label = f"技能文件不存在：{full_path}"
            else:
                missing_label = f"工作区文件不存在：{rel_posix}"
            raise ToolFeedbackError(missing_label) from None
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None

        image_mime = _IMAGE_MIME_BY_SUFFIX.get(Path(rel_posix).suffix.lower())
        if image_mime is not None:
            if len(raw) == 0:
                raise ToolFeedbackError("图片文件为空，无法查看")
            if len(raw) > MAX_WORKSPACE_IMAGE_BYTES:
                raise ToolFeedbackError(f"图片文件超过 {MAX_WORKSPACE_IMAGE_BYTES} 字节直接查看上限，请改用 execute_python 处理")
            explicit_vision = getattr(ctx, "supports_vision", None)
            if explicit_vision is not None:
                supports_vision = bool(explicit_vision)
            elif run.model_id is None:
                supports_vision = False
            else:
                async with ctx.sessions() as db:
                    model = await db.get(ModelCatalog, run.model_id)
                    supports_vision = (
                        model is not None
                        and model.status == 1
                        and model.is_deleted == 0
                        and ModelCapability.VISION in (model.verified_capabilities or [])
                    )
            if not supports_vision:
                raise ToolFeedbackError(NO_VISION_ERROR)
            return [
                json.dumps(
                    {
                        "path": display_path,
                        "workspace_path": full_path,
                        "media_type": image_mime,
                        "byte_size": len(raw),
                        "vision": True,
                    },
                    ensure_ascii=False,
                ),
                BinaryContent(data=raw, media_type=image_mime),
            ]

        if len(raw) > MAX_WORKSPACE_TEXT_BYTES:
            raise ToolFeedbackError("该文件体积过大，请通过 execute_python 处理")
        if is_binary_bytes(raw):
            raise ToolFeedbackError("该文件为二进制格式（如 Office、PDF 或图片），无法作为纯文本直接读取，请通过 execute_python 解析处理")

        lines = raw.decode("utf-8", errors="replace").splitlines()
        total_lines = len(lines)
        if total_lines == 0:
            return json.dumps(
                {
                    "path": display_path,
                    "workspace_path": full_path,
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
            raise ToolFeedbackError(f"start_line={start_line} 超出文件总行数（共 {total_lines} 行）")

        requested_end = min(total_lines, start_line + max_lines - 1)
        content, actual_end = _format_numbered_lines(lines, start_line, requested_end)
        has_more = actual_end < total_lines
        return json.dumps(
            {
                "path": display_path,
                "workspace_path": full_path,
                "total_lines": total_lines,
                "start_line": start_line,
                "end_line": actual_end,
                "has_more": has_more,
                "next_start_line": actual_end + 1 if has_more else None,
                "content": content,
            },
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="read_workspace_file",
        description=(
            "按 1-based 行号范围分页读取会话沙箱 /workspace、只读 /input/<文件名> 或只读 /skills/<技能名>/ 中的 UTF-8 文本文件，"
            "输出带 '行号\\t原文' 视图（行号前缀仅供定位，传给 edit_workspace_file 时须去除前缀）；"
            "当当前模型具备视觉能力时，可直接查看 /workspace、/input 或 /skills 中的常见图片（.png/.jpg/.jpeg/.webp/.gif，<=5 MiB）。\n"
            "返回 JSON 包含 total_lines、start_line、end_line、has_more、next_start_line 与 content；"
            "单行超 2000 字符或单页总长超 32000 字符时自动安全截断并在完整行收口。"
            "边界说明：先用 grep_workspace_files 定位行号再用本工具精准读取片段可大幅节省上下文；"
            "非图片二进制文档（.docx/.xlsx/.pptx/.pdf）请改用 execute_python 或 read_session_file。"
        ),
        handler=read_workspace_file,
        args_model=_ReadWorkspaceFileArgs,
        base_context=context,
    )


def glob_workspace_files_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def glob_workspace_files(ctx: ToolContext, args: dict[str, Any]) -> str:
        pattern: str = args["pattern"]
        path: str = args["path"]
        max_results: int = args["max_results"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        if type(max_results) is not int or not 1 <= max_results <= MAX_GLOB_RESULTS_LIMIT:
            raise ToolFeedbackError(f"max_results 须在 1 至 {MAX_GLOB_RESULTS_LIMIT} 之间")
        if not path.strip() and isinstance(pattern, str) and pattern.strip().startswith("/input/"):
            root: Literal["workspace", "input", "skills"] = "input"
            base = ""
        elif not path.strip() and isinstance(pattern, str) and pattern.strip().startswith("/skills/"):
            root = "skills"
            base = ""
        else:
            root, base = _resolve_readable_target(path, allow_root=True)
        try:
            matcher = compile_workspace_glob(pattern)
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None

        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        if root == "input":
            entries = await instance.list_input_files()
        elif root == "skills":
            entries = await instance.list_skill_files()
        else:
            entries = await instance.list_files()
        matched = []
        for entry in entries:
            rel = entry.path
            if base:
                if rel == base:
                    rel_for_match = rel
                elif root in {"workspace", "skills"} and rel.startswith(f"{base}/"):
                    rel_for_match = rel[len(base) + 1 :]
                else:
                    continue
            else:
                rel_for_match = rel
            if root == "workspace" and is_noise_relpath(rel, explicit_base=base):
                continue
            if matcher.match(rel_for_match) or matcher.match(rel):
                matched.append(entry)

        matched.sort(key=lambda item: (-item.mtime_ns, item.path))
        total_matches = len(matched)
        truncated = total_matches > max_results
        sliced = matched[:max_results]
        root_prefix = "/input" if root == "input" else "/skills" if root == "skills" else "/workspace"
        return json.dumps(
            {
                "path": f"{root_prefix}/{base}" if base else root_prefix,
                "pattern": pattern,
                "total_matches": total_matches,
                "truncated": truncated,
                "files": [
                    {
                        "path": f"{root_prefix}/{item.path}" if root in {"input", "skills"} else item.path,
                        "workspace_path": f"{root_prefix}/{item.path}",
                        "byte_size": item.byte_size,
                    }
                    for item in sliced
                ],
            },
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="glob_workspace_files",
        description=(
            "按通配符模式与目录范围检索会话沙箱 /workspace、只读 /input 或只读 /skills 目录内的文件清单，"
            "结果按最近修改时间倒序排列。\n"
            "使用方式：省略参数调用即列出 /workspace 全部文件；传 path='/input' 可列出只读外部输入目录文件；"
            "传 path='/skills' 或 '/skills/<技能名>' 可列出已激活技能包文件；"
            "支持 ** 递归目录、* 单段通配与 {py,md,json} 大括号扩展，自动过滤 .git/__pycache__ 等噪音目录。"
            "若需查询会话级用户上传附件或已发布交付产物的 artifact_id，请改用 list_session_files。"
        ),
        handler=glob_workspace_files,
        args_model=_GlobWorkspaceFilesArgs,
        base_context=context,
    )


def grep_workspace_files_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def grep_workspace_files(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        root, base = _resolve_readable_target(args["path"], allow_root=True)
        query = WorkspaceGrepQuery(
            pattern=args["pattern"],
            path=base,
            include=args["include"],
            fixed_strings=bool(args["fixed_strings"]),
            case_sensitive=bool(args["case_sensitive"]),
            context_lines=args["context_lines"],
            output_mode=args["output_mode"],
            max_results=args["max_results"],
            root=root,
        )
        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            result = await instance.grep_files(query)
        except (FileNotFoundError, ValueError) as exc:
            raise ToolFeedbackError(str(exc)) from None
        return json.dumps(result, ensure_ascii=False)

    return make_bound_tool(
        name="grep_workspace_files",
        description=(
            "在会话沙箱 /workspace、只读 /input 或只读 /skills 文本文件中按正则表达式或精确字面量检索内容，"
            "返回 1-based 行号与可选上下文行（命中行标 '行号:'，上下文行标 '行号-'），自动跳过二进制文件与噪音目录。\n"
            "使用技巧：检索外部只读文本文件时传 path='/input' 或 '/input/<文件名>'，检索已激活技能包参考资料时传 path='/skills' 或 '/skills/<技能名>'；"
            "检索代码符号或含括号/方括号的文本时设 fixed_strings=True 可避免正则转义出错；"
            "大范围定位文件时先用 output_mode='files_with_matches' 节省上下文，命中具体行号后再配合 read_workspace_file(start_line, max_lines) 精读片段。"
        ),
        handler=grep_workspace_files,
        args_model=_GrepWorkspaceFilesArgs,
        base_context=context,
    )


def delete_workspace_file_tool(context: ToolContext) -> BoundTool:
    manager = context.require_sandbox_manager()

    async def delete_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        rel_posix = _resolve_writable_relpath(args["path"])
        instance = await acquire_workspace_instance(ctx, active_manager, active_settings)
        try:
            await instance.delete_file(rel_posix)
        except FileNotFoundError:
            raise ToolFeedbackError(f"工作区文件不存在：{rel_posix}") from None
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None
        return json.dumps(
            {
                "deleted": True,
                "path": rel_posix,
                "workspace_path": f"/workspace/{rel_posix}",
            },
            ensure_ascii=False,
        )

    return make_bound_tool(
        name="delete_workspace_file",
        description=(
            "删除会话沙箱 /workspace 内的单个工作文件（不支持删除目录，拒绝操作只读 /input 与 /skills 目录）。\n"
            "职责边界：本工具仅清理沙箱 /workspace 中不再需要的中间文件或草稿；若需撤回已调用 publish_workspace_file 暂存的待发布交付卡片（PENDING 产物），"
            "请使用 delete_session_file。"
        ),
        handler=delete_workspace_file,
        args_model=_DeleteWorkspaceFileArgs,
        base_context=context,
    )


def move_workspace_file_tool(context: ToolContext) -> BoundTool:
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
            raise ToolFeedbackError(f"工作区源文件不存在：{src_rel}") from None
        except ValueError as exc:
            raise ToolFeedbackError(str(exc)) from None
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

    return make_bound_tool(
        name="move_workspace_file",
        description=(
            "在会话沙箱 /workspace 内移动或重命名单个文件（自动创建目标父目录，拒绝操作只读 /input 与 /skills 目录；默认 overwrite=False 不覆盖已有目标）。\n"
            "职责边界：本工具仅调整沙箱 /workspace 内文件路径，不影响已暂存的交付卡片；"
            "若需撤回已发布的待交付卡片请使用 delete_session_file，重新发布请使用 publish_workspace_file。"
        ),
        handler=move_workspace_file,
        args_model=_MoveWorkspaceFileArgs,
        base_context=context,
    )


_WRITE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="write_workspace_file",
    display_name="写入工作区文件",
    description="写入或追加会话沙箱 /workspace 中间文本文件",
    tier="system",
    prompt_group="sandbox",
)
_EDIT_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="edit_workspace_file",
    display_name="编辑工作区文件",
    description="精确替换会话沙箱 /workspace 文本文件片段（支持单次替换或最多 50 项原子批量 edits）并返回带行号上下文预览",
    tier="system",
    prompt_group="sandbox",
)
_READ_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="read_workspace_file",
    display_name="读取工作区文件",
    description="按行号范围分页读取会话沙箱 /workspace、只读 /input 或只读 /skills 文本文件，并在视觉模型下直接查看图片",
    tier="system",
    prompt_group="sandbox",
)
_GLOB_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="glob_workspace_files",
    display_name="匹配工作区文件",
    description="按通配符与目录范围检索会话沙箱 /workspace、只读 /input 或只读 /skills 文件清单（按修改时间倒序）",
    tier="system",
    prompt_group="sandbox",
)
_GREP_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="grep_workspace_files",
    display_name="检索工作区内容",
    description="按正则表达式或字面量检索会话沙箱 /workspace、只读 /input 或只读 /skills 文本内容与行号上下文",
    tier="system",
    prompt_group="sandbox",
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


class WorkspaceToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _WRITE_WORKSPACE_ENTRY,
        _EDIT_WORKSPACE_ENTRY,
        _READ_WORKSPACE_ENTRY,
        _GLOB_WORKSPACE_ENTRY,
        _GREP_WORKSPACE_ENTRY,
        _DELETE_WORKSPACE_ENTRY,
        _MOVE_WORKSPACE_ENTRY,
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        readonly_specs = (
            ToolSpec(
                name=_READ_WORKSPACE_ENTRY.model_name,
                factory=read_workspace_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_READ_WORKSPACE_ENTRY.display_name,
                prompt_group=_READ_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_GLOB_WORKSPACE_ENTRY.model_name,
                factory=glob_workspace_files_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_GLOB_WORKSPACE_ENTRY.display_name,
                prompt_group=_GLOB_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_GREP_WORKSPACE_ENTRY.model_name,
                factory=grep_workspace_files_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name=_GREP_WORKSPACE_ENTRY.display_name,
                prompt_group=_GREP_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
        )
        if is_readonly_workspace_run(run):
            return readonly_specs
        return (
            ToolSpec(
                name=_WRITE_WORKSPACE_ENTRY.model_name,
                factory=write_workspace_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name=_WRITE_WORKSPACE_ENTRY.display_name,
                prompt_group=_WRITE_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            ToolSpec(
                name=_EDIT_WORKSPACE_ENTRY.model_name,
                factory=edit_workspace_file_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                display_name=_EDIT_WORKSPACE_ENTRY.display_name,
                prompt_group=_EDIT_WORKSPACE_ENTRY.prompt_group,
                uses_execution_slot=False,
            ),
            *readonly_specs,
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
