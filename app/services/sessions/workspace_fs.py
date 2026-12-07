import asyncio
import json
import os
import re
import stat
from pathlib import Path
from typing import Annotated

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.settings import AppSettings, resolve_sandbox_root
from app.models.run import AgentRun
from app.models.workspace import WorkspaceDispatch
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox_provider import validate_sandbox_relpath
from app.services.tools.sandbox_sessions import SandboxSessionManager

MAX_WORKSPACE_FILES = 128
MAX_WORKSPACE_BYTES = 100 * 1024 * 1024
MAX_WORKSPACE_TEXT_BYTES = 2 * 1024 * 1024


def _safe_scope_name(raw_scope: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_.-]", "_", raw_scope).strip("._-")
    return (cleaned or "default")[:96]


async def resolve_run_workspace_dir(db: AsyncSession, run: AgentRun, settings: AppSettings) -> Path:
    if run.session_id:
        raw_scope = f"session-{run.session_id}"
    else:
        thread_id = await db.scalar(select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id))
        if thread_id:
            raw_scope = f"workspace-{thread_id}"
        else:
            raw_scope = f"run-{run.id}"
    root = resolve_sandbox_root(settings.code_sandbox.storage_dir) / "workspaces"
    workspace_dir = root / f"u{run.owner_id}-{_safe_scope_name(raw_scope)}"
    await asyncio.to_thread(_ensure_workspace_layout, workspace_dir)
    return workspace_dir


def _ensure_workspace_layout(workspace_dir: Path) -> None:
    workspace_dir.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    workspace_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    os.chmod(workspace_dir, 0o755)
    inputs_dir = workspace_dir / "inputs"
    inputs_dir.mkdir(mode=0o755, exist_ok=True)
    os.chmod(inputs_dir, 0o755)


def resolve_workspace_subpath(workspace_dir: Path, relative_path: str, *, allow_inputs: bool = False) -> tuple[Path, str]:
    if not isinstance(relative_path, str):
        raise ValueError("path 必须为相对路径字符串")
    normalized = relative_path.strip()
    if (
        not normalized
        or normalized.startswith("/")
        or normalized.startswith("\\")
        or "\\" in normalized
        or "\x00" in normalized
    ):
        raise ValueError("path 必须是合法的 /workspace 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError("path 不允许包含 . 或 .. 路径段")
    if parts[0].startswith(".yp-"):
        raise ValueError("path 不允许访问系统内部元数据文件")
    if parts[0] == "inputs" and not allow_inputs:
        raise ValueError("inputs/ 为只读输入挂载目录，请写入其他工作区子路径")
    base_resolved = workspace_dir.resolve()
    current = base_resolved
    for part in parts:
        candidate = current / part
        if candidate.is_symlink():
            raise ValueError("不允许访问或写入符号链接路径")
        current = candidate
    resolved = current.resolve()
    if not resolved.is_relative_to(base_resolved) or resolved == base_resolved:
        raise ValueError("目标路径超出 /workspace 允许边界")
    return resolved, "/".join(parts)


def snapshot_workspace_files(workspace_dir: Path, *, include_inputs: bool = False) -> dict[str, tuple[int, int]]:
    snapshot: dict[str, tuple[int, int]] = {}
    if not workspace_dir.is_dir():
        return snapshot
    base = workspace_dir.resolve()
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        rel_dir = Path(dirpath).relative_to(base)
        kept_dirs: list[str] = []
        for dname in sorted(dirnames):
            if dname.startswith(".yp-"):
                continue
            if rel_dir == Path(".") and dname == "inputs" and not include_inputs:
                continue
            full_dir = Path(dirpath) / dname
            if not full_dir.is_symlink():
                kept_dirs.append(dname)
        dirnames[:] = kept_dirs
        for fname in sorted(filenames):
            if fname.startswith(".yp-"):
                continue
            full_path = Path(dirpath) / fname
            if full_path.is_symlink():
                continue
            try:
                st = full_path.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            rel = full_path.relative_to(base).as_posix()
            snapshot[rel] = (st.st_mtime_ns, st.st_size)
    return snapshot


def _workspace_usage(workspace_dir: Path) -> tuple[int, int]:
    snap = snapshot_workspace_files(workspace_dir, include_inputs=False)
    return len(snap), sum(size for _, size in snap.values())


def _write_text_file(workspace_dir: Path, relative_path: str, content: str, *, append: bool) -> dict[str, str | int]:
    target, rel_posix = resolve_workspace_subpath(workspace_dir, relative_path, allow_inputs=False)
    data = content.encode("utf-8")
    if len(data) > MAX_WORKSPACE_TEXT_BYTES:
        raise ValueError(f"单次写入内容不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
    existing_size = target.lstat().st_size if target.exists() and not target.is_symlink() else 0
    file_count, total_bytes = _workspace_usage(workspace_dir)
    adding_file = 0 if target.exists() else 1
    new_file_size = (existing_size + len(data)) if append else len(data)
    if new_file_size > MAX_WORKSPACE_TEXT_BYTES:
        raise ValueError(f"单个工作区文本文件不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
    if file_count + adding_file > MAX_WORKSPACE_FILES:
        raise ValueError(f"工作区文件数量不能超过 {MAX_WORKSPACE_FILES} 个")
    if total_bytes - existing_size + new_file_size > MAX_WORKSPACE_BYTES:
        raise ValueError(f"工作区总容量不能超过 {MAX_WORKSPACE_BYTES} 字节")
    target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    mode = "ab" if append else "wb"
    with target.open(mode) as stream:
        stream.write(data)
    os.chmod(target, 0o644)
    return {
        "path": rel_posix,
        "workspace_path": f"/workspace/{rel_posix}",
        "byte_size": target.lstat().st_size,
        "mode": "append" if append else "overwrite",
    }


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


def _edit_text_file(
    workspace_dir: Path,
    relative_path: str,
    old_text: str,
    new_text: str,
    *,
    replace_all: bool,
) -> dict[str, str | int]:
    target, rel_posix = resolve_workspace_subpath(workspace_dir, relative_path, allow_inputs=False)
    if not target.is_file() or target.is_symlink():
        raise ValueError(f"工作区文件不存在：{rel_posix}")
    st = target.lstat()
    if st.st_size > MAX_WORKSPACE_TEXT_BYTES:
        raise ValueError("该文件体积过大，请通过 execute_python 处理")
    current = target.read_bytes().decode("utf-8", errors="replace")
    updated, replaced = _apply_exact_text_edit(current, old_text, new_text, replace_all=replace_all)
    data = updated.encode("utf-8")
    if len(data) > MAX_WORKSPACE_TEXT_BYTES:
        raise ValueError(f"单个工作区文本文件不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
    _, total_bytes = _workspace_usage(workspace_dir)
    if total_bytes - st.st_size + len(data) > MAX_WORKSPACE_BYTES:
        raise ValueError(f"工作区总容量不能超过 {MAX_WORKSPACE_BYTES} 字节")
    target.write_bytes(data)
    os.chmod(target, 0o644)
    return {
        "path": rel_posix,
        "workspace_path": f"/workspace/{rel_posix}",
        "replacements": replaced,
        "byte_size": len(data),
    }


def _read_text_file(workspace_dir: Path, relative_path: str, *, offset: int, max_chars: int) -> dict[str, str | int | bool | None]:
    target, rel_posix = resolve_workspace_subpath(workspace_dir, relative_path, allow_inputs=True)
    if not target.is_file() or target.is_symlink():
        raise ValueError(f"工作区文件不存在：{rel_posix}")
    st = target.lstat()
    if st.st_size > MAX_WORKSPACE_TEXT_BYTES:
        raise ValueError("该文件体积过大，请通过 execute_python 处理")
    text = target.read_bytes().decode("utf-8", errors="replace")
    if offset > len(text):
        raise ValueError("offset 超出文件总字符长度")
    chunk = text[offset : offset + max_chars]
    end_offset = offset + len(chunk)
    has_more = end_offset < len(text)
    return {
        "path": rel_posix,
        "workspace_path": f"/workspace/{rel_posix}",
        "total_chars": len(text),
        "offset": offset,
        "end_offset": end_offset,
        "has_more": has_more,
        "next_offset": end_offset if has_more else None,
        "content": chunk,
    }


def write_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()

    @tool(
        "write_workspace_file",
        description="写入或追加 /workspace 中间文本文件（支持子目录，不混入最终交付列表）。",
    )
    async def write_workspace_file(
        path: Annotated[str, Field(description="相对路径，如 drafts/outline.md")],
        content: Annotated[str, Field(description="UTF-8 文本")],
        append: Annotated[bool, Field(default=False, description="是否追加写入")] = False,
    ) -> str:
        if not isinstance(content, str) or not content:
            raise ToolException("content 不能为空")
        if sandbox_manager is not None:
            data = content.encode("utf-8")
            if len(data) > MAX_WORKSPACE_TEXT_BYTES:
                raise ToolException(f"单次写入内容不能超过 {MAX_WORKSPACE_TEXT_BYTES} 字节")
            try:
                rel_posix = validate_sandbox_relpath(path, allow_inputs=False)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            async with context.sessions() as db:
                run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            handle = await sandbox_manager.acquire_for_run(context.sessions, run, settings)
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
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            workspace_dir = await resolve_run_workspace_dir(db, run, settings)
        try:
            result = await asyncio.to_thread(_write_text_file, workspace_dir, path, content, append=bool(append))
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(result, ensure_ascii=False)

    write_workspace_file.handle_tool_error = True
    return write_workspace_file


def edit_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()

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
        if sandbox_manager is not None:
            try:
                rel_posix = validate_sandbox_relpath(path, allow_inputs=False)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            async with context.sessions() as db:
                run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            handle = await sandbox_manager.acquire_for_run(context.sessions, run, settings)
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
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            workspace_dir = await resolve_run_workspace_dir(db, run, settings)
        try:
            result = await asyncio.to_thread(
                _edit_text_file,
                workspace_dir,
                path,
                old_text,
                new_text,
                replace_all=bool(replace_all),
            )
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(result, ensure_ascii=False)

    edit_workspace_file.handle_tool_error = True
    return edit_workspace_file


def read_workspace_file_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()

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
        if sandbox_manager is not None:
            try:
                rel_posix = validate_sandbox_relpath(path, allow_inputs=True)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            async with context.sessions() as db:
                run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            handle = await sandbox_manager.acquire_for_run(context.sessions, run, settings)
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
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            workspace_dir = await resolve_run_workspace_dir(db, run, settings)
        try:
            result = await asyncio.to_thread(_read_text_file, workspace_dir, path, offset=offset, max_chars=max_chars)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return json.dumps(result, ensure_ascii=False)

    read_workspace_file.handle_tool_error = True
    return read_workspace_file


def list_workspace_files_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()

    @tool(
        "list_workspace_files",
        description="列出 /workspace 文件及大小。",
    )
    async def list_workspace_files() -> str:
        async with context.sessions() as db:
            run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
            if sandbox_manager is None:
                workspace_dir = await resolve_run_workspace_dir(db, run, settings)
            else:
                workspace_dir = None
        if sandbox_manager is not None:
            handle = await sandbox_manager.acquire_for_run(context.sessions, run, settings)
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
        assert workspace_dir is not None
        snap = await asyncio.to_thread(snapshot_workspace_files, workspace_dir, include_inputs=True)
        return json.dumps(
            [
                {
                    "path": rel_path,
                    "workspace_path": f"/workspace/{rel_path}",
                    "byte_size": size,
                }
                for rel_path, (_, size) in sorted(snap.items())
            ],
            ensure_ascii=False,
        )

    return list_workspace_files
