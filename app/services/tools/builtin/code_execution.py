import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable, Sequence
from langchain_core.tools import BaseTool, ToolException, tool
from pathlib import Path
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Annotated

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.services.artifacts.private_blob_store import read_blob
from app.services.artifacts.store import (
    ArtifactValidationError,
    MAX_GENERATED_FILE_BYTES,
    artifact_root,
    can_access_result_source,
    stage_generated_artifact,
)
from app.services.skills.package_runtime import load_run_skill_package_bytes
from app.services.tools.builtin.session_files import find_readable_session_file
from app.services.tools.execution import effective_tool_timeout
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox.provider import (
    MAX_CODE_BYTES,
    SandboxExecResult,
    SandboxInstance,
    SandboxOutputFile,
    validate_output_filename,
    validate_sandbox_relpath,
)
from app.services.tools.sandbox.sessions import ManagedSandboxHandle, SandboxSessionManager


def safe_input_filename(raw_name: str, used: set[str]) -> str:
    candidate = Path(raw_name).name.replace("\x00", "").strip()
    if not candidate or candidate in {".", ".."}:
        candidate = "input_file"
    if candidate not in used:
        used.add(candidate)
        return candidate
    stem = Path(candidate).stem or "file"
    suffix = Path(candidate).suffix
    index = 2
    while True:
        numbered = f"{stem}_{index}{suffix}"
        if numbered not in used:
            used.add(numbered)
            return numbered
        index += 1


async def collect_run_input_artifacts(
    db: AsyncSession,
    run: AgentRun,
    context: ToolContext,
    *,
    extra_ids: Sequence[str],
    max_input_bytes: int,
) -> tuple[list[tuple[str, str, str, int, str]], list[str]]:
    now = shanghai_now(naive=True)
    attached_items = (
        await db.scalars(
            select(Artifact)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .where(
                AgentRunMessage.run_id == run.id,
                Artifact.owner_id == context.owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                Artifact.byte_size <= max_input_bytes,
            )
            .order_by(AgentMessageAttachment.position),
        )
    ).all()
    staged_items = (
        await db.scalars(
            select(Artifact)
            .where(
                Artifact.run_id == run.id,
                Artifact.owner_id == context.owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.state.in_((ArtifactState.PENDING, ArtifactState.READY)),
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                Artifact.byte_size <= max_input_bytes,
            )
            .order_by(Artifact.create_time, Artifact.id),
        )
    ).all()

    ordered_artifacts: list[Artifact] = []
    seen_artifact_ids: set[str] = set()
    lineage_ids: list[str] = []

    for item in [*attached_items, *staged_items]:
        if item.expires_at is not None and item.expires_at <= now:
            continue
        if item.tool_result is not None and not await can_access_result_source(db, item.run_id, run.owner_id, item.tool_result):
            continue
        if item.id not in seen_artifact_ids:
            seen_artifact_ids.add(item.id)
            ordered_artifacts.append(item)

    for requested_id in extra_ids:
        if requested_id in seen_artifact_ids:
            continue
        found = await find_readable_session_file(
            db,
            run,
            context,
            requested_id,
            media_types=None,
            max_bytes=max_input_bytes,
        )
        if found is None:
            raise ToolException(f"文件 {requested_id} 不存在或无权挂载到本次代码沙箱，请先调用 list_session_files 核对可用 ID")
        seen_artifact_ids.add(found.id)
        ordered_artifacts.append(found)
        lineage_ids.append(found.id)

    rows = [(item.id, item.filename, item.storage_key, item.byte_size, item.sha256) for item in ordered_artifacts]
    return rows, lineage_ids


async def sync_artifacts_to_sandbox(
    handle: ManagedSandboxHandle,
    manager: SandboxSessionManager,
    context: ToolContext,
    to_read: Sequence[tuple[str, str, str, int, str]],
    *,
    settings: AppSettings,
) -> list[dict[str, str | int]]:
    max_input_bytes = settings.code_sandbox.max_input_bytes
    root = artifact_root(settings.artifact)
    used_names: set[str] = set()
    mounted_summary: list[dict[str, str | int]] = []
    new_synced = dict(handle.synced_inputs)
    changed = False

    for art_id, orig_name, key, expected_size, expected_sha in to_read:
        safe_name = safe_input_filename(orig_name, used_names)
        existing = new_synced.get(safe_name)
        if (
            isinstance(existing, dict)
            and existing.get("artifact_id") == art_id
            and existing.get("sha256") == expected_sha
            and existing.get("byte_size") == expected_size
        ):
            mounted_summary.append({"artifact_id": art_id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": expected_size})
            continue
        try:
            blob = await read_blob(root, key, max_bytes=max_input_bytes, settings=settings.artifact)
        except Exception:
            raise ToolException(f"读取输入文件 {orig_name} 失败") from None
        if len(blob) != expected_size or hashlib.sha256(blob).hexdigest() != expected_sha:
            raise ToolException(f"输入文件 {orig_name} 完整性校验失败")
        await handle.instance.write_file(f"inputs/{safe_name}", blob, append=False)
        new_synced[safe_name] = {
            "artifact_id": art_id,
            "sha256": expected_sha,
            "byte_size": expected_size,
        }
        changed = True
        mounted_summary.append({"artifact_id": art_id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": expected_size})

    async with context.sessions() as db:
        skill_blobs = await load_run_skill_package_bytes(db, context.run_id, context.owner_id)
    for virtual_path, raw_blob in skill_blobs.items():
        rel_skill_path = virtual_path.lstrip("/")
        digest = hashlib.sha256(raw_blob).hexdigest()
        sync_key = f"skill:{rel_skill_path}"
        existing_skill = new_synced.get(sync_key)
        if isinstance(existing_skill, dict) and existing_skill.get("sha256") == digest and existing_skill.get("byte_size") == len(raw_blob):
            continue
        await handle.instance.write_file(rel_skill_path, raw_blob, append=False)
        new_synced[sync_key] = {"sha256": digest, "byte_size": len(raw_blob)}
        changed = True

    if changed:
        handle.synced_inputs = new_synced
        await manager.save_synced_inputs(
            context.sessions,
            handle.lease_id,
            new_synced,
            settings.code_sandbox.idle_ttl_seconds,
        )
    return mounted_summary


async def collect_publish_outputs_from_instance(
    instance: SandboxInstance,
    publish_files: Sequence[str],
) -> list[SandboxOutputFile]:
    outputs: list[SandboxOutputFile] = []
    seen_names: set[str] = set()
    for rel_raw in publish_files:
        cleaned = rel_raw.strip() if isinstance(rel_raw, str) else ""
        if cleaned.startswith("/output/"):
            out_name = validate_output_filename(cleaned.removeprefix("/output/"))
            try:
                raw = await instance.read_output_file(out_name)
            except FileNotFoundError:
                raise ValueError(f"publish_files 指定的输出文件不存在：/output/{out_name}") from None
            display_path = f"/output/{out_name}"
        else:
            rel_posix = validate_sandbox_relpath(rel_raw, allow_inputs=False)
            display_path = rel_posix
            out_name = Path(rel_posix).name
            try:
                raw = await instance.read_file(rel_posix)
            except FileNotFoundError:
                if rel_posix.startswith("output/") and "/" not in rel_posix.removeprefix("output/"):
                    out_name = validate_output_filename(rel_posix.removeprefix("output/"))
                    try:
                        raw = await instance.read_output_file(out_name)
                    except FileNotFoundError:
                        raise ValueError(f"publish_files 指定的工作区文件不存在：{rel_posix}") from None
                else:
                    raise ValueError(f"publish_files 指定的工作区文件不存在：{rel_posix}") from None
        if len(raw) == 0 or len(raw) > MAX_GENERATED_FILE_BYTES:
            raise ValueError(f"publish_files 指定的文件为空或超过 10 MiB 限制：{display_path}")
        if out_name in seen_names:
            continue
        seen_names.add(out_name)
        outputs.append(SandboxOutputFile(filename=out_name, content=raw))
    return outputs


async def stage_sandbox_outputs(
    context: ToolContext,
    outputs: Sequence[SandboxOutputFile],
    *,
    settings: AppSettings,
) -> tuple[list[dict[str, str | int]], list[dict[str, str]]]:
    root = artifact_root(settings.artifact)
    staged_outputs: list[dict[str, str | int]] = []
    skipped_outputs: list[dict[str, str]] = []
    for out_file in outputs:
        try:
            artifact = await stage_generated_artifact(
                context.sessions,
                context.run_id,
                context.owner_id,
                context.lease_token,
                out_file.filename,
                out_file.content,
                root,
                replace_pending=True,
                settings=settings.artifact,
                redis_enabled=settings.run.redis_enabled,
            )
            staged_outputs.append(
                {
                    "artifact_id": artifact.id,
                    "filename": artifact.filename,
                    "media_type": artifact.media_type,
                    "byte_size": artifact.byte_size,
                }
            )
        except ArtifactValidationError as exc:
            skipped_outputs.append({"filename": out_file.filename, "reason": str(exc)})
    return staged_outputs, skipped_outputs


async def run_sandbox_execution(
    context: ToolContext,
    manager: SandboxSessionManager,
    *,
    tool_name: str,
    settings: AppSettings,
    runner: Callable[[SandboxInstance, int], Awaitable[SandboxExecResult]],
    extra_input_ids: Sequence[str] = (),
    publish_files: Sequence[str] = (),
    include_mounted_inputs: bool = False,
) -> str:
    max_input_bytes = settings.code_sandbox.max_input_bytes
    publish_list = list(dict.fromkeys(item.strip() for item in publish_files if isinstance(item, str) and item.strip()))

    async with context.sessions() as db:
        run = await context.require_active(
            db,
            enabled=lambda current: current.id == context.run_id
            and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
        )
        to_read, lineage_ids = await collect_run_input_artifacts(
            db,
            run,
            context,
            extra_ids=extra_input_ids,
            max_input_bytes=max_input_bytes,
        )

    total_bytes = sum(row[3] for row in to_read)
    if total_bytes > max_input_bytes:
        raise ToolException(f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")

    timeout_seconds = effective_tool_timeout(run.tool_timeout_seconds, tool_name=tool_name, settings=settings)
    handle = await manager.acquire_for_run(context.sessions, run, settings)
    mounted_summary = await sync_artifacts_to_sandbox(handle, manager, context, to_read, settings=settings)

    before_files = {item.path: item.byte_size for item in await handle.instance.list_files(include_inputs=False)}
    try:
        async with asyncio.timeout(timeout_seconds + 5):
            execution = await runner(handle.instance, timeout_seconds)
    except ValueError as exc:
        raise ToolException(str(exc)) from None
    after_files = {item.path: item.byte_size for item in await handle.instance.list_files(include_inputs=False)}
    workspace_changed_files = sorted(
        rel_path for rel_path, size in after_files.items() if before_files.get(rel_path) != size
    )

    all_outputs: list[SandboxOutputFile] = list(execution.output_files)
    if execution.exit_code == 0 and publish_list:
        try:
            extra_outputs = await collect_publish_outputs_from_instance(handle.instance, publish_list)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        existing_names = {item.filename for item in all_outputs}
        for item in extra_outputs:
            if item.filename not in existing_names:
                all_outputs.append(item)
                existing_names.add(item.filename)

    async with context.sessions.begin() as db:
        active_run = await context.require_active(
            db,
            enabled=lambda current: current.id == context.run_id
            and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
        )
        if lineage_ids:
            existing_reads = set(
                (
                    await db.scalars(
                        select(RunArtifactRead.source_artifact_id).where(
                            RunArtifactRead.run_id == active_run.id,
                            RunArtifactRead.owner_id == context.owner_id,
                            RunArtifactRead.source_artifact_id.in_(lineage_ids),
                        )
                    )
                ).all()
            )
            for src_id in lineage_ids:
                if src_id not in existing_reads:
                    db.add(RunArtifactRead(run_id=active_run.id, owner_id=context.owner_id, source_artifact_id=src_id))

    staged_outputs, skipped_outputs = await stage_sandbox_outputs(context, all_outputs, settings=settings)

    payload: dict[str, object] = {
        "exit_code": execution.exit_code,
        "stdout": execution.stdout,
        "stderr": execution.stderr,
        "stdout_truncated": execution.stdout_truncated,
        "stderr_truncated": execution.stderr_truncated,
        "duration_ms": execution.duration_ms,
        "workspace_changed_files": workspace_changed_files[:20],
        "artifacts": staged_outputs,
        "skipped_outputs": skipped_outputs,
    }
    if include_mounted_inputs:
        payload["mounted_inputs"] = mounted_summary[:8]
        if len(mounted_summary) > 8:
            payload["mounted_inputs_total"] = len(mounted_summary)
    return json.dumps(payload, ensure_ascii=False)


def code_execution_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=settings)

    @tool(
        "execute_python",
        description=(
            "在当前会话专属的常驻 Python 内核中执行代码（工作目录 /workspace，无外网访问）。\n"
            "环境与能力：同会话内多次调用共享同一常驻内核与文件系统，已定义的变量、函数、导入及 /workspace 中间文件跨调用持久保留；"
            "内置预装 pandas、numpy、matplotlib、openpyxl、python-docx、python-pptx、reportlab、pypdf、Pillow 及中文字体（soe_fonts），"
            "适合数据分析、数值计算、图表绘制与生成 DOCX/XLSX/PPTX/PDF/图片等二进制交付物。\n"
            "网络与输入输出契约：沙箱禁止外网访问，切勿在代码内执行 pip install 或请求外部 URL（外部资料须先由联网或 MCP 工具获取后再写入 /workspace 处理）；"
            "本轮上传附件与已暂存产物自动只读挂载于 /input/<文件名>，如需读取历史会话文件请通过 input_artifact_ids 额外挂载（最多 10 个）；"
            "代码退出码为 0 时，写入或修改在 /output/<文件名> 下的文件，以及通过 publish_files 指定的工作区相对路径，均会自动暂存为用户可下载的交付物并在返回结果的 artifacts 中列出。"
        ),
    )
    async def execute_python(
        code: Annotated[str, Field(description="待在常驻 Python 内核中执行的完整 Python 代码")],
        input_artifact_ids: Annotated[
            list[str] | None,
            Field(default=None, max_length=10, description="可选；额外只读挂载至 /input/ 的历史会话文件 artifact_id 列表（最多 10 个，来自 list_session_files）"),
        ] = None,
        publish_files: Annotated[
            list[str] | None,
            Field(default=None, description="可选；执行成功（exit_code=0）后需发布为用户下载卡片的 /workspace 相对路径或 /output/<文件名> 列表"),
        ] = None,
    ) -> str:
        extra_ids = list(dict.fromkeys(item.strip() for item in (input_artifact_ids or []) if isinstance(item, str) and item.strip()))
        if len(extra_ids) > 10:
            raise ToolException("单次最多额外指定 10 个输入文件")
        return await run_sandbox_execution(
            context,
            manager,
            tool_name="execute_python",
            settings=settings,
            runner=lambda instance, timeout_seconds: instance.exec_python(code, timeout_seconds=timeout_seconds),
            extra_input_ids=extra_ids,
            publish_files=publish_files or (),
            include_mounted_inputs=True,
        )

    execute_python.handle_tool_error = True
    return execute_python


def _normalize_bash_cwd(cwd: str) -> str:
    cleaned = (cwd or "/workspace").strip()
    if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
        return "/workspace"
    if cleaned.startswith("/workspace/"):
        rel = validate_sandbox_relpath(cleaned[len("/workspace/") :], allow_inputs=False)
        return f"/workspace/{rel}"
    if not cleaned.startswith("/"):
        rel = validate_sandbox_relpath(cleaned, allow_inputs=False)
        return f"/workspace/{rel}"
    raise ValueError("cwd 必须位于 /workspace 目录内")


def bash_execution_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=settings)

    @tool(
        "execute_bash",
        description=(
            "在当前会话沙箱中执行非交互式 Bash 命令（默认工作目录 /workspace，无外网访问）。\n"
            "环境特性：每次调用启动独立子 Shell，/workspace 与 /output 中的文件改动持久保留，但单次命令内的 cd 与导出环境变量不跨调用保留；"
            "沙箱无外网连接，curl、wget、pip install、apt、npm install 等联网命令将失败。\n"
            "工具选择规范：读写、局部编辑与列举 /workspace 文本文件时优先使用专用结构化工具"
            "（read_workspace_file、write_workspace_file、edit_workspace_file、list_workspace_files），避免使用 cat、head、sed、awk 或重定向拼接文件；"
            "数据分析、绘图及生成 Office/PDF 二进制文件优先使用常驻内核 execute_python，本工具主要用于系统命令、文件打包转换或运行 /workspace/skills/<skill_name>/ 下的脚本。\n"
            "交付机制：命令退出码为 0 时，写入 /output/<文件名> 或通过 publish_files 指定的文件会自动暂存为可下载交付物。"
        ),
    )
    async def execute_bash(
        command: Annotated[str, Field(description="待执行的非交互式 Bash 命令字符串（最大 64 KiB）")],
        cwd: Annotated[str, Field(default="/workspace", description="命令执行工作目录，必须位于 /workspace 内，默认 /workspace")] = "/workspace",
        publish_files: Annotated[
            list[str] | None,
            Field(default=None, description="可选；命令成功（exit_code=0）后需发布为用户下载卡片的 /workspace 相对路径或 /output/<文件名> 列表"),
        ] = None,
    ) -> str:
        if not isinstance(command, str) or not command.strip():
            raise ToolException("待执行的 Bash 命令不能为空")
        if len(command.encode("utf-8")) > MAX_CODE_BYTES:
            raise ToolException("Bash 命令不能超过 64 KiB")
        try:
            clean_cwd = _normalize_bash_cwd(cwd)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        return await run_sandbox_execution(
            context,
            manager,
            tool_name="execute_bash",
            settings=settings,
            runner=lambda instance, timeout_seconds: instance.exec_bash(command, cwd=clean_cwd, timeout_seconds=timeout_seconds),
            publish_files=publish_files or (),
            include_mounted_inputs=False,
        )

    execute_bash.handle_tool_error = True
    return execute_bash
