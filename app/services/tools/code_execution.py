import asyncio
import hashlib
import json
import os
import stat
from pathlib import Path
from typing import Annotated

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field
from sqlalchemy import select

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRunMessage, RunArtifactRead
from app.services.artifacts.private_blob_store import read_blob
from app.services.artifacts.store import (
    ArtifactValidationError,
    MAX_GENERATED_FILE_BYTES,
    artifact_root,
    can_access_result_source,
    stage_generated_artifact,
)
from app.services.sessions.files import find_readable_session_file
from app.services.sessions.workspace_fs import (
    resolve_run_workspace_dir,
    resolve_workspace_subpath,
    snapshot_workspace_files,
)
from app.services.tools.call_timeouts import effective_tool_timeout
from app.services.tools.code_sandbox import (
    CodeInputFile,
    CodeOutputFile,
    CodeSandboxBackend,
    DockerCodeSandbox,
    StatefulWorkspaceSandbox,
)
from app.services.tools.registry import ToolContext

CODE_EXECUTION_PROMPT_FRAGMENT = (
    "\n数据分析、绘图或生成 DOCX/XLSX/PPTX/PDF/图片时用 execute_python（纯文本交付直接用 write_session_file）：\n"
    "- 同轮共享常驻 Python 内核与持久化 /workspace（子目录与变量跨调用保留，不占交付配额）；"
    "附件与前序产物挂载在只读 /input/，历史文件可用 input_artifact_ids 挂载。\n"
    "- 仅 /output/<文件名> 或 publish_files 指定文件成为最终交付物；中间图表/草稿留 /workspace/。\n"
    "- 长文档请先用 write_workspace_file（可用 append=True）写结构化内容到 /workspace/，图表存 /workspace/figs/，"
    "再用简短脚本渲染到 /output/，避免单次巨型代码触发输出截断。\n"
    "- 预装 pandas/numpy/matplotlib/pillow/openpyxl/python-docx/python-pptx/reportlab/pypdf 及公文中文字体"
    "（PDF 可 import soe_fonts; soe_fonts.register_reportlab_fonts()）；固定 Skill 模板仍用 render_skill_document。"
)


def _safe_input_filename(raw_name: str, used: set[str]) -> str:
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


def _load_inputs_manifest(workspace_dir: Path) -> dict[str, dict[str, str | int]]:
    manifest_path = workspace_dir / ".yp-inputs.json"
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return {}
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_inputs_manifest(workspace_dir: Path, manifest: dict[str, dict[str, str | int]]) -> None:
    manifest_path = workspace_dir / ".yp-inputs.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    os.chmod(manifest_path, 0o644)


def _write_input_blob(inputs_dir: Path, filename: str, blob: bytes) -> None:
    inputs_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    target = inputs_dir / filename
    target.write_bytes(blob)
    os.chmod(target, 0o644)


def _read_publish_files(workspace_dir: Path, publish_files: list[str]) -> list[CodeOutputFile]:
    outputs: list[CodeOutputFile] = []
    seen_names: set[str] = set()
    for rel_raw in publish_files:
        target, rel_posix = resolve_workspace_subpath(workspace_dir, rel_raw, allow_inputs=False)
        if not target.is_file() or target.is_symlink():
            raise ValueError(f"publish_files 指定的工作区文件不存在：{rel_posix}")
        st = target.lstat()
        if not stat.S_ISREG(st.st_mode) or st.st_size == 0 or st.st_size > MAX_GENERATED_FILE_BYTES:
            raise ValueError(f"publish_files 指定的文件为空或超过 10 MiB 限制：{rel_posix}")
        out_name = target.name
        if out_name in seen_names:
            continue
        seen_names.add(out_name)
        outputs.append(CodeOutputFile(filename=out_name, content=target.read_bytes()))
    return outputs


def code_execution_tool(context: ToolContext, *, backend: CodeSandboxBackend | None = None) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    sandbox = backend if backend is not None else DockerCodeSandbox(settings.code_sandbox)

    @tool(
        "execute_python",
        description="无网络常驻 Python 内核（工作目录 /workspace，只读输入 /input/，最终交付写 /output/ 或 publish_files）。",
    )
    async def execute_python(
        code: Annotated[str, Field(description="Python 代码")],
        input_artifact_ids: Annotated[
            list[str] | None,
            Field(default=None, max_length=10, description="可选，额外挂载到 /input/ 的 artifact_id"),
        ] = None,
        publish_files: Annotated[
            list[str] | None,
            Field(default=None, max_length=20, description="可选，成功后发布为交付物的 /workspace 相对路径"),
        ] = None,
    ) -> str:
        max_input_bytes = settings.code_sandbox.max_input_bytes
        extra_ids = list(dict.fromkeys(item.strip() for item in (input_artifact_ids or []) if isinstance(item, str) and item.strip()))
        if len(extra_ids) > 10:
            raise ToolException("单次最多额外指定 10 个输入文件")
        publish_list = list(dict.fromkeys(item.strip() for item in (publish_files or []) if isinstance(item, str) and item.strip()))
        if len(publish_list) > 20:
            raise ToolException("单次最多发布 20 个工作区文件")

        async with context.sessions() as db:
            run = await context.require_active(
                db,
                enabled=lambda current: current.id == context.run_id
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
            )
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

            to_read = [
                (item.id, item.filename, item.storage_key, item.byte_size, item.sha256)
                for item in ordered_artifacts
            ]
            workspace_dir = (
                await resolve_run_workspace_dir(db, run, settings)
                if isinstance(sandbox, StatefulWorkspaceSandbox)
                else None
            )

        total_bytes = sum(row[3] for row in to_read)
        if total_bytes > max_input_bytes:
            raise ToolException(f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")

        root = artifact_root(settings.artifact)
        used_names: set[str] = set()
        mounted_summary: list[dict[str, str | int]] = []
        timeout_seconds = effective_tool_timeout(run.tool_timeout_seconds, tool_name="execute_python", settings=settings)
        workspace_changed_files: list[str] = []

        if isinstance(sandbox, StatefulWorkspaceSandbox) and workspace_dir is not None:
            inputs_dir = workspace_dir / "inputs"
            manifest = await asyncio.to_thread(_load_inputs_manifest, workspace_dir)
            new_manifest: dict[str, dict[str, str | int]] = {}
            for art_id, orig_name, key, expected_size, expected_sha in to_read:
                safe_name = _safe_input_filename(orig_name, used_names)
                existing = manifest.get(safe_name)
                cached_target = inputs_dir / safe_name
                if (
                    isinstance(existing, dict)
                    and existing.get("artifact_id") == art_id
                    and existing.get("sha256") == expected_sha
                    and existing.get("byte_size") == expected_size
                    and cached_target.is_file()
                    and not cached_target.is_symlink()
                ):
                    new_manifest[safe_name] = existing
                else:
                    try:
                        blob = await read_blob(root, key, max_bytes=max_input_bytes, settings=settings.artifact)
                    except Exception:
                        raise ToolException(f"读取输入文件 {orig_name} 失败") from None
                    if len(blob) != expected_size or hashlib.sha256(blob).hexdigest() != expected_sha:
                        raise ToolException(f"输入文件 {orig_name} 完整性校验失败")
                    await asyncio.to_thread(_write_input_blob, inputs_dir, safe_name, blob)
                    new_manifest[safe_name] = {
                        "artifact_id": art_id,
                        "sha256": expected_sha,
                        "byte_size": expected_size,
                    }
                mounted_summary.append({"artifact_id": art_id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": expected_size})
            if new_manifest != manifest:
                await asyncio.to_thread(_save_inputs_manifest, workspace_dir, new_manifest)

            before_snap = await asyncio.to_thread(snapshot_workspace_files, workspace_dir, include_inputs=False)
            try:
                async with asyncio.timeout(timeout_seconds + 5):
                    execution = await sandbox.execute_in_workspace(
                        code,
                        run_id=context.run_id,
                        workspace_dir=workspace_dir,
                        timeout_seconds=timeout_seconds,
                    )
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            after_snap = await asyncio.to_thread(snapshot_workspace_files, workspace_dir, include_inputs=False)
            workspace_changed_files = [
                rel_path
                for rel_path, meta in sorted(after_snap.items())
                if before_snap.get(rel_path) != meta
            ]
        else:
            input_files: list[CodeInputFile] = []
            for art_id, orig_name, key, expected_size, expected_sha in to_read:
                try:
                    blob = await read_blob(root, key, max_bytes=max_input_bytes, settings=settings.artifact)
                except Exception:
                    raise ToolException(f"读取输入文件 {orig_name} 失败") from None
                if len(blob) != expected_size or hashlib.sha256(blob).hexdigest() != expected_sha:
                    raise ToolException(f"输入文件 {orig_name} 完整性校验失败")
                safe_name = _safe_input_filename(orig_name, used_names)
                input_files.append(CodeInputFile(filename=safe_name, content=blob))
                mounted_summary.append({"artifact_id": art_id, "filename": safe_name, "path": f"/input/{safe_name}", "byte_size": len(blob)})
            try:
                async with asyncio.timeout(timeout_seconds + 5):
                    execution = await sandbox.execute(code, input_files=input_files, timeout_seconds=timeout_seconds)
            except ValueError as exc:
                raise ToolException(str(exc)) from None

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

        all_outputs = list(execution.output_files)
        if execution.exit_code == 0 and publish_list and workspace_dir is not None:
            try:
                extra_outputs = await asyncio.to_thread(_read_publish_files, workspace_dir, publish_list)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            existing_names = {item.filename for item in all_outputs}
            for item in extra_outputs:
                if item.filename not in existing_names:
                    all_outputs.append(item)
                    existing_names.add(item.filename)

        staged_outputs: list[dict[str, str | int]] = []
        skipped_outputs: list[dict[str, str]] = []
        for out_file in all_outputs:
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

        payload: dict[str, object] = {
            "exit_code": execution.exit_code,
            "stdout": execution.stdout,
            "stderr": execution.stderr,
            "stdout_truncated": execution.stdout_truncated,
            "stderr_truncated": execution.stderr_truncated,
            "duration_ms": execution.duration_ms,
            "workspace_changed_files": workspace_changed_files[:20],
            "mounted_inputs": mounted_summary[:8],
            "artifacts": staged_outputs,
            "skipped_outputs": skipped_outputs,
        }
        if len(mounted_summary) > 8:
            payload["mounted_inputs_total"] = len(mounted_summary)
        return json.dumps(payload, ensure_ascii=False)

    execute_python.handle_tool_error = True
    return execute_python
