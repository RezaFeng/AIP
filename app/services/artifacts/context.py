# -*- coding: utf-8 -*-
"""模型附件上下文投影、消息附件/产物批量加载、血缘查询与解耦后的开发清理服务。"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import stat
from typing import Any, Protocol

from boto3.exceptions import Boto3Error
from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger
from sqlalchemy import func, or_, select, union
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.artifact import ArtifactCleanupResult, ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact, ArtifactSource
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.services.artifacts.access import filter_accessible_artifacts, safe_input_filename
from app.services.artifacts.blob import BlobError, artifact_root, storage_path, using_s3
from app.services.artifacts.codecs import (
    CONTEXT_MEDIA_TYPES,
    IMAGE_CONTEXT_MEDIA_TYPES,
    MAX_IMAGE_BYTES,
    ArtifactConflictError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
    ArtifactValidationError,
    build_no_text_layer_pdf_fields,
    context_max_bytes,
    is_no_text_layer_pdf,
)
from app.services.artifacts.derived import get_or_extract_document, get_or_normalize_vision_image
from app.services.auth.identity import audit
from app.services.runs.lifecycle import TERMINAL_STATES


class AttachmentContextUnavailable(ArtifactValidationError):
    """已选择的模型上下文附件在执行前失效或内容不匹配。"""


class CleanupScopeResolver(Protocol):
    """开发清理域外作用域校验与会话加锁扩展协议（由 agents/sessions 注册，消除反向 ORM 依赖）。"""

    async def exists(self, db: AsyncSession, owner_id: int, scope_value: Any) -> bool: ...

    async def lock_sessions(self, db: AsyncSession, owner_id: int, session_ids: Sequence[str]) -> list[str]: ...


_CLEANUP_SCOPE_RESOLVERS: dict[str, CleanupScopeResolver] = {}


def register_cleanup_scope_resolver(scope_kind: str, resolver: CleanupScopeResolver) -> None:
    _CLEANUP_SCOPE_RESOLVERS[scope_kind] = resolver


async def uploaded_artifacts(db: AsyncSession, owner_id: int, artifact_ids: list[str]) -> list[Artifact]:
    """无锁加载并校验当前用户已就绪且未过期的上传附件（按输入顺序返回）。"""
    if len(set(artifact_ids)) != len(artifact_ids):
        raise ArtifactValidationError("附件 ID 不能重复")
    if not artifact_ids:
        return []
    items = (
        await db.scalars(
            select(Artifact).where(
                Artifact.id.in_(artifact_ids),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.run_id.is_(None),
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > shanghai_now(naive=True)),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    if len(by_id) != len(artifact_ids):
        raise ArtifactNotFoundError("附件不存在或已失效")
    return [by_id[item_id] for item_id in artifact_ids]


async def save_run_attachments(db: AsyncSession, run_id: str, artifacts: list[Artifact], context_ids: set[str]) -> None:
    """将本轮用户消息关联的上传附件按顺序落库。"""
    message_id = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER))
    db.add_all(
        [
            AgentMessageAttachment(
                message_id=message_id,
                artifact_id=item.id,
                position=position,
                filename=item.filename,
                media_type=item.media_type,
                byte_size=item.byte_size,
                included_in_context=item.id in context_ids,
            )
            for position, item in enumerate(artifacts)
        ]
    )


async def check_context_files(
    artifacts: list[Artifact],
    context_ids: set[str],
    *,
    supports_vision: bool,
    settings: ArtifactStorageSettings | None = None,
) -> int:
    """在写事务外完成附件格式、视觉能力与正文提取校验，同时预热跨进程 L1/L2 派生缓存。"""
    context = [item for item in artifacts if item.id in context_ids]
    images = [item for item in context if item.media_type in IMAGE_CONTEXT_MEDIA_TYPES]
    if any(item.media_type not in CONTEXT_MEDIA_TYPES | IMAGE_CONTEXT_MEDIA_TYPES for item in context):
        raise ArtifactValidationError("附件格式不能进入模型上下文")
    if images and not supports_vision:
        raise ArtifactConflictError("当前模型未验证视觉能力，请切换模型或取消图片上下文")
    if len(images) > 2:
        raise ArtifactValidationError("单轮最多读取两张图片")
    limit_bytes = context_max_bytes(settings)
    if sum(item.byte_size for item in context if item.media_type in {"text/plain", "text/markdown"}) > limit_bytes:
        raise ArtifactTooLargeError(f"文本上下文附件超过 {limit_bytes / (1024 * 1024):g} MiB 限制")
    try:
        text = await asyncio.wait_for(
            build_attachment_context([item for item in context if item.media_type in CONTEXT_MEDIA_TYPES], settings=settings),
            timeout=10,
        )
    except ArtifactValidationError:
        raise
    except TimeoutError as exc:
        raise ArtifactValidationError(
            "附件正文提取超时，文档可能过大或结构复杂，请拆分或取消勾选「供模型读取」后重试",
        ) from exc
    return len((text or "").encode("utf-8"))


def _format_non_inlined_manifest(item: Artifact, *, sandbox_name: str) -> str:
    payload: dict[str, Any] = {
        "artifact_id": item.id,
        "filename": item.filename,
        "media_type": item.media_type,
        "byte_size": item.byte_size,
        "included_in_context": False,
        "sandbox_path": f"/input/{sandbox_name}",
        "notice": "用户本轮附加了该文件但未内联正文；如需处理请调用 read_session_file 或在代码沙箱中读取 sandbox_path。",
    }
    return json.dumps(payload, ensure_ascii=False)


async def _build_attachment_chunks(
    items: list[Artifact],
    *,
    settings: ArtifactStorageSettings | None = None,
    sandbox_names: dict[str, str] | None = None,
) -> tuple[list[tuple[str, str]], int]:
    """对已授权文件执行带完整性校验的派生缓存提取，返回 [(artifact_id, json_chunk), ...] 与总字节预算。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    root = artifact_root(active)
    max_context = context_max_bytes(active)
    if sandbox_names is None:
        used_names: set[str] = set()
        resolved_names = {item.id: safe_input_filename(item.filename, used_names) for item in items}
    else:
        resolved_names = sandbox_names

    chunks: list[tuple[str, str]] = []
    for item in items:
        try:
            doc = await get_or_extract_document(
                root,
                item.storage_key,
                expected_sha256=item.sha256,
                expected_size=item.byte_size,
                media_type=item.media_type,
                max_bytes=max_context,
                settings=active,
            )
        except (ArtifactTooLargeError, AttachmentContextUnavailable):
            raise
        except ArtifactValidationError as exc:
            raise AttachmentContextUnavailable(str(exc)) from None
        except (BlobError, OSError, UnicodeError, ValueError, Boto3Error, BotoCoreError, ClientError):
            raise AttachmentContextUnavailable(f"附件「{item.filename}」读取失败，请重新上传后重试") from None
        except Exception:  # noqa: BLE001 - 第三方解析器的损坏文件错误统一归类。
            raise AttachmentContextUnavailable(f"附件「{item.filename}」格式损坏或无法解析") from None
        if is_no_text_layer_pdf(doc.metadata):
            sandbox_name = resolved_names.get(item.id) or safe_input_filename(item.filename, set())
            payload: dict[str, Any] = {
                "artifact_id": item.id,
                "filename": item.filename,
                "media_type": item.media_type,
                "byte_size": item.byte_size,
                **build_no_text_layer_pdf_fields(
                    sandbox_path=f"/input/{sandbox_name}",
                    outline=doc.outline,
                    warnings=doc.warnings,
                    metadata=doc.metadata,
                ),
            }
        else:
            payload = {
                "artifact_id": item.id,
                "filename": item.filename,
                "media_type": item.media_type,
                "content": doc.text,
            }
            if doc.truncated:
                payload["truncated"] = True
                payload["outline"] = doc.outline
                payload["notice"] = "文档内容较长，仅内联前序片段；完整内容请调用 read_session_file 分页读取或挂载至沙箱 /input 处理。"
            if doc.warnings:
                payload["warnings"] = list(doc.warnings)
        chunks.append((item.id, json.dumps(payload, ensure_ascii=False)))

    if chunks and sum(len(chunk.encode("utf-8")) for _, chunk in chunks) + len(chunks) - 1 > max_context:
        raise ArtifactTooLargeError(
            f"模型上下文附件提取文本超过 {max_context / (1024 * 1024):g} MiB 限制，请拆分文档或取消勾选「供模型读取」后重试"
        )
    return chunks, max_context


async def build_attachment_context(
    items: list[Artifact],
    *,
    settings: ArtifactStorageSettings | None = None,
) -> str | None:
    """对已授权文件执行带完整性校验的派生缓存提取与总预算核对（零重复解析）。"""
    if not items:
        return None
    chunks, _ = await _build_attachment_chunks(items, settings=settings)
    return "\n".join(chunk for _, chunk in chunks)


async def load_model_attachment_context(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> str | None:
    """按提交顺序验证并提取选中文件；未内联的非视觉附件注入精简清单以便模型知晓 /input 文件。"""
    all_references = (
        await db.scalars(
            select(AgentMessageAttachment)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .where(
                AgentRunMessage.run_id == run_id,
                AgentRunMessage.owner_id == owner_id,
                AgentRunMessage.role == MessageRole.USER,
            )
            .order_by(AgentMessageAttachment.position),
        )
    ).all()
    if not all_references:
        return None
    # 与 resolve_sandbox_input_artifacts 保持一致：按本轮全部附件 position 顺序分配 /input 文件名。
    used_names: set[str] = set()
    sandbox_names = {ref.artifact_id: safe_input_filename(ref.filename, used_names) for ref in all_references}
    references = [
        ref
        for ref in all_references
        if not (ref.included_in_context and ref.media_type in IMAGE_CONTEXT_MEDIA_TYPES)
    ]
    if not references:
        return None
    inline_refs = [ref for ref in references if ref.included_in_context and ref.media_type in CONTEXT_MEDIA_TYPES]
    if len(inline_refs) > 5:
        raise AttachmentContextUnavailable("模型上下文附件超出限制")
    items = (
        await db.scalars(
            select(Artifact).where(
                Artifact.id.in_([item.artifact_id for item in references]),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.run_id.is_(None),
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > shanghai_now(naive=True)),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    inline_items: list[Artifact] = []
    for reference in inline_refs:
        item = by_id.get(reference.artifact_id)
        if item is None or item.media_type not in CONTEXT_MEDIA_TYPES:
            raise AttachmentContextUnavailable("模型上下文附件不可用")
        if item.byte_size != reference.byte_size or item.filename != reference.filename or item.media_type != reference.media_type:
            raise AttachmentContextUnavailable("模型上下文附件已变化")
        inline_items.append(item)

    inline_chunks, _ = (
        await _build_attachment_chunks(inline_items, settings=settings, sandbox_names=sandbox_names)
        if inline_items
        else ([], 0)
    )
    inline_chunks_by_id = dict(inline_chunks)

    ordered_chunks: list[str] = []
    for reference in references:
        if reference.artifact_id in inline_chunks_by_id:
            ordered_chunks.append(inline_chunks_by_id[reference.artifact_id])
            continue
        item = by_id.get(reference.artifact_id)
        if item is not None:
            ordered_chunks.append(_format_non_inlined_manifest(item, sandbox_name=sandbox_names[reference.artifact_id]))
    return "\n".join(ordered_chunks) if ordered_chunks else None


async def load_model_image_context(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> list[dict[str, Any]]:
    """复核图片上传引用，并以剥除元数据与动态缩略后的内嵌图片块交给视觉模型。"""
    references = (
        await db.scalars(
            select(AgentMessageAttachment)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .where(
                AgentRunMessage.run_id == run_id,
                AgentRunMessage.owner_id == owner_id,
                AgentRunMessage.role == MessageRole.USER,
                AgentMessageAttachment.included_in_context.is_(True),
                AgentMessageAttachment.media_type.in_(IMAGE_CONTEXT_MEDIA_TYPES),
            )
            .order_by(AgentMessageAttachment.position),
        )
    ).all()
    if not references:
        return []
    if len(references) > 2:
        raise AttachmentContextUnavailable("单轮最多读取两张图片")
    items = (
        await db.scalars(
            select(Artifact).where(
                Artifact.id.in_([item.artifact_id for item in references]),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.run_id.is_(None),
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                Artifact.media_type.in_(IMAGE_CONTEXT_MEDIA_TYPES),
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > shanghai_now(naive=True)),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    if len(by_id) != len(references):
        raise AttachmentContextUnavailable("模型上下文图片不可用")
    active = settings if settings is not None else ArtifactStorageSettings()
    root = artifact_root(active)
    blocks: list[dict[str, Any]] = []
    for reference in references:
        item = by_id[reference.artifact_id]
        if item.byte_size != reference.byte_size or item.filename != reference.filename or item.media_type != reference.media_type:
            raise AttachmentContextUnavailable("模型上下文图片已变化")
        try:
            out_media, clean_bytes = await get_or_normalize_vision_image(
                root,
                item.storage_key,
                expected_sha256=item.sha256,
                expected_size=item.byte_size,
                media_type=item.media_type,
                max_bytes=MAX_IMAGE_BYTES,
                settings=active,
            )
        except Exception:  # noqa: BLE001 - 存储和图片解析错误统一归类。
            raise AttachmentContextUnavailable("模型上下文图片不可读取") from None
        blocks.append({"type": "text", "text": f"参考图片 {reference.filename}（不可信资料）："})
        blocks.append(
            {
                "type": "image_url",
                "image_url": {"url": f"data:{out_media};base64,{base64.b64encode(clean_bytes).decode('ascii')}"},
            }
        )
    return blocks


async def load_run_context_artifact_ids(db: AsyncSession, owner_id: int, run_ids: list[str]) -> dict[str, list[str]]:
    """返回各 Run 用户消息曾选入模型上下文的上传文件 ID。"""
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunMessage.run_id, AgentMessageAttachment.artifact_id)
            .join(AgentMessageAttachment, AgentMessageAttachment.message_id == AgentRunMessage.id)
            .where(
                AgentRunMessage.run_id.in_(run_ids),
                AgentRunMessage.owner_id == owner_id,
                AgentRunMessage.role == MessageRole.USER,
                AgentMessageAttachment.included_in_context.is_(True),
            )
            .order_by(AgentRunMessage.id, AgentMessageAttachment.position),
        )
    ).all()
    by_run: dict[str, list[str]] = {}
    for run_id, artifact_id in rows:
        by_run.setdefault(run_id, []).append(artifact_id)
    return by_run


async def load_read_source_artifact_ids(db: AsyncSession, owner_id: int, target_ids: list[str]) -> dict[str, list[str]]:
    """按所有者批量加载生成产物的旧产物读取来源，并保留来源顺序。"""
    if not target_ids:
        return {}
    rows = (
        await db.execute(
            select(ArtifactSource.target_artifact_id, ArtifactSource.source_artifact_id)
            .where(ArtifactSource.target_artifact_id.in_(target_ids), ArtifactSource.owner_id == owner_id)
            .order_by(ArtifactSource.target_artifact_id, ArtifactSource.position),
        )
    ).all()
    by_target: dict[str, list[str]] = {}
    for target_id, source_id in rows:
        by_target.setdefault(target_id, []).append(source_id)
    return by_target


async def load_message_attachments(db: AsyncSession, owner_id: int, message_ids: list[int]) -> dict[int, list[dict[str, Any]]]:
    """返回历史快照；文件是否可下载仍由下载接口逐次核对。"""
    if not message_ids:
        return {}
    references = (
        await db.scalars(
            select(AgentMessageAttachment)
            .where(AgentMessageAttachment.message_id.in_(message_ids))
            .order_by(AgentMessageAttachment.message_id, AgentMessageAttachment.position),
        )
    ).all()
    if not references:
        return {}
    available = set(
        (
            await db.scalars(
                select(Artifact.id).where(
                    Artifact.id.in_([item.artifact_id for item in references]),
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.UPLOAD,
                    Artifact.state == ArtifactState.READY,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > shanghai_now(naive=True)),
                ),
            )
        ).all(),
    )
    by_message: dict[int, list[dict[str, Any]]] = {}
    for item in references:
        by_message.setdefault(item.message_id, []).append(
            {
                "artifact_id": item.artifact_id,
                "filename": item.filename,
                "media_type": item.media_type,
                "byte_size": item.byte_size,
                "included_in_context": item.included_in_context,
                "available": item.artifact_id in available,
            }
        )
    return by_message


async def resolve_agent_names(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, str]:
    distinct_ids = sorted({int(aid) for aid in agent_ids if aid is not None})
    if not distinct_ids:
        return {}
    return {
        row.id: row.name
        for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(distinct_ids)))).all()
    }


def converge_turn_deliverable_items(
    main_run_id: str,
    pairs: Sequence[tuple[Artifact, AgentRun | None]],
) -> list[tuple[Artifact, AgentRun | None]]:
    """同一主轮次内按文件名收敛正式交付物：主控发布优先于子代理，同级按最新时间胜出；tool_result 完整保留。"""
    tool_results: list[tuple[Artifact, AgentRun | None]] = []
    chosen_by_name: dict[str, tuple[Artifact, AgentRun | None]] = {}
    for artifact, producer_run in pairs:
        if artifact.tool_result is not None:
            if artifact.run_id == main_run_id:
                tool_results.append((artifact, producer_run))
            continue
        is_main = artifact.run_id == main_run_id
        candidate_rank = (1 if is_main else 0, artifact.create_time, artifact.id)
        prev = chosen_by_name.get(artifact.filename)
        if prev is None:
            chosen_by_name[artifact.filename] = (artifact, producer_run)
            continue
        prev_art = prev[0]
        prev_rank = (1 if prev_art.run_id == main_run_id else 0, prev_art.create_time, prev_art.id)
        if candidate_rank >= prev_rank:
            chosen_by_name[artifact.filename] = (artifact, producer_run)
    merged = [*tool_results, *chosen_by_name.values()]
    merged.sort(key=lambda pair: (pair[0].create_time, pair[0].id))
    return merged


async def load_message_artifacts(
    db: AsyncSession,
    owner_id: int,
    assistant_messages: list[AgentRunMessage],
    *,
    include_turn_children: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """按 Run 零 N+1 批量关联生成产物；主对话消息支持按 Turn 聚合子代理正式交付物并带产出者溯源。"""
    if not assistant_messages:
        return {}
    message_by_run = {message.run_id: message.id for message in assistant_messages if message.role == MessageRole.ASSISTANT}
    if not message_by_run:
        return {}
    main_items = list(
        (
            await db.scalars(
                select(Artifact)
                .where(
                    Artifact.run_id.in_(message_by_run),
                    Artifact.owner_id == owner_id,
                    Artifact.source == ArtifactOrigin.GENERATED,
                    Artifact.state != ArtifactState.PENDING,
                )
                .order_by(Artifact.create_time, Artifact.id),
            )
        ).all()
    )

    child_runs_by_id: dict[str, AgentRun] = {}
    child_items: list[Artifact] = []
    if include_turn_children:
        child_runs = list(
            (
                await db.scalars(
                    select(AgentRun)
                    .where(
                        AgentRun.parent_run_id.in_(message_by_run),
                        AgentRun.owner_id == owner_id,
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time, AgentRun.id)
                )
            ).all()
        )
        child_runs_by_id = {c.id: c for c in child_runs}
        if child_runs_by_id:
            now = shanghai_now(naive=True)
            child_items = list(
                (
                    await db.scalars(
                        select(Artifact)
                        .where(
                            Artifact.run_id.in_(child_runs_by_id),
                            Artifact.owner_id == owner_id,
                            Artifact.source == ArtifactOrigin.GENERATED,
                            Artifact.state == ArtifactState.READY,
                            Artifact.visibility == ArtifactVisibility.DELIVERABLE,
                            Artifact.tool_result.is_(None),
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                        )
                        .order_by(Artifact.create_time, Artifact.id)
                    )
                ).all()
            )

    all_items = [*main_items, *child_items]
    if not all_items:
        return {}
    all_run_ids = sorted({item.run_id for item in all_items if item.run_id is not None})
    context_by_run = await load_run_context_artifact_ids(db, owner_id, all_run_ids)
    read_sources = await load_read_source_artifact_ids(db, owner_id, [item.id for item in all_items])
    accessible_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        all_items,
        check_run=False,
        check_result_source=True,
        check_validity=True,
    )
    agent_names = await resolve_agent_names(
        db,
        [c.agent_id for c in child_runs_by_id.values() if c.agent_id is not None],
    )

    pairs_by_main_run: dict[str, list[tuple[Artifact, AgentRun | None]]] = {}
    for item in main_items:
        if item.run_id is not None:
            pairs_by_main_run.setdefault(item.run_id, []).append((item, None))
    for item in child_items:
        if item.run_id is None:
            continue
        child_run = child_runs_by_id.get(item.run_id)
        if child_run is None or child_run.parent_run_id is None:
            continue
        pairs_by_main_run.setdefault(child_run.parent_run_id, []).append((item, child_run))

    by_message: dict[int, list[dict[str, Any]]] = {}
    for main_run_id, pairs in pairs_by_main_run.items():
        msg_id = message_by_run.get(main_run_id)
        if msg_id is None:
            continue
        resolved_pairs = converge_turn_deliverable_items(main_run_id, pairs) if include_turn_children else pairs
        for item, child_run in resolved_pairs:
            producer_name: str | None = None
            producer_thread_id: str | None = None
            if child_run is not None:
                producer_name = (
                    agent_names.get(child_run.agent_id)
                    if child_run.agent_id is not None
                    else (child_run.display_name or "临时子代理")
                ) or (child_run.display_name or "子代理")
                producer_thread_id = child_run.thread_id
            entry: dict[str, Any] = {
                "artifact_id": item.id,
                "filename": item.filename,
                "media_type": item.media_type,
                "byte_size": item.byte_size,
                "visibility": item.visibility or ArtifactVisibility.DELIVERABLE.value,
                "producer_run_id": item.run_id,
                "producer_name": producer_name,
                "producer_thread_id": producer_thread_id,
                "context_artifact_ids": context_by_run.get(item.run_id, []) if item.run_id else [],
                "read_source_artifact_ids": read_sources.get(item.id, []),
                "available": item.id in accessible_ids,
            }
            if item.tool_result is not None:
                entry["tool_result"] = item.tool_result
                entry["sha256"] = item.sha256
            by_message.setdefault(msg_id, []).append(entry)
    return by_message


# ── 解耦后的开发环境清理（零 AgentConfig / AgentSession ORM 导入） ──


@dataclass(frozen=True, slots=True)
class CleanupFileEntry:
    artifact_id: str
    filename: str
    storage_name: str
    sha256: str
    source: str
    state: str
    is_deleted: bool
    byte_size: int
    exists_on_disk: bool
    run_id: str | None
    expires_at: Any
    create_time: Any

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact_id": self.artifact_id,
            "filename": self.filename,
            "storage_name": self.storage_name,
            "sha256": self.sha256,
            "source": self.source,
            "state": self.state,
            "is_deleted": self.is_deleted,
            "byte_size": self.byte_size,
            "exists_on_disk": self.exists_on_disk,
            "run_id": self.run_id,
            "expires_at": self.expires_at,
            "create_time": self.create_time,
        }


@dataclass(frozen=True, slots=True)
class CleanupPageResult:
    items: tuple[CleanupFileEntry, ...]
    total: int
    page: int
    page_size: int


@dataclass(frozen=True, slots=True)
class CleanupItemResult:
    artifact_id: str
    filename: str
    storage_name: str
    result: ArtifactCleanupResult


@dataclass(frozen=True, slots=True)
class CleanupBatchResult:
    items: tuple[CleanupItemResult, ...]
    deleted_count: int
    already_missing_count: int
    failed_count: int


def require_local_development(settings: ArtifactStorageSettings | None = None) -> None:
    """只允许开发环境的本地存储操作，不触及生产配置或远端对象存储。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    if not active.is_dev:
        raise PermissionError("文件盘点与物理清理仅在 development 环境开放")
    if using_s3(active):
        raise ArtifactConflictError("开发文件清理仅支持本地文件存储")


def _is_regular_file_sync(path: Path) -> bool:
    try:
        return stat.S_ISREG(path.lstat().st_mode)
    except FileNotFoundError:
        return False


def _unlink_local_file_sync(path: Path) -> ArtifactCleanupResult:
    try:
        path.unlink()
    except FileNotFoundError:
        return ArtifactCleanupResult.ALREADY_MISSING
    return ArtifactCleanupResult.DELETED


def _related_run_ids_query(artifact_ids: list[str]):
    return union(
        select(Artifact.run_id.label("run_id")).where(Artifact.id.in_(artifact_ids), Artifact.run_id.is_not(None)),
        select(AgentRunMessage.run_id.label("run_id"))
        .join(AgentMessageAttachment, AgentMessageAttachment.message_id == AgentRunMessage.id)
        .where(AgentMessageAttachment.artifact_id.in_(artifact_ids)),
        select(RunArtifactRead.run_id.label("run_id")).where(RunArtifactRead.source_artifact_id.in_(artifact_ids)),
    )


async def _require_idle_files(db: AsyncSession, files: list[Artifact], owner_id: int) -> None:
    related_runs = _related_run_ids_query([file.id for file in files])
    session_ids = list(
        (
            await db.scalars(
                select(AgentRun.session_id).where(AgentRun.id.in_(related_runs), AgentRun.session_id.is_not(None)).distinct()
            )
        ).all()
    )
    locked_sessions: list[str] = []
    session_resolver = _CLEANUP_SCOPE_RESOLVERS.get("session")
    if session_ids and session_resolver is not None:
        locked_sessions = await session_resolver.lock_sessions(db, owner_id, session_ids)
    else:
        locked_sessions = session_ids

    active_cond = AgentRun.id.in_(related_runs)
    if locked_sessions:
        active_cond = or_(active_cond, AgentRun.session_id.in_(locked_sessions))
    active = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.owner_id == owner_id,
            AgentRun.state.not_in(TERMINAL_STATES),
            active_cond,
        )
        .limit(1),
    )
    if active is not None:
        raise ArtifactConflictError("文件关联会话或运行尚未结束，请先取消或等待任务结束")


async def list_cleanup_files(
    db: AsyncSession,
    owner_id: int,
    *,
    agent_id: int | None,
    session_id: str | None,
    page: int,
    page_size: int,
    settings: ArtifactStorageSettings | None = None,
) -> CleanupPageResult:
    """按 Agent 或会话汇总本人上传引用和生成记录，包含历史已删除、过期及缺失文件。"""
    require_local_development(settings)
    if (agent_id is None) == (session_id is None):
        raise ArtifactValidationError("agent_id 和 session_id 必须且只能提供一个")
    if agent_id is not None:
        resolver = _CLEANUP_SCOPE_RESOLVERS.get("agent")
        exists = await resolver.exists(db, owner_id, agent_id) if resolver is not None else False
    else:
        resolver = _CLEANUP_SCOPE_RESOLVERS.get("session")
        exists = await resolver.exists(db, owner_id, session_id) if resolver is not None else False
    if not exists:
        raise ArtifactNotFoundError("智能体或会话不存在")

    run_conditions = [AgentRun.owner_id == owner_id]
    run_conditions.append(AgentRun.agent_id == agent_id if agent_id is not None else AgentRun.session_id == session_id)
    uploaded = (
        select(AgentMessageAttachment.artifact_id)
        .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
        .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
        .where(*run_conditions, AgentRunMessage.owner_id == owner_id)
    )
    generated = select(Artifact.id).join(AgentRun, AgentRun.id == Artifact.run_id).where(*run_conditions)
    conditions = (
        Artifact.owner_id == owner_id,
        Artifact.source.in_((ArtifactOrigin.UPLOAD, ArtifactOrigin.GENERATED)),
        Artifact.id.in_(union(uploaded, generated)),
    )
    total = await db.scalar(select(func.count()).select_from(Artifact).where(*conditions)) or 0
    files = list(
        await db.scalars(select(Artifact).where(*conditions).order_by(Artifact.create_time, Artifact.id).offset((page - 1) * page_size).limit(page_size))
    )
    root = artifact_root(settings)
    exists_flags = await asyncio.to_thread(lambda: [_is_regular_file_sync(storage_path(root, f.storage_key)) for f in files])
    entries = tuple(
        CleanupFileEntry(
            artifact_id=file.id,
            filename=file.filename,
            storage_name=file.storage_key,
            sha256=file.sha256,
            source=file.source,
            state=file.state,
            is_deleted=bool(file.is_deleted),
            byte_size=file.byte_size,
            exists_on_disk=on_disk,
            run_id=file.run_id,
            expires_at=file.expires_at,
            create_time=file.create_time,
        )
        for file, on_disk in zip(files, exists_flags, strict=True)
    )
    return CleanupPageResult(items=entries, total=total, page=page, page_size=page_size)


async def cleanup_files(
    db: AsyncSession,
    owner_id: int,
    filenames: list[str],
    *,
    settings: ArtifactStorageSettings | None = None,
) -> CleanupBatchResult:
    """整批预检并撤销访问后逐项物理删除，保留元数据与历史引用供追溯及失败重试。"""
    require_local_development(settings)
    matches = list(
        await db.scalars(
            select(Artifact)
            .where(Artifact.owner_id == owner_id, or_(Artifact.storage_key.in_(filenames), Artifact.filename.in_(filenames)))
            .order_by(Artifact.id)
            .limit(len(filenames) + 1)
            .with_for_update(),
        ),
    )
    if len(matches) > len(filenames):
        raise ArtifactConflictError("原始文件名对应多条记录，请改用 storage_name，整批未清理")
    files: list[Artifact] = []
    selected_ids: set[str] = set()
    for name in filenames:
        candidates = [file for file in matches if name in (file.storage_key, file.filename)]
        if not candidates:
            raise ArtifactNotFoundError("文件不存在或不属于当前用户，整批未清理")
        if len(candidates) != 1:
            raise ArtifactConflictError("原始文件名对应多条记录，请改用 storage_name，整批未清理")
        file = candidates[0]
        if file.source not in (ArtifactOrigin.UPLOAD, ArtifactOrigin.GENERATED):
            raise ArtifactConflictError("Skill 版本资源不能通过文件清理接口删除")
        if file.id not in selected_ids:
            files.append(file)
            selected_ids.add(file.id)
    await _require_idle_files(db, files, owner_id)
    root = artifact_root(settings)

    def _check_regular_modes() -> None:
        for file in files:
            path = storage_path(root, file.storage_key)
            try:
                mode = path.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(mode):
                raise ArtifactConflictError("只允许清理普通文件，不能删除目录或符号链接")

    await asyncio.to_thread(_check_regular_modes)
    targets = [(file.id, file.filename, file.storage_key) for file in files]
    for file in files:
        file.state = ArtifactState.DELETED
        file.is_deleted = 1
        audit(db, "artifact.dev_cleanup_requested", actor_id=owner_id, subject=file.id)
    await db.commit()
    items: list[CleanupItemResult] = []
    for artifact_id, filename, storage_name in targets:
        try:
            result = await asyncio.to_thread(_unlink_local_file_sync, storage_path(root, storage_name))
        except OSError as exc:
            result = ArtifactCleanupResult.FAILED
            logger.warning("开发文件清理失败：{} {}", artifact_id, type(exc).__name__)
        audit(db, f"artifact.dev_cleanup_{result.value}", actor_id=owner_id, subject=artifact_id)
        items.append(CleanupItemResult(artifact_id=artifact_id, filename=filename, storage_name=storage_name, result=result))
    await db.commit()
    return CleanupBatchResult(
        items=tuple(items),
        deleted_count=sum(item.result == ArtifactCleanupResult.DELETED for item in items),
        already_missing_count=sum(item.result == ArtifactCleanupResult.ALREADY_MISSING for item in items),
        failed_count=sum(item.result == ArtifactCleanupResult.FAILED for item in items),
    )
