# -*- coding: utf-8 -*-
"""模型附件上下文投影、原生多模态图片块、消息附件/产物批量加载与血缘查询。"""

from __future__ import annotations

from collections.abc import Sequence, Set as AbstractSet
import json
from typing import Any

from boto3.exceptions import Boto3Error
from botocore.exceptions import BotoCoreError, ClientError
from pydantic_ai.messages import BinaryContent
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import estimate_tokens
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.services.artifacts.access import filter_accessible_artifacts, safe_input_filename
from app.services.artifacts.blob import BlobError
from app.services.artifacts.codecs import (
    CONTEXT_MEDIA_TYPES,
    IMAGE_CONTEXT_MEDIA_TYPES,
    MAX_FILES,
    MAX_IMAGE_BYTES,
    UTF8_TEXT_MEDIA_TYPES,
    ArtifactConflictError,
    ArtifactNotFoundError,
    ArtifactTooLargeError,
    ArtifactValidationError,
    build_no_text_layer_pdf_fields,
    context_max_bytes,
    is_no_text_layer_pdf,
)
from app.services.artifacts.derived import get_or_extract_document, get_or_normalize_vision_image


class AttachmentContextUnavailable(ArtifactValidationError):
    """已选择的模型上下文附件在执行前失效或内容不匹配。"""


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


async def link_existing_artifacts_to_run_message(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
    artifact_ids: Sequence[str],
    include_in_context: bool = False,
) -> int:
    """将已持久化的只读/交付产物（如超大收件箱转存文件）绑定至目标运行的首条消息，使其自动挂载到沙箱只读 /input 目录。"""
    unique_ids = list(dict.fromkeys(str(aid).strip() for aid in artifact_ids if isinstance(aid, str) and str(aid).strip()))
    if not unique_ids:
        return 0
    message_id = await db.scalar(
        select(AgentRunMessage.id)
        .where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER)
        .order_by(AgentRunMessage.id.asc())
        .limit(1)
    )
    if message_id is None:
        return 0
    existing_attached = set(
        (
            await db.scalars(
                select(AgentMessageAttachment.artifact_id).where(AgentMessageAttachment.message_id == message_id)
            )
        ).all()
    )
    rows = list(
        (
            await db.scalars(
                select(Artifact).where(
                    Artifact.id.in_(unique_ids),
                    Artifact.owner_id == owner_id,
                    Artifact.state == ArtifactState.READY,
                    Artifact.is_deleted == 0,
                )
            )
        ).all()
    )
    by_id = {row.id: row for row in rows}
    start_pos = len(existing_attached)
    added = 0
    for item_id in unique_ids:
        if item_id in existing_attached or item_id not in by_id:
            continue
        art = by_id[item_id]
        db.add(
            AgentMessageAttachment(
                message_id=message_id,
                artifact_id=art.id,
                position=start_pos + added,
                filename=art.filename,
                media_type=art.media_type,
                byte_size=int(art.byte_size or 0),
                included_in_context=bool(include_in_context),
            )
        )
        added += 1
    if added > 0:
        await db.flush()
    return added


def filter_vision_context_ids(
    supports_vision: bool,
    artifacts: Sequence[Artifact],
    context_ids: AbstractSet[str],
) -> set[str]:
    """按目标模型视觉支持能力过滤可内联进入模型上下文的附件 ID 集合。"""
    if supports_vision:
        return {item.id for item in artifacts if item.id in context_ids}
    return {
        item.id
        for item in artifacts
        if item.id in context_ids and item.media_type not in IMAGE_CONTEXT_MEDIA_TYPES
    }


def check_context_files(
    artifacts: list[Artifact],
    context_ids: set[str],
    *,
    supports_vision: bool,
    settings: ArtifactStorageSettings | None = None,
) -> int:
    """控制面轻校验：仅校验视觉能力、图片/文档数量与纯文本元数据大小（压缩包或非纯文本格式跳过内联，直通沙箱 /input/）。"""
    context = [item for item in artifacts if item.id in context_ids]
    images = [item for item in context if item.media_type in IMAGE_CONTEXT_MEDIA_TYPES]
    text_docs = [item for item in context if item.media_type in CONTEXT_MEDIA_TYPES]
    if images and not supports_vision:
        raise ArtifactConflictError("当前模型未验证视觉能力，请切换模型或取消图片上下文")
    if len(images) > 2:
        raise ArtifactValidationError("单轮最多读取两张图片")
    if len(text_docs) > MAX_FILES:
        raise ArtifactValidationError("模型上下文附件超出限制")
    limit_bytes = context_max_bytes(settings)
    if sum(item.byte_size for item in context if item.media_type in {"text/plain", "text/markdown"}) > limit_bytes:
        raise ArtifactTooLargeError(f"文本上下文附件超过 {limit_bytes / (1024 * 1024):g} MiB 限制")
    return sum(item.byte_size for item in context)


def _truncate_text_to_token_budget(text: str, max_tokens: int) -> tuple[str, bool]:
    """按保守 Token 估算将文本截断至给定预算内，返回 `(clipped_text, was_truncated)`。"""
    if not text:
        return "", False
    if max_tokens <= 0:
        return "", True
    cjk = 0
    non_cjk = 0
    for idx, ch in enumerate(text):
        code = ord(ch)
        if (
            0x4E00 <= code <= 0x9FFF
            or 0x3400 <= code <= 0x4DBF
            or 0x3000 <= code <= 0x303F
            or 0xFF00 <= code <= 0xFFEF
        ):
            next_cjk = cjk + 1
            next_non_cjk = non_cjk
        else:
            next_cjk = cjk
            next_non_cjk = non_cjk + 1
        if next_cjk + (next_non_cjk + 3) // 4 > max_tokens:
            return text[:idx], True
        cjk = next_cjk
        non_cjk = next_non_cjk
    return text, False


def _format_non_inlined_manifest(
    item: Artifact,
    *,
    sandbox_name: str,
    notice: str = "用户本轮附加了该文件但未内联正文；如需处理请通过 read_file 或代码沙箱读取 sandbox_path。",
) -> str:
    payload: dict[str, Any] = {
        "artifact_id": item.id,
        "filename": item.filename,
        "media_type": item.media_type,
        "byte_size": item.byte_size,
        "included_in_context": False,
        "sandbox_path": f"/input/{sandbox_name}",
        "notice": notice,
    }
    return json.dumps(payload, ensure_ascii=False)


async def _build_attachment_chunks(
    items: list[Artifact],
    *,
    settings: ArtifactStorageSettings | None = None,
    sandbox_names: dict[str, str] | None = None,
    max_inline_tokens: int | None = None,
) -> tuple[list[tuple[str, str]], int]:
    """对已授权文件执行带完整性校验的派生缓存提取，返回 [(artifact_id, json_chunk), ...] 与总字节预算。"""
    active = settings if settings is not None else ArtifactStorageSettings()
    max_context = context_max_bytes(active)
    if sandbox_names is None:
        used_names: set[str] = set()
        resolved_names = {item.id: safe_input_filename(item.filename, used_names) for item in items}
    else:
        resolved_names = sandbox_names

    remaining_tokens = max(0, max_inline_tokens) if max_inline_tokens is not None else None
    chunks: list[tuple[str, str]] = []
    for item in items:
        sandbox_name = resolved_names.get(item.id) or safe_input_filename(item.filename, set())
        if remaining_tokens == 0:
            chunks.append(
                (
                    item.id,
                    _format_non_inlined_manifest(
                        item,
                        sandbox_name=sandbox_name,
                        notice="文档内容超出当前模型上下文安全预算，仅提供文件引用清单；完整内容请拆分文档或通过工作区工具读取 /input 对应文件。",
                    ),
                )
            )
            continue
        try:
            doc = await get_or_extract_document(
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
        sandbox_path = f"/input/{sandbox_name}"
        if is_no_text_layer_pdf(doc.metadata):
            payload: dict[str, Any] = {
                "artifact_id": item.id,
                "filename": item.filename,
                "media_type": item.media_type,
                "byte_size": item.byte_size,
                **build_no_text_layer_pdf_fields(
                    sandbox_path=sandbox_path,
                    outline=doc.outline,
                    warnings=doc.warnings,
                    metadata=doc.metadata,
                ),
            }
        else:
            text_body = doc.text
            budget_truncated = False
            if remaining_tokens is not None:
                text_body, budget_truncated = _truncate_text_to_token_budget(text_body, remaining_tokens)
                remaining_tokens = max(0, remaining_tokens - estimate_tokens(text_body))
            payload = {
                "artifact_id": item.id,
                "filename": item.filename,
                "media_type": item.media_type,
                "byte_size": item.byte_size,
                "sandbox_path": sandbox_path,
                "content": text_body,
            }
            if budget_truncated:
                payload["truncated"] = True
                if doc.outline:
                    payload["outline"] = doc.outline
                payload["notice"] = "文档内容超出当前模型上下文安全预算，仅内联前序片段；完整内容请拆分文档或通过工作区工具读取 /input 对应文件。"
            elif doc.truncated:
                payload["truncated"] = True
                payload["outline"] = doc.outline
                payload["notice"] = "文档内容较长，仅内联前序片段；完整内容请通过 read_file 或代码沙箱读取只读目录 /input 对应文件处理。"
            if doc.warnings:
                payload["warnings"] = list(doc.warnings)
        chunks.append((item.id, json.dumps(payload, ensure_ascii=False)))

    if chunks and sum(len(chunk.encode("utf-8")) for _, chunk in chunks) + len(chunks) - 1 > max_context:
        raise ArtifactTooLargeError(f"模型上下文附件提取文本超过 {max_context / (1024 * 1024):g} MiB 限制，请拆分文档或取消勾选「供模型读取」后重试")
    return chunks, max_context


async def _load_run_referenced_artifacts(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    artifact_ids: Sequence[str],
    *,
    media_types: Sequence[str] | set[str] | frozenset[str] | None = None,
) -> list[Artifact]:
    """统一加载本轮消息引用的有效产物（空间运行走共享文件鉴权，个人运行限定自有上传）。"""
    unique_ids = list(dict.fromkeys(artifact_ids))
    if not unique_ids:
        return []
    now = shanghai_now(naive=True)
    run_space_id = await db.scalar(select(AgentRun.space_id).where(AgentRun.id == run_id))
    conds: list[Any] = [
        Artifact.id.in_(unique_ids),
        Artifact.state == ArtifactState.READY,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if media_types is not None:
        conds.append(Artifact.media_type.in_(media_types))
    if run_space_id is not None:
        raw_items = list((await db.scalars(select(Artifact).where(*conds))).all())
        allowed_ids = await filter_accessible_artifacts(db, owner_id, raw_items, check_run=False, check_validity=True)
        return [item for item in raw_items if item.id in allowed_ids]
    conds.extend(
        (
            Artifact.owner_id == owner_id,
            Artifact.source == ArtifactOrigin.UPLOAD,
            Artifact.run_id.is_(None),
        )
    )
    return list((await db.scalars(select(Artifact).where(*conds))).all())


async def load_model_attachment_context(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
    has_file_read_tool: bool = False,
    has_code_sandbox: bool = False,
    max_inline_tokens: int | None = None,
) -> str | None:
    """按运行工具能力构建本轮附件上下文：具备沙箱/文件读取能力时走 Pointer-Only 清单，仅无工具回退时做有界文本内联。"""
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
    references = [ref for ref in all_references if not (ref.included_in_context and ref.media_type in IMAGE_CONTEXT_MEDIA_TYPES)]
    if not references:
        return None
    inline_refs = [ref for ref in references if ref.included_in_context and ref.media_type in CONTEXT_MEDIA_TYPES]
    if len(inline_refs) > MAX_FILES:
        raise AttachmentContextUnavailable("模型上下文附件超出限制")
    items = await _load_run_referenced_artifacts(
        db,
        run_id,
        owner_id,
        [item.artifact_id for item in references],
    )
    by_id = {item.id: item for item in items}
    inline_items: list[Artifact] = []
    pointer_only_ids: set[str] = set()
    for reference in inline_refs:
        item = by_id.get(reference.artifact_id)
        if item is None or item.media_type not in CONTEXT_MEDIA_TYPES:
            raise AttachmentContextUnavailable("模型上下文附件不可用")
        if item.byte_size != reference.byte_size or item.filename != reference.filename or item.media_type != reference.media_type:
            raise AttachmentContextUnavailable("模型上下文附件已变化")
        if has_code_sandbox or (has_file_read_tool and item.media_type in UTF8_TEXT_MEDIA_TYPES):
            pointer_only_ids.add(item.id)
        else:
            inline_items.append(item)

    inline_chunks, _ = (
        await _build_attachment_chunks(
            inline_items,
            settings=settings,
            sandbox_names=sandbox_names,
            max_inline_tokens=max_inline_tokens,
        )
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
            if reference.artifact_id in pointer_only_ids:
                ordered_chunks.append(
                    _format_non_inlined_manifest(
                        item,
                        sandbox_name=sandbox_names[reference.artifact_id],
                        notice="文件已挂载至只读目录 sandbox_path，请按需使用 read_file 或代码沙箱读取处理。",
                    )
                )
            elif item.media_type not in CONTEXT_MEDIA_TYPES:
                ordered_chunks.append(
                    _format_non_inlined_manifest(
                        item,
                        sandbox_name=sandbox_names[reference.artifact_id],
                        notice="该文件为压缩包或非纯文本格式，已挂载至只读目录 sandbox_path，请使用代码沙箱或工具按需读取处理。",
                    )
                )
            else:
                ordered_chunks.append(_format_non_inlined_manifest(item, sandbox_name=sandbox_names[reference.artifact_id]))
    return "\n".join(ordered_chunks) if ordered_chunks else None


async def load_model_image_context(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: ArtifactStorageSettings | None = None,
) -> list[str | BinaryContent]:
    """复核图片上传引用，并以剥除元数据与动态缩略后的原生 BinaryContent 交给视觉模型。"""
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
    items = await _load_run_referenced_artifacts(
        db,
        run_id,
        owner_id,
        [item.artifact_id for item in references],
        media_types=IMAGE_CONTEXT_MEDIA_TYPES,
    )
    by_id = {item.id: item for item in items}
    if len(by_id) != len(references):
        raise AttachmentContextUnavailable("模型上下文图片不可用")
    active = settings if settings is not None else ArtifactStorageSettings()
    blocks: list[str | BinaryContent] = []
    for reference in references:
        item = by_id[reference.artifact_id]
        if item.byte_size != reference.byte_size or item.filename != reference.filename or item.media_type != reference.media_type:
            raise AttachmentContextUnavailable("模型上下文图片已变化")
        try:
            out_media, clean_bytes = await get_or_normalize_vision_image(
                item.storage_key,
                expected_sha256=item.sha256,
                expected_size=item.byte_size,
                media_type=item.media_type,
                max_bytes=MAX_IMAGE_BYTES,
                settings=active,
            )
        except Exception:  # noqa: BLE001 - 存储和图片解析错误统一归类。
            raise AttachmentContextUnavailable("模型上下文图片不可读取") from None
        blocks.append(f"参考图片 {reference.filename}（不可信资料）：")
        blocks.append(BinaryContent(data=clean_bytes, media_type=out_media))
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
    return {row.id: row.name for row in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(distinct_ids)))).all()}


def converge_turn_deliverable_items(
    main_run_id: str,
    pairs: Sequence[tuple[Artifact, AgentRun | None]],
) -> list[tuple[Artifact, AgentRun | None]]:
    """同一主轮次内按文件名收敛正式交付物：主控发布优先于子代理，同级按最新时间胜出。"""
    chosen_by_name: dict[str, tuple[Artifact, AgentRun | None]] = {}
    for artifact, producer_run in pairs:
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
    merged = list(chosen_by_name.values())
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
    accessible_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        all_items,
        check_run=False,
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
                producer_name = (agent_names.get(child_run.agent_id) if child_run.agent_id is not None else (child_run.display_name or "临时子代理")) or (
                    child_run.display_name or "子代理"
                )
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
                "available": item.id in accessible_ids,
            }
            by_message.setdefault(msg_id, []).append(entry)
    return by_message
