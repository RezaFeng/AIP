# -*- coding: utf-8 -*-
"""模型附件上下文投影、原生多模态图片块、消息附件/产物批量加载与父子运行产物聚合。"""

from __future__ import annotations
from collections.abc import Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass
import json
from typing import Any
from boto3.exceptions import Boto3Error
from botocore.exceptions import BotoCoreError, ClientError
from pydantic_ai.messages import BinaryContent
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.context_budget import estimate_tokens
from app.core.enums.artifact import ArtifactOrigin as _O, ArtifactState as _S, ArtifactVisibility as _V
from app.core.enums.common import MessageRole
from app.core.settings import ArtifactStorageSettings as _Cfg
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.services.artifacts.access import filter_accessible_artifacts, ready_artifact_conds, safe_input_filename
from app.services.artifacts.blob import BlobError
import app.services.artifacts.codecs as _cd
from app.services.artifacts.codecs import IMAGE_CONTEXT_MEDIA_TYPES as IMAGE_CONTEXT_MEDIA_TYPES
from app.services.artifacts.derived import get_or_extract_document, get_or_normalize_vision_image

_A, _R, _M, _MA = Artifact, AgentRun, AgentRunMessage, AgentMessageAttachment


class AttachmentContextUnavailable(_cd.ArtifactValidationError): ...


@dataclass(frozen=True, slots=True)
class AggregatedRunArtifact:
    artifact: Artifact
    context_artifact_ids: list[str]
    producer_name: str | None
    producer_thread_id: str | None
    available: bool


def _req(cond: bool, msg: str, err: type[Exception] = _cd.ArtifactValidationError) -> None:
    if not cond:
        raise err(msg)


async def uploaded_artifacts(db: AsyncSession, owner_id: int, artifact_ids: list[str]) -> list[Artifact]:
    _req(len(set(artifact_ids)) == len(artifact_ids), "附件 ID 不能重复")
    if not artifact_ids:
        return []
    conds = (_A.id.in_(artifact_ids), _A.owner_id == owner_id, _A.source == _O.UPLOAD, _A.run_id.is_(None), *ready_artifact_conds())
    by_id = {i.id: i for i in (await db.scalars(select(_A).where(*conds))).all()}
    _req(len(by_id) == len(artifact_ids), "附件不存在或已失效", _cd.ArtifactNotFoundError)
    return [by_id[i] for i in artifact_ids]


async def save_run_attachments(db: AsyncSession, run_id: str, artifacts: list[Artifact], context_ids: set[str]) -> None:
    msg_row = (await db.execute(select(_M.id, _M.tenant_id).where(_M.run_id == run_id, _M.role == MessageRole.USER).limit(1))).first()
    if msg_row is None:
        return
    msg_id, msg_tid = int(msg_row[0]), int(msg_row[1])

    def _row(pos: int, i: Artifact) -> AgentMessageAttachment:
        d = dict(tenant_id=msg_tid, message_id=msg_id, artifact_id=i.id, position=pos, filename=i.filename, media_type=i.media_type)
        return _MA(**d, byte_size=i.byte_size, included_in_context=i.id in context_ids)

    rows = [_row(pos, i) for pos, i in enumerate(artifacts)]
    db.add_all(rows)


def filter_vision_context_ids(supports_vision: bool, artifacts: Sequence[Artifact], context_ids: AbstractSet[str]) -> set[str]:
    return {i.id for i in artifacts if i.id in context_ids and (supports_vision or i.media_type not in IMAGE_CONTEXT_MEDIA_TYPES)}


def check_context_files(artifacts: list[Artifact], context_ids: set[str], *, supports_vision: bool, settings: _Cfg | None = None) -> int:
    ctx = [i for i in artifacts if i.id in context_ids]
    imgs = [i for i in ctx if i.media_type in IMAGE_CONTEXT_MEDIA_TYPES]
    _req(not imgs or supports_vision, "当前模型未验证视觉能力，请切换模型或取消图片上下文", _cd.ArtifactConflictError)
    _req(len(imgs) <= 2, "单轮最多读取两张图片")
    _req(sum(1 for i in ctx if i.media_type in _cd.CONTEXT_MEDIA_TYPES) <= _cd.MAX_FILES, "模型上下文附件超出限制")
    limit = _cd.context_max_bytes(settings)
    txt_bytes = sum(i.byte_size for i in ctx if i.media_type in {"text/plain", "text/markdown"})
    _req(txt_bytes <= limit, f"文本上下文附件超过 {limit / (1024 * 1024):g} MiB 限制", _cd.ArtifactTooLargeError)
    return sum(i.byte_size for i in ctx)


def _truncate_text_to_token_budget(text: str, max_tokens: int) -> tuple[str, bool]:
    if not text or max_tokens <= 0 or estimate_tokens(text) <= max_tokens:
        return ("", bool(text)) if (not text or max_tokens <= 0) else (text, False)
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        lo, hi = (mid, hi) if estimate_tokens(text[:mid]) <= max_tokens else (lo, mid - 1)
    return text[:lo], True


def _art_base(item: Artifact, s_name: str) -> dict[str, Any]:
    return {"artifact_id": item.id, "filename": item.filename, "media_type": item.media_type, "byte_size": item.byte_size, "sandbox_path": f"/input/{s_name}"}


def _same_meta(item: Artifact, ref: AgentMessageAttachment) -> bool:
    return (item.byte_size, item.filename, item.media_type) == (ref.byte_size, ref.filename, ref.media_type)


def _manifest(item: Artifact, *, sandbox_name: str, notice: str) -> str:
    return json.dumps({**_art_base(item, sandbox_name), "included_in_context": False, "notice": notice}, ensure_ascii=False)


async def _build_attachment_chunks(
    items: list[Artifact], *, settings: _Cfg | None = None, sandbox_names: dict[str, str] | None = None, max_inline_tokens: int | None = None
) -> tuple[list[tuple[str, str]], int]:
    active = settings if settings is not None else _Cfg()
    max_ctx, used = _cd.context_max_bytes(active), set()
    names = {i.id: safe_input_filename(i.filename, used) for i in items} if sandbox_names is None else sandbox_names
    rem, chunks = (max(0, max_inline_tokens) if max_inline_tokens is not None else None), []
    for item in items:
        s_name = names.get(item.id) or safe_input_filename(item.filename, set())
        if rem == 0:
            n = "文档内容超出当前模型上下文安全预算，仅提供文件引用清单；完整内容请拆分文档或通过工作区工具读取 /input 对应文件。"
            chunks.append((item.id, _manifest(item, sandbox_name=s_name, notice=n)))
            continue
        try:
            doc = await get_or_extract_document(
                item.storage_key, expected_sha256=item.sha256, expected_size=item.byte_size, media_type=item.media_type, max_bytes=max_ctx, settings=active
            )
        except (_cd.ArtifactTooLargeError, AttachmentContextUnavailable):
            raise
        except _cd.ArtifactValidationError as exc:
            raise AttachmentContextUnavailable(str(exc)) from None
        except (BlobError, OSError, UnicodeError, ValueError, Boto3Error, BotoCoreError, ClientError):
            raise AttachmentContextUnavailable(f"附件「{item.filename}」读取失败，请重新上传后重试") from None
        except Exception:  # noqa: BLE001
            raise AttachmentContextUnavailable(f"附件「{item.filename}」格式损坏或无法解析") from None
        base = _art_base(item, s_name)
        if _cd.is_no_text_layer_pdf(doc.metadata):
            payload = {
                **base,
                **_cd.build_no_text_layer_pdf_fields(sandbox_path=base["sandbox_path"], outline=doc.outline, warnings=doc.warnings, metadata=doc.metadata),
            }
        else:
            body, b_trunc = _truncate_text_to_token_budget(doc.text, rem) if rem is not None else (doc.text, False)
            rem = max(0, rem - estimate_tokens(body)) if rem is not None else None
            t_notice = (
                "文档内容超出当前模型上下文安全预算，仅内联前序片段；完整内容请拆分文档或通过工作区工具读取 /input 对应文件。"
                if b_trunc
                else "文档内容较长，仅内联前序片段；完整内容请通过 read_file 或代码沙箱读取只读目录 /input 对应文件处理。"
            )
            t_extra = {"truncated": True, "notice": t_notice, **({"outline": doc.outline} if doc.outline else {})} if (b_trunc or doc.truncated) else {}
            payload = {**base, "content": body, **t_extra, **({"warnings": list(doc.warnings)} if doc.warnings else {})}
        chunks.append((item.id, json.dumps(payload, ensure_ascii=False)))
    _req(
        not chunks or sum(len(c.encode("utf-8")) for _, c in chunks) + len(chunks) - 1 <= max_ctx,
        f"模型上下文附件提取文本超过 {max_ctx / (1024 * 1024):g} MiB 限制，请拆分文档或取消勾选「供模型读取」后重试",
        _cd.ArtifactTooLargeError,
    )
    return chunks, max_ctx


async def _load_run_user_attachments(db: AsyncSession, run_id: str, owner_id: int, *extra: Any) -> list[AgentMessageAttachment]:
    stmt = select(_MA).join(_M, _M.id == _MA.message_id).where(_M.run_id == run_id, _M.owner_id == owner_id, _M.role == MessageRole.USER, *extra)
    return list((await db.scalars(stmt.order_by(_MA.position))).all())


def merge_annotated_artifacts(
    uploaded: Sequence[Artifact],
    explicit_context_ids: AbstractSet[str],
    annotated: Sequence[Artifact],
    *,
    settings: _Cfg | None = None,
) -> tuple[list[Artifact], set[str]]:
    """合并显式上传附件与批注引用的文件（去重），并在配额内为非图片文本型批注文件开启上下文内联。"""
    merged: list[Artifact] = []
    seen: set[str] = set()
    for art in (*uploaded, *annotated):
        if art.id not in seen:
            seen.add(art.id)
            merged.append(art)
    ctx_ids = set(explicit_context_ids)
    limit = _cd.context_max_bytes(settings)
    inline_count = sum(1 for a in merged if a.id in ctx_ids and a.media_type in _cd.CONTEXT_MEDIA_TYPES)
    txt_bytes = sum(a.byte_size for a in merged if a.id in ctx_ids and a.media_type in {"text/plain", "text/markdown"})
    for art in annotated:
        if art.id in ctx_ids or art.media_type not in _cd.CONTEXT_MEDIA_TYPES or art.media_type in IMAGE_CONTEXT_MEDIA_TYPES:
            continue
        if inline_count >= _cd.MAX_FILES:
            continue
        extra_txt = art.byte_size if art.media_type in {"text/plain", "text/markdown"} else 0
        if txt_bytes + extra_txt > limit:
            continue
        ctx_ids.add(art.id)
        inline_count += 1
        txt_bytes += extra_txt
    return merged, ctx_ids


async def load_run_attachment_sandbox_names(db: AsyncSession, run_id: str, owner_id: int) -> dict[str, str]:
    """返回本轮运行绑定附件在 /input/ 目录下的确定性安全文件名映射。"""
    if not (all_refs := await _load_run_user_attachments(db, run_id, owner_id)):
        return {}
    used: set[str] = set()
    return {r.artifact_id: safe_input_filename(r.filename, used) for r in all_refs}


async def _load_run_referenced_artifacts(
    db: AsyncSession, run_id: str, owner_id: int, artifact_ids: Sequence[str], *, media_types: AbstractSet[str] | None = None
) -> list[Artifact]:
    if not (ids := list(dict.fromkeys(artifact_ids))):
        return []
    conds: list[Any] = [_A.id.in_(ids), *ready_artifact_conds(), *([_A.media_type.in_(media_types)] if media_types is not None else ())]
    raw = list((await db.scalars(select(_A).where(*conds))).all())
    allowed = await filter_accessible_artifacts(db, owner_id, raw, check_run=False, check_validity=True)
    return [i for i in raw if i.id in allowed]


async def load_model_attachment_context(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    *,
    settings: _Cfg | None = None,
    has_file_read_tool: bool = False,
    has_code_sandbox: bool = False,
    max_inline_tokens: int | None = None,
) -> str | None:
    if not (all_refs := await _load_run_user_attachments(db, run_id, owner_id)):
        return None
    used: set[str] = set()
    s_names = {r.artifact_id: safe_input_filename(r.filename, used) for r in all_refs}
    if not (refs := [r for r in all_refs if not (r.included_in_context and r.media_type in IMAGE_CONTEXT_MEDIA_TYPES)]):
        return None
    inline_refs = [r for r in refs if r.included_in_context and r.media_type in _cd.CONTEXT_MEDIA_TYPES]
    _req(len(inline_refs) <= _cd.MAX_FILES, "模型上下文附件超出限制", AttachmentContextUnavailable)
    by_id = {i.id: i for i in await _load_run_referenced_artifacts(db, run_id, owner_id, [r.artifact_id for r in refs])}
    inline_items, ptr_only = [], set()
    for ref in inline_refs:
        item = by_id.get(ref.artifact_id)
        _req(item is not None and item.media_type in _cd.CONTEXT_MEDIA_TYPES, "模型上下文附件不可用", AttachmentContextUnavailable)
        assert item is not None
        _req(_same_meta(item, ref), "模型上下文附件已变化", AttachmentContextUnavailable)
        ptr_only.add(item.id) if (has_code_sandbox or (has_file_read_tool and item.media_type in _cd.UTF8_TEXT_MEDIA_TYPES)) else inline_items.append(item)
    inline_map = dict(
        (await _build_attachment_chunks(inline_items, settings=settings, sandbox_names=s_names, max_inline_tokens=max_inline_tokens))[0] if inline_items else ()
    )

    def _n(aid: str, mt: str) -> str:
        if aid in ptr_only:
            return "文件已挂载至只读目录 sandbox_path，请按需使用 read_file 或代码沙箱读取处理。"
        return (
            "该文件为压缩包或非纯文本格式，已挂载至只读目录 sandbox_path，请使用代码沙箱或工具按需读取处理。"
            if mt not in _cd.CONTEXT_MEDIA_TYPES
            else "用户本轮附加了该文件但未内联正文；如需处理请通过 read_file 或代码沙箱读取 sandbox_path。"
        )

    ordered: list[str] = []
    for r in refs:
        if r.artifact_id in inline_map:
            ordered.append(inline_map[r.artifact_id])
        elif (art := by_id.get(r.artifact_id)) is not None:
            ordered.append(_manifest(art, sandbox_name=s_names[r.artifact_id], notice=_n(r.artifact_id, art.media_type)))
    return "\n".join(ordered) if ordered else None


async def load_model_image_context(db: AsyncSession, run_id: str, owner_id: int, *, settings: _Cfg | None = None) -> list[str | BinaryContent]:
    refs = await _load_run_user_attachments(db, run_id, owner_id, _MA.included_in_context.is_(True), _MA.media_type.in_(IMAGE_CONTEXT_MEDIA_TYPES))
    if not refs:
        return []
    _req(len(refs) <= 2, "单轮最多读取两张图片", AttachmentContextUnavailable)
    by_id = {i.id: i for i in await _load_run_referenced_artifacts(db, run_id, owner_id, [r.artifact_id for r in refs], media_types=IMAGE_CONTEXT_MEDIA_TYPES)}
    _req(len(by_id) == len(refs), "模型上下文图片不可用", AttachmentContextUnavailable)
    active, blocks = settings if settings is not None else _Cfg(), []
    for ref in refs:
        item = by_id[ref.artifact_id]
        _req(_same_meta(item, ref), "模型上下文图片已变化", AttachmentContextUnavailable)
        try:
            kw: dict[str, Any] = dict(
                expected_sha256=item.sha256, expected_size=item.byte_size, media_type=item.media_type, max_bytes=_cd.MAX_IMAGE_BYTES, settings=active
            )
            mt, clean = await get_or_normalize_vision_image(item.storage_key, **kw)
        except Exception:  # noqa: BLE001
            raise AttachmentContextUnavailable("模型上下文图片不可读取") from None
        blocks.extend((f"参考图片 {ref.filename}（不可信资料）：", BinaryContent(data=clean, media_type=mt)))
    return blocks


async def load_run_context_artifact_ids(db: AsyncSession, owner_id: int, run_ids: list[str]) -> dict[str, list[str]]:
    if not run_ids:
        return {}
    cond = (_M.run_id.in_(run_ids), _M.owner_id == owner_id, _M.role == MessageRole.USER, _MA.included_in_context.is_(True))
    stmt = select(_M.run_id, _MA.artifact_id).join(_MA, _MA.message_id == _M.id).where(*cond).order_by(_M.id, _MA.position)
    by_run: dict[str, list[str]] = {}
    for rid, aid in (await db.execute(stmt)).all():
        by_run.setdefault(rid, []).append(aid)
    return by_run


async def load_message_attachments(db: AsyncSession, owner_id: int, message_ids: list[int]) -> dict[int, list[dict[str, Any]]]:
    if not message_ids or not (refs := (await db.scalars(select(_MA).where(_MA.message_id.in_(message_ids)).order_by(_MA.message_id, _MA.position))).all()):
        return {}
    aq = select(_A.id).where(_A.id.in_([r.artifact_id for r in refs]), _A.owner_id == owner_id, *ready_artifact_conds())
    avail = set((await db.scalars(aq)).all())
    by_msg: dict[int, list[dict[str, Any]]] = {}
    for r in refs:
        d = {"artifact_id": r.artifact_id, "filename": r.filename, "media_type": r.media_type}
        d.update(byte_size=r.byte_size, included_in_context=r.included_in_context, available=r.artifact_id in avail)
        by_msg.setdefault(r.message_id, []).append(d)
    return by_msg


async def resolve_agent_names(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, str]:
    ids = sorted({int(a) for a in agent_ids if a is not None})
    return {r.id: r.name for r in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(ids)))).all()} if ids else {}


def format_child_producer(child_run: AgentRun | None, agent_names: Mapping[int, str]) -> tuple[str | None, str | None]:
    if child_run is None:
        return None, None
    fb = child_run.display_name or "子代理"
    return ((agent_names.get(child_run.agent_id) if child_run.agent_id is not None else (child_run.display_name or "临时子代理")) or fb), child_run.thread_id


def converge_turn_deliverable_items(main_run_id: str, pairs: Sequence[tuple[Artifact, AgentRun | None]]) -> list[tuple[Artifact, AgentRun | None]]:
    chosen: dict[str, tuple[Artifact, AgentRun | None]] = {}
    for art, pr in pairs:
        rank = (int(art.run_id == main_run_id), art.create_time, art.id)
        if (prev := chosen.get(art.filename)) is None or rank >= (int(prev[0].run_id == main_run_id), prev[0].create_time, prev[0].id):
            chosen[art.filename] = (art, pr)
    return sorted(chosen.values(), key=lambda p: (p[0].create_time, p[0].id))


async def aggregate_runs_artifacts(
    db: AsyncSession,
    *,
    run_ids: Sequence[str],
    artifact_owner_id: int,
    viewer_id: int,
    include_children: bool = False,
    ready_only: bool = True,
    deliverable_only_for_main: bool = False,
    preloaded_children: Sequence[AgentRun] | None = None,
) -> dict[str, list[AggregatedRunArtifact]]:
    if not run_ids:
        return {}
    now = shanghai_now(naive=True)
    m_conds = [_A.run_id.in_(run_ids), _A.owner_id == artifact_owner_id, _A.source == _O.GENERATED]
    m_conds += [
        *(ready_artifact_conds(now) if ready_only else (_A.state != _S.PENDING,)),
        *([_A.visibility == _V.DELIVERABLE] if deliverable_only_for_main else ()),
    ]
    main_items = list((await db.scalars(select(_A).where(*m_conds).order_by(_A.create_time, _A.id))).all())
    child_runs, child_items = {}, []
    if include_children:
        run_id_set = set(run_ids)
        if preloaded_children is not None:
            child_runs = {c.id: c for c in preloaded_children if c.owner_id == artifact_owner_id and c.is_deleted == 0 and c.parent_run_id in run_id_set}
        else:
            c_q = select(_R).where(_R.parent_run_id.in_(run_ids), _R.owner_id == artifact_owner_id, _R.is_deleted == 0).order_by(_R.create_time, _R.id)
            child_runs = {c.id: c for c in (await db.scalars(c_q)).all()}
        if child_runs:
            cc = (_A.run_id.in_(child_runs), _A.owner_id == artifact_owner_id, _A.source == _O.GENERATED)
            cc = (*cc, _A.visibility == _V.DELIVERABLE, *ready_artifact_conds(now))
            child_items = list((await db.scalars(select(_A).where(*cc).order_by(_A.create_time, _A.id))).all())
    if not (all_items := [*main_items, *child_items]):
        return {}
    accessible = await filter_accessible_artifacts(db, viewer_id, all_items, check_run=False, check_validity=not ready_only)
    pairs_by_main: dict[str, list[tuple[Artifact, AgentRun | None]]] = {}
    for item in main_items:
        pairs_by_main.setdefault(item.run_id, []).append((item, None)) if item.run_id and (not ready_only or item.id in accessible) else None
    for item in child_items:
        if item.run_id and (not ready_only or item.id in accessible) and (cr := child_runs.get(item.run_id)) and cr.parent_run_id:
            pairs_by_main.setdefault(cr.parent_run_id, []).append((item, cr))
    pairs_by_main = {rid: converge_turn_deliverable_items(rid, ps) for rid, ps in pairs_by_main.items()} if include_children else pairs_by_main
    ctx_by_run = await load_run_context_artifact_ids(db, artifact_owner_id, sorted({a.run_id for ps in pairs_by_main.values() for a, _ in ps if a.run_id}))
    agent_names = await resolve_agent_names(db, [cr.agent_id for ps in pairs_by_main.values() for _, cr in ps if cr and cr.agent_id is not None])
    return {
        rid: [
            AggregatedRunArtifact(a, ctx_by_run.get(a.run_id, []) if a.run_id else [], *format_child_producer(cr, agent_names), a.id in accessible)
            for a, cr in pairs
        ]
        for rid, pairs in pairs_by_main.items()
    }


async def load_message_artifacts(
    db: AsyncSession,
    owner_id: int,
    assistant_messages: list[AgentRunMessage],
    *,
    include_turn_children: bool = False,
    preloaded_children: Sequence[AgentRun] | None = None,
) -> dict[int, list[dict[str, Any]]]:
    if not (msg_by_run := {m.run_id: m.id for m in assistant_messages if m.role == MessageRole.ASSISTANT}):
        return {}
    agg = await aggregate_runs_artifacts(
        db,
        run_ids=list(msg_by_run),
        artifact_owner_id=owner_id,
        viewer_id=owner_id,
        include_children=include_turn_children,
        ready_only=False,
        preloaded_children=preloaded_children,
    )

    def _row(e: AggregatedRunArtifact) -> dict[str, Any]:
        a = e.artifact
        d = {
            "artifact_id": a.id,
            "filename": a.filename,
            "media_type": a.media_type,
            "byte_size": a.byte_size,
            "visibility": a.visibility or _V.DELIVERABLE.value,
        }
        d.update(
            producer_run_id=a.run_id,
            producer_name=e.producer_name,
            producer_thread_id=e.producer_thread_id,
            context_artifact_ids=e.context_artifact_ids,
            available=e.available,
        )
        return d

    return {msg_by_run[rid]: [_row(e) for e in entries] for rid, entries in agg.items() if rid in msg_by_run}
