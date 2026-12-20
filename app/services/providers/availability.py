# -*- coding: utf-8 -*-
"""模型可用性校验、生效能力合成（SSOT）、被动自愈与多槽位默认模型解析。"""

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import Select, Table, or_, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelKind, ModelThinkingMode, ProviderKind
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.security import RequestActorContext
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.services.auth.grants import (
    GrantPrincipalContext, build_principal_tuples, principal_context_from_actor, resolve_principal_context,
)
from app.services.providers.dialects import native_capabilities_from_profile, resolve_native_model_profile

MODEL_AVAILABILITY_MESSAGES: dict[str, str] = {
    RunModelFailureReason.NOT_FOUND: (
        "当前推理通道未找到该模型或接口（404）。请管理员核对模型 ID、服务地址与部署状态，"
        "修复后在“模型与供应商”重新探测。重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.AUTHENTICATION: (
        "推理通道认证失败（401）。请管理员在“模型与供应商”热更新密钥或鉴权头配置，"
        "再重新探测；重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.ACCESS_DENIED: (
        "当前凭据无权调用该模型（403）。请管理员检查网关访问授权或自定义请求头，"
        "修复后重新探测；重建 Agent 或会话无法解决此问题。"
    ),
}


def native_capabilities(model: ModelCatalog | None, *, provider_kind: str = ProviderKind.OPENAI_CHAT) -> list[str]:
    if model is None:
        return []
    model_kind = getattr(model, "model_kind", None) or ModelKind.CHAT
    profile = resolve_native_model_profile(
        getattr(model, "external_id", "") or "",
        standard_model=getattr(model, "standard_model", None),
        provider_kind=provider_kind,
        model_kind=model_kind,
    )
    return native_capabilities_from_profile(profile, model_kind=model_kind)


def effective_capabilities(model: ModelCatalog | None, *, provider_kind: str = ProviderKind.OPENAI_CHAT) -> list[str]:
    """SSOT：原生 ModelProfile 能力叠加人工 capability_overrides。"""
    if model is None:
        return []
    caps: set[str] = set(native_capabilities(model, provider_kind=provider_kind))
    overrides = getattr(model, "capability_overrides", None)
    if isinstance(overrides, Mapping):
        for cap, enabled in overrides.items():
            if enabled is True:
                caps.add(str(cap))
            elif enabled is False:
                caps.discard(str(cap))
    ordered = [cap.value for cap in ModelCapability if cap.value in caps]
    return [*ordered, *sorted(cap for cap in caps if cap not in ordered)]


def model_availability_notice(model: ModelCatalog) -> str | None:
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure or "")


def current_tenant_id_or_zero() -> int:
    scope = get_tenant_scope()
    return scope.tenant_id if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None else 0


async def resolve_grant_principal_context(
    db: AsyncSession, *, tenant_id: int | None = None, actor_id: int | None = None,
    actor: RequestActorContext | None = None, principal_ctx: GrantPrincipalContext | None = None,
) -> tuple[int | None, GrantPrincipalContext | None]:
    """统一解析当前调用对应的租户 ID 与授权主体上下文。"""
    scope = get_tenant_scope()
    resolved_tid = (
        principal_ctx.tenant_id if principal_ctx is not None
        else actor.tenant_id if actor is not None
        else tenant_id if tenant_id is not None
        else (scope.tenant_id if scope.mode == TenantScopeMode.TENANT else None)
    )
    if principal_ctx is not None:
        return resolved_tid, principal_ctx
    if actor is not None:
        return resolved_tid, principal_context_from_actor(actor)
    if resolved_tid is not None and actor_id is not None:
        return resolved_tid, await resolve_principal_context(db, tenant_id=resolved_tid, user_id=actor_id)
    if resolved_tid is not None:
        return resolved_tid, GrantPrincipalContext(tenant_id=resolved_tid, user_id=0)
    return resolved_tid, None


async def load_effective_default_slot_map(db: AsyncSession, *, tenant_id: int | None = None) -> dict[str, int]:
    """按租户优先、平台全局（tenant_id=0）兜底返回生效的 {slot: model_id} 映射。"""
    tid = int(tenant_id) if tenant_id is not None else current_tenant_id_or_zero()
    candidates = (tid, 0) if tid != 0 else (0,)
    rows = (
        await db.execute(
            select(ModelDefaultSlotBinding.tenant_id, ModelDefaultSlotBinding.slot, ModelDefaultSlotBinding.model_id)
            .where(ModelDefaultSlotBinding.tenant_id.in_(candidates))
        )
    ).all()
    resolved: dict[str, tuple[int, int]] = {}
    for row_tid, slot_val, mid in rows:
        prev = resolved.get(slot_val)
        if prev is None or (int(row_tid) == tid and prev[0] != tid):
            resolved[slot_val] = (int(row_tid), int(mid))
    return {slot_val: mid for slot_val, (_t, mid) in resolved.items()}


async def resolve_default_slot_model_id(db: AsyncSession, slot: ModelDefaultSlot, *, tenant_id: int | None = None) -> int | None:
    return (await load_effective_default_slot_map(db, tenant_id=tenant_id)).get(slot.value)


async def load_default_slots_by_model(
    db: AsyncSession, model_ids: Sequence[int] | None = None, *, tenant_id: int | None = None,
) -> dict[int, list[ModelDefaultSlot]]:
    slot_map = await load_effective_default_slot_map(db, tenant_id=tenant_id)
    allowed_ids = {int(mid) for mid in model_ids if mid} if model_ids is not None else None
    if allowed_ids is not None and not allowed_ids:
        return {}
    grouped: dict[int, list[ModelDefaultSlot]] = {}
    for slot_val, mid in slot_map.items():
        if allowed_ids is not None and mid not in allowed_ids:
            continue
        try:
            grouped.setdefault(mid, []).append(ModelDefaultSlot(slot_val))
        except ValueError:
            continue
    return grouped


async def record_model_availability(
    db: AsyncSession, model: ModelCatalog | None, *, failure: str | None,
    available: bool = False, upstream_status_code: int | None = None, snapshot: tuple | None = None,
) -> None:
    """仅明确的 401/403/404 阻断选模；成功重测或运行期成功被动自愈解除。"""
    if model is None:
        return
    reason = {401: RunModelFailureReason.AUTHENTICATION, 403: RunModelFailureReason.ACCESS_DENIED, 404: RunModelFailureReason.NOT_FOUND}.get(
        upstream_status_code, failure
    )
    if (not available and reason not in MODEL_AVAILABILITY_MESSAGES) or (available and model.availability_failure is None and snapshot is None):
        return
    model_id, version = snapshot or (model.id, model.version)
    await db.execute(
        update(ModelCatalog)
        .where(ModelCatalog.id == model_id, ModelCatalog.version == version, ModelCatalog.is_deleted == 0)
        .values(availability_failure=None if available else reason, availability_checked_at=shanghai_now(naive=True))
        .execution_options(synchronize_session=False)
    )


def check_model_eligibility(
    model: ModelCatalog | None, provider: ProviderConnection | None, *,
    max_output_tokens: int | None = None, thinking_mode: str | None = ModelThinkingMode.AUTO, requires_tools: bool = False,
) -> tuple[SessionModelReason, str] | None:
    """SSOT：校验对话模型与推理通道是否满足文本/工具能力、输出上限与上下文窗口要求。"""
    del thinking_mode
    if model is None or model.is_deleted != 0 or model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
        return SessionModelReason.UNAVAILABLE, "会话模型或推理通道不可用，请选择其他模型"
    if getattr(model, "model_kind", ModelKind.CHAT) != ModelKind.CHAT:
        return SessionModelReason.CAPABILITY, "当前模型不是对话类模型，不能用于智能体会话"
    if notice := model_availability_notice(model):
        return SessionModelReason.UNAVAILABLE, notice
    caps = effective_capabilities(model, provider_kind=provider.kind or ProviderKind.OPENAI_CHAT)
    if ModelCapability.TEXT not in caps or (requires_tools and ModelCapability.TOOLS not in caps):
        return SessionModelReason.CAPABILITY, "模型未通过当前 Agent 所需的文本或工具调用能力验证"
    minimum_window = (max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    if model.context_window is not None and model.context_window < minimum_window:
        return SessionModelReason.CONTEXT, "模型上下文窗口无法容纳输出上限和最低输入空间"
    return None


async def list_eligible_text_models(
    db: AsyncSession, *, model_id: int | None = None, default_max_output_tokens: int | None = None,
) -> list[tuple[ModelCatalog, ProviderConnection]]:
    minimum_window = (default_max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    stmt = (
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(
            ModelCatalog.status == 1, ModelCatalog.is_deleted == 0, ModelCatalog.model_kind == ModelKind.CHAT,
            ModelCatalog.availability_failure.is_(None), ProviderConnection.status == 1, ProviderConnection.is_deleted == 0,
            ModelCatalog.context_window.is_(None) | (ModelCatalog.context_window >= minimum_window),
        )
        .order_by(ModelCatalog.id.asc())
    )
    if model_id is not None:
        stmt = stmt.where(ModelCatalog.id == model_id)
    rows = list((await db.execute(stmt)).all())
    if not rows:
        return []
    chat_default_id = await resolve_default_slot_model_id(db, ModelDefaultSlot.CHAT)
    eligible = [
        (m, p) for m, p in rows
        if ModelCapability.TEXT in effective_capabilities(m, provider_kind=p.kind or ProviderKind.OPENAI_CHAT)
    ]
    eligible.sort(key=lambda pair: (0 if pair[0].id == chat_default_id else 1, pair[0].id))
    return eligible


def _active_model_grant_conds(
    grant_table: Table, *, tenant_id: int | None, model_ids: Sequence[int] | None = None,
    principals: Sequence[tuple[str, str]] | None = None,
) -> list[Any]:
    now = shanghai_now(naive=True)
    conds: list[Any] = [
        grant_table.c.tenant_id.is_(None) if tenant_id is None else grant_table.c.tenant_id == int(tenant_id),
        grant_table.c.resource_type == ResourceType.MODEL.value,
        grant_table.c.is_deleted == 0,
        or_(grant_table.c.expires_at.is_(None), grant_table.c.expires_at > now),
    ]
    if model_ids is not None:
        conds.append(grant_table.c.resource_id.in_(list(model_ids)))
    if principals is not None:
        conds.append(tuple_(grant_table.c.grantee_type, grant_table.c.grantee_id).in_(list(principals)))
    return conds


def platform_granted_model_ids_subquery(tenant_id: int) -> Select[tuple[int]]:
    grant_table = Base.metadata.tables["yp_resource_grant"]
    principals = [(GranteeType.PLATFORM_ALL.value, "*"), (GranteeType.TENANT.value, str(int(tenant_id)))]
    return select(grant_table.c.resource_id).distinct().where(
        *_active_model_grant_conds(grant_table, tenant_id=None, principals=principals)
    )


async def load_platform_granted_model_ids(db: AsyncSession, tenant_id: int, model_ids: Sequence[int]) -> set[int]:
    unique_ids = [int(mid) for mid in dict.fromkeys(model_ids) if mid]
    grant_table = Base.metadata.tables.get("yp_resource_grant")
    if not unique_ids or grant_table is None:
        return set()
    principals = [(GranteeType.PLATFORM_ALL.value, "*"), (GranteeType.TENANT.value, str(int(tenant_id)))]
    rows = (await db.scalars(
        select(grant_table.c.resource_id).distinct().where(
            *_active_model_grant_conds(grant_table, tenant_id=None, model_ids=unique_ids, principals=principals)
        )
    )).all()
    return {int(rid) for rid in rows}


async def filter_authorized_model_ids(
    db: AsyncSession, ctx: GrantPrincipalContext, models: Sequence[ModelCatalog],
) -> set[int]:
    """两层 ResourceGrant 批量授权判定：平台模型先校验租户级授权再按租户内收窄规则过滤；自建模型须命中租户内授权。"""
    model_list = list(models)
    grant_table = Base.metadata.tables.get("yp_resource_grant")
    if not model_list or grant_table is None:
        return set()
    principals = build_principal_tuples(ctx)
    principal_set = set(principals)
    platform_ids = [int(m.id) for m in model_list if m.tenant_id is None]
    tenant_ids = [int(m.id) for m in model_list if m.tenant_id is not None and int(m.tenant_id) == int(ctx.tenant_id)]
    authorized: set[int] = set()

    if tenant_ids:
        matched = (await db.scalars(
            select(grant_table.c.resource_id).distinct().where(
                *_active_model_grant_conds(grant_table, tenant_id=int(ctx.tenant_id), model_ids=tenant_ids, principals=principals)
            )
        )).all()
        authorized.update(int(rid) for rid in matched)

    if platform_ids and (layer1 := await load_platform_granted_model_ids(db, int(ctx.tenant_id), platform_ids)):
        layer2_rows = (await db.execute(
            select(grant_table.c.resource_id, grant_table.c.grantee_type, grant_table.c.grantee_id).where(
                *_active_model_grant_conds(grant_table, tenant_id=int(ctx.tenant_id), model_ids=sorted(layer1))
            )
        )).all()
        narrowed: dict[int, list[tuple[str, str]]] = {}
        for rid, gtype, gid in layer2_rows:
            narrowed.setdefault(int(rid), []).append((str(gtype), str(gid)))
        for rid in layer1:
            grants = narrowed.get(rid)
            if not grants or any(pair in principal_set for pair in grants):
                authorized.add(rid)
    return authorized


async def resolve_default_model(
    db: AsyncSession, slot: ModelDefaultSlot, *, tenant_id: int | None = None,
    actor_id: int | None = None, actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
) -> tuple[ModelCatalog, ProviderConnection] | None:
    """按租户优先、平台兜底解析已发布且当前主体具备有效两层 ResourceGrant 的默认模型与通道。"""
    model_id = await resolve_default_slot_model_id(db, slot, tenant_id=tenant_id)
    if model_id is None:
        return None
    row = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(
                ModelCatalog.id == model_id, ModelCatalog.is_deleted == 0, ModelCatalog.status == 1,
                ModelCatalog.published_version.is_not(None), ModelCatalog.availability_failure.is_(None),
                ProviderConnection.is_deleted == 0, ProviderConnection.status == 1,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        return None
    model, provider = row[0], row[1]
    _, ctx = await resolve_grant_principal_context(
        db, tenant_id=tenant_id, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx,
    )
    if ctx is not None and int(model.id) not in await filter_authorized_model_ids(db, ctx, [model]):
        return None
    return model, provider
