# -*- coding: utf-8 -*-
"""模型可用性校验、生效能力合成（SSOT）、被动自愈与多槽位默认模型解析。"""
from collections.abc import Mapping, Sequence
from sqlalchemy import Select, or_, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession as _DB
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.model import ModelCapability as _CAP, ModelDefaultSlot as _SLOT, ModelKind as _MK, ModelThinkingMode, ProviderKind as _PK
from app.core.enums.run import RunModelFailureReason as _RMFR, SessionModelReason as _SMR
from app.core.security import RequestActorContext
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog as _MC, ModelDefaultSlotBinding as _MDSB, ProviderConnection as _PC
import app.services.auth.grants as grants
from app.services.providers.dialects import native_capabilities_from_profile, resolve_native_model_profile

MODEL_AVAILABILITY_MESSAGES: dict[str, str] = {
    _RMFR.NOT_FOUND: "当前推理通道未找到该模型或接口（404）。请管理员核对模型 ID 与部署状态后重新探测；重建会话无法解决。",
    _RMFR.AUTHENTICATION: "推理通道认证失败（401）。请管理员热更新密钥或鉴权头后重新探测；重建会话无法解决。",
    _RMFR.ACCESS_DENIED: "当前凭据无权调用该模型（403）。请管理员检查网关访问授权后重新探测；重建会话无法解决。"}
def native_capabilities(model: _MC | None, *, provider_kind: str = _PK.OPENAI_CHAT) -> list[str]:
    if model is None:
        return []
    kind = getattr(model, "model_kind", None) or _MK.CHAT
    return native_capabilities_from_profile(resolve_native_model_profile(
        getattr(model, "external_id", "") or "", standard_model=getattr(model, "standard_model", None),
        provider_kind=provider_kind, model_kind=kind), model_kind=kind)
def effective_capabilities(model: _MC | None, *, provider_kind: str = _PK.OPENAI_CHAT) -> list[str]:
    if model is None:
        return []
    caps: set[str] = set(native_capabilities(model, provider_kind=provider_kind))
    if isinstance(ov := getattr(model, "capability_overrides", None), Mapping):
        caps = (caps | {str(k) for k, v in ov.items() if v is True}) - {str(k) for k, v in ov.items() if v is False}
    return [*(ordered := [c.value for c in _CAP if c.value in caps]), *sorted(c for c in caps if c not in ordered)]
def model_availability_notice(model: _MC) -> str | None:
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure or "")
def current_tenant_id_or_zero() -> int:
    return s.tenant_id if (s := get_tenant_scope()).mode == TenantScopeMode.TENANT and s.tenant_id is not None else 0
async def resolve_grant_principal_context(db: _DB, *, tenant_id: int | None = None, actor_id: int | None = None,
                                          actor: RequestActorContext | None = None,
                                          principal_ctx: grants.GrantPrincipalContext | None = None) -> tuple[int | None, grants.GrantPrincipalContext | None]:
    s = get_tenant_scope()
    tid = (principal_ctx.tenant_id if principal_ctx is not None else actor.tenant_id if actor is not None
           else tenant_id if tenant_id is not None else (s.tenant_id if s.mode == TenantScopeMode.TENANT else None))
    if principal_ctx is not None or actor is not None:
        return tid, principal_ctx or (grants.principal_context_from_actor(actor) if actor is not None else None)
    return (tid, await grants.resolve_principal_context(db, tenant_id=tid, user_id=actor_id) if actor_id is not None
            else grants.GrantPrincipalContext(tenant_id=tid, user_id=0)) if tid is not None else (tid, None)
async def load_effective_default_slot_map(db: _DB, *, tenant_id: int | None = None) -> dict[str, int]:
    tid = int(tenant_id) if tenant_id is not None else current_tenant_id_or_zero()
    rows = (await db.execute(select(_MDSB.tenant_id, _MDSB.slot, _MDSB.model_id).where(_MDSB.tenant_id.in_((tid, 0) if tid != 0 else (0,))))).all()
    return {sv: int(mid) for _rt, sv, mid in sorted(rows, key=lambda r: int(r[0]) == tid)}
async def resolve_default_slot_model_id(db: _DB, slot: _SLOT, *, tenant_id: int | None = None) -> int | None:
    return (await load_effective_default_slot_map(db, tenant_id=tenant_id)).get(slot.value)
async def load_default_slots_by_model(db: _DB, model_ids: Sequence[int] | None = None, *, tenant_id: int | None = None) -> dict[int, list[_SLOT]]:
    allowed = {int(mid) for mid in model_ids if mid} if model_ids is not None else None
    valid, grouped = {s.value for s in _SLOT}, dict[int, list[_SLOT]]()
    for sv, mid in (await load_effective_default_slot_map(db, tenant_id=tenant_id)).items() if (allowed is None or allowed) else ():
        if (allowed is None or mid in allowed) and sv in valid:
            grouped.setdefault(mid, []).append(_SLOT(sv))
    return grouped
async def record_model_availability(db: _DB, model: _MC | None, *, failure: str | None, available: bool = False,
                                    upstream_status_code: int | None = None, snapshot: tuple | None = None) -> None:
    reason = {401: _RMFR.AUTHENTICATION, 403: _RMFR.ACCESS_DENIED, 404: _RMFR.NOT_FOUND}.get(upstream_status_code, failure)
    if (model is None or (not available and reason not in MODEL_AVAILABILITY_MESSAGES)
            or (available and model.availability_failure is None and snapshot is None)):
        return
    mid, ver = snapshot or (model.id, model.version)
    await db.execute(update(_MC).where(_MC.id == mid, _MC.version == ver, _MC.is_deleted == 0).values(
        availability_failure=None if available else reason, availability_checked_at=shanghai_now(naive=True)).execution_options(synchronize_session=False))
def check_model_eligibility(model: _MC | None, provider: _PC | None, *, max_output_tokens: int | None = None,
                            thinking_mode: str | None = ModelThinkingMode.AUTO, requires_tools: bool = False) -> tuple[_SMR, str] | None:
    del thinking_mode
    if model is None or model.is_deleted != 0 or model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
        return _SMR.UNAVAILABLE, "会话模型或推理通道不可用，请选择其他模型"
    if getattr(model, "model_kind", _MK.CHAT) != _MK.CHAT:
        return _SMR.CAPABILITY, "当前模型不是对话类模型，不能用于智能体会话"
    if notice := model_availability_notice(model):
        return _SMR.UNAVAILABLE, notice
    caps = effective_capabilities(model, provider_kind=provider.kind or _PK.OPENAI_CHAT)
    if _CAP.TEXT not in caps or (requires_tools and _CAP.TOOLS not in caps):
        return _SMR.CAPABILITY, "模型未通过当前 Agent 所需的文本或工具调用能力验证"
    if model.context_window is not None and model.context_window < (max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS:
        return _SMR.CONTEXT, "模型上下文窗口无法容纳输出上限和最低输入空间"
    return None
async def list_eligible_text_models(db: _DB, *, model_id: int | None = None, default_max_output_tokens: int | None = None) -> list[tuple[_MC, _PC]]:
    min_win = (default_max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    conds = [_MC.status == 1, _MC.is_deleted == 0, _MC.model_kind == _MK.CHAT, _MC.availability_failure.is_(None),
             _PC.status == 1, _PC.is_deleted == 0, _MC.context_window.is_(None) | (_MC.context_window >= min_win),
             *([_MC.id == model_id] if model_id is not None else [])]
    if not (rows := list((await db.execute(select(_MC, _PC).join(_PC, _PC.id == _MC.provider_id).where(*conds).order_by(_MC.id.asc()))).all())):
        return []
    chat_def = await resolve_default_slot_model_id(db, _SLOT.CHAT)
    return sorted([(m, p) for m, p in rows if _CAP.TEXT in effective_capabilities(m, provider_kind=p.kind or _PK.OPENAI_CHAT)],
                  key=lambda pair: (0 if pair[0].id == chat_def else 1, pair[0].id))
def platform_granted_model_ids_subquery(tenant_id: int) -> Select[tuple[int]]:
    tbl, now = Base.metadata.tables["yp_resource_grant"], shanghai_now(naive=True)
    return select(tbl.c.resource_id).distinct().where(
        tbl.c.tenant_id.is_(None), tbl.c.resource_type == ResourceType.MODEL.value, tbl.c.is_deleted == 0,
        or_(tbl.c.expires_at.is_(None), tbl.c.expires_at > now),
        tuple_(tbl.c.grantee_type, tbl.c.grantee_id).in_([(GranteeType.PLATFORM_ALL.value, "*"), (GranteeType.TENANT.value, str(int(tenant_id)))]))
async def load_platform_granted_model_ids(db: _DB, tenant_id: int, model_ids: Sequence[int]) -> set[int]:
    if not (uids := [int(mid) for mid in dict.fromkeys(model_ids) if mid]):
        return set()
    q = select(_MC.id).where(_MC.id.in_(uids), _MC.id.in_(platform_granted_model_ids_subquery(tenant_id)))
    return {int(r) for r in (await db.scalars(q)).all()}
async def filter_authorized_model_ids(db: _DB, ctx: grants.GrantPrincipalContext, models: Sequence[_MC]) -> set[int]:
    ids = [int(m.id) for m in models if m.id]
    return {int(r) for r in (await db.scalars(select(_MC.id).where(_MC.id.in_(ids), grants.layered_resource_access_filter(
        ctx, ResourceType.MODEL, _MC.id, _MC.tenant_id)))).all()} if ids else set()
async def resolve_default_model(
    db: _DB, slot: _SLOT, *, tenant_id: int | None = None, actor_id: int | None = None,
    actor: RequestActorContext | None = None, principal_ctx: grants.GrantPrincipalContext | None = None,
) -> tuple[_MC, _PC] | None:
    if (mid := await resolve_default_slot_model_id(db, slot, tenant_id=tenant_id)) is None or (row := (await db.execute(
        select(_MC, _PC).join(_PC, _PC.id == _MC.provider_id).where(
            _MC.id == mid, _MC.is_deleted == 0, _MC.status == 1, _MC.published_version.is_not(None),
            _MC.availability_failure.is_(None), _PC.is_deleted == 0, _PC.status == 1).limit(1))).first()) is None:
        return None
    _, ctx = await resolve_grant_principal_context(db, tenant_id=tenant_id, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx)
    return None if (ctx is not None and int(row[0].id) not in await filter_authorized_model_ids(db, ctx, [row[0]])) else (row[0], row[1])
