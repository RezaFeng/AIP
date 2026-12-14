# -*- coding: utf-8 -*-
"""模型可用性校验、生效能力合成（SSOT）、被动自愈与多槽位默认模型解析。"""

from collections.abc import Mapping, Sequence

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.governance import ResourceType
from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelKind, ModelThinkingMode
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.security import RequestActorContext
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.core.tenant import TenantScopeMode, get_tenant_scope
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.services.auth.grants import (
    GrantPrincipalContext,
    has_resource_grant,
    principal_context_from_actor,
    resolve_principal_context,
)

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


def effective_capabilities(model: ModelCatalog | None) -> list[str]:
    """单一真相源：基于自动探测 verified_capabilities 与人工 capability_overrides 计算当前生效能力。"""
    if model is None:
        return []
    caps: set[str] = {str(cap) for cap in (getattr(model, "verified_capabilities", None) or ()) if cap}
    overrides = getattr(model, "capability_overrides", None)
    if isinstance(overrides, Mapping):
        for cap, enabled in overrides.items():
            if enabled is True:
                caps.add(str(cap))
            elif enabled is False:
                caps.discard(str(cap))
    ordered = [cap.value for cap in ModelCapability if cap.value in caps]
    extras = sorted(cap for cap in caps if cap not in ordered)
    return [*ordered, *extras]


def model_availability_notice(model: ModelCatalog) -> str | None:
    """仅返回受控原因与操作指引，不暴露上游响应或凭据。"""
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure or "")


def _current_tenant_id_or_zero() -> int:
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
        return scope.tenant_id
    return 0


async def resolve_default_slot_model_id(
    db: AsyncSession,
    slot: ModelDefaultSlot,
    *,
    tenant_id: int | None = None,
) -> int | None:
    """按租户优先、平台全局（tenant_id=0）兜底解析单个默认槽位绑定的模型 ID。"""
    tid = int(tenant_id) if tenant_id is not None else _current_tenant_id_or_zero()
    candidates = (tid, 0) if tid != 0 else (0,)
    rows = (
        await db.execute(
            select(ModelDefaultSlotBinding.tenant_id, ModelDefaultSlotBinding.model_id).where(
                ModelDefaultSlotBinding.slot == slot.value,
                ModelDefaultSlotBinding.tenant_id.in_(candidates),
            )
        )
    ).all()
    by_tid = {int(row_tid): int(mid) for row_tid, mid in rows}
    if tid in by_tid:
        return by_tid[tid]
    return by_tid.get(0)


async def load_default_slots_by_model(
    db: AsyncSession,
    model_ids: Sequence[int] | None = None,
    *,
    tenant_id: int | None = None,
) -> dict[int, list[ModelDefaultSlot]]:
    """批量查询每个逻辑模型在当前租户下生效的默认槽位列表（租户级覆盖优先于平台全局 tenant_id=0）。"""
    tid = int(tenant_id) if tenant_id is not None else _current_tenant_id_or_zero()
    candidates = (tid, 0) if tid != 0 else (0,)
    rows = (
        await db.execute(
            select(
                ModelDefaultSlotBinding.tenant_id,
                ModelDefaultSlotBinding.slot,
                ModelDefaultSlotBinding.model_id,
            ).where(ModelDefaultSlotBinding.tenant_id.in_(candidates))
        )
    ).all()
    effective_by_slot: dict[str, tuple[int, int]] = {}
    for row_tid, slot_val, mid in rows:
        existing = effective_by_slot.get(slot_val)
        if existing is None or (int(row_tid) == tid and existing[0] != tid):
            effective_by_slot[slot_val] = (int(row_tid), int(mid))

    allowed_ids = {int(mid) for mid in model_ids if mid} if model_ids is not None else None
    if allowed_ids is not None and not allowed_ids:
        return {}
    grouped: dict[int, list[ModelDefaultSlot]] = {}
    for slot_val, (_row_tid, mid) in effective_by_slot.items():
        if allowed_ids is not None and mid not in allowed_ids:
            continue
        try:
            grouped.setdefault(mid, []).append(ModelDefaultSlot(slot_val))
        except ValueError:
            continue
    return grouped


async def record_model_availability(
    db: AsyncSession,
    model: ModelCatalog | None,
    *,
    failure: str | None,
    available: bool = False,
    upstream_status_code: int | None = None,
    snapshot: tuple | None = None,
) -> None:
    """仅明确的访问拒绝阻断选模；成功重测或运行期成功被动自愈解除，过期配置结果不覆盖新配置。"""
    if model is None:
        return
    reason = {
        401: RunModelFailureReason.AUTHENTICATION,
        403: RunModelFailureReason.ACCESS_DENIED,
        404: RunModelFailureReason.NOT_FOUND,
    }.get(upstream_status_code, failure)
    if not available and reason not in MODEL_AVAILABILITY_MESSAGES:
        return
    if available and model.availability_failure is None and snapshot is None:
        return
    model_id, version = snapshot or (model.id, model.version)
    await db.execute(
        update(ModelCatalog)
        .where(
            ModelCatalog.id == model_id,
            ModelCatalog.version == version,
            ModelCatalog.is_deleted == 0,
        )
        .values(
            availability_failure=None if available else reason,
            availability_checked_at=shanghai_now(naive=True),
        )
        .execution_options(synchronize_session=False),
    )


def check_model_eligibility(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    *,
    max_output_tokens: int | None = None,
    thinking_mode: str | None = ModelThinkingMode.AUTO,
    requires_tools: bool = False,
) -> tuple[SessionModelReason, str] | None:
    """单一真相源：校验对话模型与推理通道是否满足文本/工具能力、输出上限与上下文窗口要求。"""
    del thinking_mode
    if (
        model is None
        or model.is_deleted != 0
        or model.status != 1
        or provider is None
        or provider.is_deleted != 0
        or provider.status != 1
    ):
        return SessionModelReason.UNAVAILABLE, "会话模型或推理通道不可用，请选择其他模型"
    if getattr(model, "model_kind", ModelKind.CHAT) != ModelKind.CHAT:
        return SessionModelReason.CAPABILITY, "当前模型不是对话类模型，不能用于智能体会话"
    notice = model_availability_notice(model)
    if notice:
        return SessionModelReason.UNAVAILABLE, notice
    capabilities = effective_capabilities(model)
    if ModelCapability.TEXT not in capabilities or (requires_tools and ModelCapability.TOOLS not in capabilities):
        return SessionModelReason.CAPABILITY, "模型未通过当前 Agent 所需的文本或工具调用能力验证"
    minimum_window = (max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    if model.context_window is not None and model.context_window < minimum_window:
        return SessionModelReason.CONTEXT, "模型上下文窗口无法容纳输出上限和最低输入空间"
    return None


async def list_eligible_text_models(
    db: AsyncSession,
    *,
    model_id: int | None = None,
    default_max_output_tokens: int | None = None,
) -> list[tuple[ModelCatalog, ProviderConnection]]:
    """无锁查询可用的生效文本对话模型（优先按 chat_default 排序）。"""
    minimum_window = (default_max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    statement = (
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(
            ModelCatalog.status == 1,
            ModelCatalog.is_deleted == 0,
            ModelCatalog.model_kind == ModelKind.CHAT,
            ModelCatalog.availability_failure.is_(None),
            ProviderConnection.status == 1,
            ProviderConnection.is_deleted == 0,
            ModelCatalog.context_window.is_(None) | (ModelCatalog.context_window >= minimum_window),
        )
        .order_by(ModelCatalog.id.asc())
    )
    if model_id is not None:
        statement = statement.where(ModelCatalog.id == model_id)
    rows = list((await db.execute(statement)).all())
    if not rows:
        return []
    chat_default_id = await resolve_default_slot_model_id(db, ModelDefaultSlot.CHAT)
    eligible = [
        (model, provider)
        for model, provider in rows
        if ModelCapability.TEXT in effective_capabilities(model)
    ]
    eligible.sort(key=lambda pair: (0 if pair[0].id == chat_default_id else 1, pair[0].id))
    return eligible


async def resolve_default_model(
    db: AsyncSession,
    slot: ModelDefaultSlot,
    *,
    tenant_id: int | None = None,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
) -> tuple[ModelCatalog, ProviderConnection] | None:
    """按租户优先、平台兜底（tenant_id IN (current_tid, 0)）解析可用的默认模型与推理通道；平台共享模型需校验 ResourceGrant。"""
    model_id = await resolve_default_slot_model_id(db, slot, tenant_id=tenant_id)
    if model_id is None:
        return None
    row = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(
                ModelCatalog.id == model_id,
                ModelCatalog.is_deleted == 0,
                ModelCatalog.status == 1,
                ModelCatalog.availability_failure.is_(None),
                ProviderConnection.is_deleted == 0,
                ProviderConnection.status == 1,
            )
            .limit(1)
        )
    ).first()
    if row is None:
        return None
    model, provider = row[0], row[1]
    if model.tenant_id is None:
        scope = get_tenant_scope()
        resolved_tid = tenant_id if tenant_id is not None else (scope.tenant_id if scope.mode == TenantScopeMode.TENANT else None)
        if principal_ctx is not None:
            ctx = principal_ctx
        elif actor is not None:
            ctx = principal_context_from_actor(actor)
        elif resolved_tid is not None and actor_id is not None:
            ctx = await resolve_principal_context(db, tenant_id=resolved_tid, user_id=actor_id)
        elif resolved_tid is not None:
            ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0)
        else:
            ctx = None
        if ctx is not None and not ctx.is_platform_admin:
            if not await has_resource_grant(db, ctx, ResourceType.MODEL, model.id):
                return None
    return model, provider
