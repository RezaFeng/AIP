# -*- coding: utf-8 -*-
"""模型可用性校验、被动自愈、主物理节点解析与多槽位默认模型解析（单一真相源）。"""

from collections.abc import Sequence

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelKind, ModelThinkingMode
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ModelEndpoint, ProviderConnection

MODEL_AVAILABILITY_MESSAGES: dict[str, str] = {
    RunModelFailureReason.NOT_FOUND: (
        "当前推理通道未找到该模型或接口（404）。请管理员核对模型节点、服务地址与部署状态，"
        "修复后在“模型与供应商”重新探测。重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.AUTHENTICATION: (
        "内网推理通道认证失败（401）。请管理员在“模型与供应商”热更新密钥或鉴权头配置，"
        "再重新探测；重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.ACCESS_DENIED: (
        "当前凭据无权调用该模型（403）。请管理员检查网关访问授权或自定义请求头，"
        "修复后重新探测；重建 Agent 或会话无法解决此问题。"
    ),
}


def model_availability_notice(model: ModelCatalog) -> str | None:
    """仅返回受控原因与操作指引，不暴露上游响应或凭据。"""
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure or "")


async def resolve_primary_endpoint_and_provider(
    db: AsyncSession,
    model_id: int,
    *,
    require_enabled: bool = True,
) -> tuple[ModelEndpoint, ProviderConnection] | None:
    """按优先级与权重解析逻辑模型的首选物理节点与推理通道。"""
    statement = (
        select(ModelEndpoint, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelEndpoint.provider_id)
        .where(
            ModelEndpoint.model_id == model_id,
            ModelEndpoint.is_deleted == 0,
            ProviderConnection.is_deleted == 0,
        )
        .order_by(ModelEndpoint.priority.asc(), ModelEndpoint.weight.desc(), ModelEndpoint.id.asc())
        .limit(1)
    )
    if require_enabled:
        statement = statement.where(ModelEndpoint.enabled.is_(True), ProviderConnection.status == 1)
    row = (await db.execute(statement)).first()
    return (row[0], row[1]) if row is not None else None


async def load_primary_endpoints_batch(
    db: AsyncSession,
    model_ids: Sequence[int],
    *,
    require_enabled: bool = True,
) -> dict[int, tuple[ModelEndpoint, ProviderConnection]]:
    """批量解析多个逻辑模型的首选物理节点与推理通道（消除 N+1）。"""
    ids = sorted({int(mid) for mid in model_ids if mid})
    if not ids:
        return {}
    statement = (
        select(ModelEndpoint, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelEndpoint.provider_id)
        .where(
            ModelEndpoint.model_id.in_(ids),
            ModelEndpoint.is_deleted == 0,
            ProviderConnection.is_deleted == 0,
        )
        .order_by(ModelEndpoint.model_id.asc(), ModelEndpoint.priority.asc(), ModelEndpoint.weight.desc(), ModelEndpoint.id.asc())
    )
    if require_enabled:
        statement = statement.where(ModelEndpoint.enabled.is_(True), ProviderConnection.status == 1)
    result: dict[int, tuple[ModelEndpoint, ProviderConnection]] = {}
    for ep, prov in (await db.execute(statement)).all():
        result.setdefault(ep.model_id, (ep, prov))
    return result


async def load_default_slots_by_model(
    db: AsyncSession,
    model_ids: Sequence[int] | None = None,
) -> dict[int, list[ModelDefaultSlot]]:
    """批量查询每个逻辑模型绑定的平台默认槽位列表。"""
    statement = select(ModelDefaultSlotBinding.slot, ModelDefaultSlotBinding.model_id)
    if model_ids is not None:
        ids = sorted({int(mid) for mid in model_ids if mid})
        if not ids:
            return {}
        statement = statement.where(ModelDefaultSlotBinding.model_id.in_(ids))
    grouped: dict[int, list[ModelDefaultSlot]] = {}
    for slot_val, model_id in (await db.execute(statement)).all():
        try:
            grouped.setdefault(int(model_id), []).append(ModelDefaultSlot(slot_val))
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
    """单一真相源：校验对话模型与首选推理通道是否满足文本/工具能力、输出上限与上下文窗口要求。"""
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
    capabilities = model.verified_capabilities or []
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
    default_max_output_tokens: int = 4096,
) -> list[tuple[ModelCatalog, ProviderConnection]]:
    """无锁查询可用的已验证文本对话模型（优先按 chat_default 排序）。"""
    minimum_window = default_max_output_tokens + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    statement = select(ModelCatalog).where(
        ModelCatalog.status == 1,
        ModelCatalog.is_deleted == 0,
        ModelCatalog.model_kind == ModelKind.CHAT,
        ModelCatalog.availability_failure.is_(None),
        ModelCatalog.context_window.is_(None) | (ModelCatalog.context_window >= minimum_window),
    )
    if model_id is not None:
        statement = statement.where(ModelCatalog.id == model_id)
    models = list((await db.scalars(statement.order_by(ModelCatalog.id.asc()))).all())
    if not models:
        return []
    primaries = await load_primary_endpoints_batch(db, [m.id for m in models], require_enabled=True)
    chat_default_id = await db.scalar(
        select(ModelDefaultSlotBinding.model_id).where(ModelDefaultSlotBinding.slot == ModelDefaultSlot.CHAT.value)
    )
    eligible: list[tuple[ModelCatalog, ProviderConnection]] = []
    for model in models:
        if ModelCapability.TEXT not in (model.verified_capabilities or []):
            continue
        pair = primaries.get(model.id)
        if pair is None:
            continue
        eligible.append((model, pair[1]))
    eligible.sort(key=lambda pair: (0 if pair[0].id == chat_default_id else 1, pair[0].id))
    return eligible


async def resolve_default_model(
    db: AsyncSession,
    slot: ModelDefaultSlot,
) -> tuple[ModelCatalog, ProviderConnection] | None:
    """按平台角色槽位解析可用的默认模型与首选推理通道。"""
    model_id = await db.scalar(
        select(ModelDefaultSlotBinding.model_id).where(ModelDefaultSlotBinding.slot == slot.value)
    )
    if model_id is None:
        return None
    model = await db.get(ModelCatalog, model_id)
    if (
        model is None
        or model.is_deleted != 0
        or model.status != 1
        or model.availability_failure is not None
    ):
        return None
    pair = await resolve_primary_endpoint_and_provider(db, model.id, require_enabled=True)
    if pair is None:
        return None
    return model, pair[1]
