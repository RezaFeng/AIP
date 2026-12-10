# -*- coding: utf-8 -*-
"""模型可用性校验、被动自愈与角色默认槽位解析（单一真相源）。"""

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.model import ModelCapability, ModelDefaultSlot, ModelKind, ModelThinkingMode
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection

MODEL_AVAILABILITY_MESSAGES: dict[str, str] = {
    RunModelFailureReason.NOT_FOUND: (
        "当前推理通道未找到该模型或接口（404）。请管理员核对模型 ID、服务地址与部署状态，"
        "修复后在“模型与供应商”重新测试。重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.AUTHENTICATION: (
        "内网推理通道认证失败（401）。请管理员在“模型与供应商”热更新密钥或鉴权头配置，"
        "再重新测试；重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.ACCESS_DENIED: (
        "当前凭据无权调用该模型（403）。请管理员检查网关访问授权或自定义请求头，"
        "修复后重新测试；重建 Agent 或会话无法解决此问题。"
    ),
}


def model_availability_notice(model: ModelCatalog) -> str | None:
    """仅返回受控原因与操作指引，不暴露上游响应或凭据。"""
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure or "")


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
    model_id, provider_id, external_id, updated = snapshot or (
        model.id,
        model.provider_id,
        model.external_id,
        model.update_time,
    )
    await db.execute(
        update(ModelCatalog)
        .where(
            ModelCatalog.id == model_id,
            ModelCatalog.provider_id == provider_id,
            ModelCatalog.external_id == external_id,
            ModelCatalog.update_time == updated,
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
    """无锁查询可用的已验证文本对话模型。"""
    minimum_window = default_max_output_tokens + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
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
        .order_by(ModelCatalog.is_default.desc(), ModelCatalog.id)
    )
    if model_id is not None:
        statement = statement.where(ModelCatalog.id == model_id)
    return [
        (model, provider)
        for model, provider in await db.execute(statement)
        if ModelCapability.TEXT in (model.verified_capabilities or [])
    ]


async def resolve_default_model(
    db: AsyncSession,
    slot: ModelDefaultSlot,
) -> tuple[ModelCatalog, ProviderConnection] | None:
    """按平台角色槽位解析可用的默认模型（如 summary_default / embedding_default / rerank_default / ocr_default）。"""
    row = (
        await db.execute(
            select(ModelCatalog, ProviderConnection)
            .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(
                ModelCatalog.default_slot == slot.value,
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
    return row[0], row[1]
