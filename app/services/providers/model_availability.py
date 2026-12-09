"""维护实际请求确认的模型访问故障，独立于历史能力验证。"""

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelThinkingMode
from app.core.enums.run import RunModelFailureReason, SessionModelReason
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.model_adapter import thinking_request_options, validate_output_token_setting

MODEL_AVAILABILITY_MESSAGES = {
    RunModelFailureReason.NOT_FOUND: (
        "当前供应商未找到该模型或接口（404）。请管理员核对供应商模型 ID、接口地址、部署状态及 API Key 的模型授权，"
        "修复后在“模型与供应商”测试文本调用。重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.AUTHENTICATION: (
        "模型供应商认证失败（401）。请管理员在“模型与供应商”更新 API Key 或认证配置，"
        "再测试文本调用；重建 Agent 或会话无法解决此问题。"
    ),
    RunModelFailureReason.ACCESS_DENIED: (
        "当前凭据无权调用该模型（403）。请管理员检查 API Key 的模型授权，"
        "修复后在“模型与供应商”测试文本调用；重建 Agent 或会话无法解决此问题。"
    ),
}


def model_availability_notice(model: ModelCatalog) -> str | None:
    """仅返回受控原因与操作指引，不暴露上游响应或凭据。"""
    return MODEL_AVAILABILITY_MESSAGES.get(model.availability_failure)


async def record_model_availability(
    db: AsyncSession,
    model: ModelCatalog | None,
    *,
    failure: str | None,
    available: bool = False,
    upstream_status_code: int | None = None,
    snapshot: tuple | None = None,
) -> None:
    """仅明确的访问拒绝阻断选模；成功重测解除，过期配置的结果不覆盖新配置。"""
    if model is None:
        return
    reason = {
        401: RunModelFailureReason.AUTHENTICATION,
        403: RunModelFailureReason.ACCESS_DENIED,
        404: RunModelFailureReason.NOT_FOUND,
    }.get(upstream_status_code, failure)
    if not available and reason not in MODEL_AVAILABILITY_MESSAGES:
        return
    model_id, provider_id, external_id, updated = snapshot or (model.id, model.provider_id, model.external_id, model.update_time)
    await db.execute(
        update(ModelCatalog)
        .where(
            ModelCatalog.id == model_id,
            ModelCatalog.provider_id == provider_id,
            ModelCatalog.external_id == external_id,
            ModelCatalog.update_time == updated,
            ModelCatalog.is_deleted == 0,
        )
        .values(availability_failure=None if available else reason, availability_checked_at=shanghai_now(naive=True))
        .execution_options(synchronize_session=False),
    )


def check_model_eligibility(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    *,
    max_output_tokens: int | None = None,
    thinking_mode: str = ModelThinkingMode.AUTO,
    requires_tools: bool = False,
) -> tuple[SessionModelReason, str] | None:
    """单一真相源：校验模型与供应商是否满足文本/工具能力、思考模式、输出上限与上下文窗口要求。"""
    if model is None or model.is_deleted != 0 or model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
        return SessionModelReason.UNAVAILABLE, "会话模型或供应商不可用，请选择其他模型"
    notice = model_availability_notice(model)
    if notice:
        return SessionModelReason.UNAVAILABLE, notice
    try:
        thinking_request_options(provider.kind, thinking_mode)
    except CustomException as exc:
        return SessionModelReason.THINKING, exc.detail
    capabilities = model.verified_capabilities or []
    if ModelCapability.TEXT not in capabilities or (requires_tools and ModelCapability.TOOLS not in capabilities):
        return SessionModelReason.CAPABILITY, "模型未通过当前 Agent 所需的文本或工具调用能力验证"
    try:
        validate_output_token_setting(provider.kind, max_output_tokens)
    except CustomException as exc:
        return SessionModelReason.OUTPUT, exc.detail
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
    """无锁查询可用的已验证文本模型（禁止对目录表加排他 FOR UPDATE 锁）。"""
    minimum_window = default_max_output_tokens + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    statement = (
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(
            ModelCatalog.status == 1,
            ModelCatalog.is_deleted == 0,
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
