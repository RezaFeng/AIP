from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState, SessionModelReason
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.models.agent import AgentConfig
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tool import AgentTool
from app.schemas.agent_session import SessionModelOptionOut
from app.services.mcp.bindings import has_active_agent_mcp_bindings
from app.services.providers.model_adapter import thinking_request_options, validate_output_token_setting
from app.services.providers.model_availability import model_availability_notice
from app.services.skills.bindings import has_active_agent_skills


def session_model_conflict(reason: SessionModelReason, detail: str, *, version: int | None = None) -> CustomException:
    data: dict = {
        "reason": reason,
    }
    if version is not None:
        data["version"] = version
    return CustomException(status_code=409, custom_code=10005, detail=detail, data=data)


async def effective_session_model(db: AsyncSession, session: AgentSession, agent: AgentConfig) -> int:
    if session.model_id is not None:
        return session.model_id
    for completed_only in (True, False):
        statement = select(AgentRun.model_id).where(
            AgentRun.session_id == session.id,
            AgentRun.owner_id == session.owner_id,
            AgentRun.model_id.is_not(None),
        )
        if completed_only:
            statement = statement.where(AgentRun.state == RunState.COMPLETED)
        model_id = await db.scalar(statement.order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(1))
        if model_id is not None:
            return model_id
    return agent.default_model_id


async def requires_tools(db: AsyncSession, agent_id: int) -> bool:
    if await db.scalar(select(AgentTool.id).where(AgentTool.agent_id == agent_id).limit(1)) is not None:
        return True
    if await has_active_agent_skills(db, agent_id):
        return True
    return await has_active_agent_mcp_bindings(db, agent_id)


def model_issue(
    model: ModelCatalog | None,
    provider: ProviderConnection | None,
    agent: AgentConfig,
    needs_tools: bool,
) -> tuple[SessionModelReason, str] | None:
    if model is None or model.is_deleted != 0 or model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
        return SessionModelReason.UNAVAILABLE, "会话模型或供应商不可用，请选择其他模型"
    notice = model_availability_notice(model)
    if notice:
        return SessionModelReason.UNAVAILABLE, notice
    try:
        thinking_request_options(provider.kind, agent.thinking_mode)
    except CustomException as exc:
        return SessionModelReason.THINKING, exc.detail
    capabilities = model.verified_capabilities or []
    if ModelCapability.TEXT not in capabilities or needs_tools and ModelCapability.TOOLS not in capabilities:
        return SessionModelReason.CAPABILITY, "模型未通过当前 Agent 所需的文本或工具调用能力验证"
    try:
        validate_output_token_setting(provider.kind, agent.max_output_tokens)
    except CustomException as exc:
        return SessionModelReason.OUTPUT, exc.detail
    minimum_window = (agent.max_output_tokens or 0) + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    if model.context_window is not None and model.context_window < minimum_window:
        return SessionModelReason.CONTEXT, "模型上下文窗口无法容纳输出上限和最低输入空间"
    return None


async def validate_session_model(db: AsyncSession, agent: AgentConfig, model_id: int) -> ModelCatalog:
    model = await db.get(ModelCatalog, model_id, with_for_update=True, populate_existing=True)
    provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
    issue = model_issue(model, provider, agent, await requires_tools(db, agent.id))
    if issue is not None:
        raise session_model_conflict(*issue)
    assert model is not None
    return model


async def session_model_options(db: AsyncSession, agent: AgentConfig) -> list[SessionModelOptionOut]:
    rows = await db.execute(
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(ModelCatalog.is_deleted == 0)
        .order_by(ProviderConnection.name, ModelCatalog.id),
    )
    needs_tools = await requires_tools(db, agent.id)
    result = []
    for model, provider in rows:
        if ModelCapability.TEXT not in (model.verified_capabilities or []) and not (
            model.availability_failure and ModelCapability.TEXT in (model.capabilities or [])
        ):
            continue
        issue = model_issue(model, provider, agent, needs_tools)
        result.append(
            SessionModelOptionOut(
                id=model.id,
                display_name=model.display_name,
                provider_name=provider.name,
                verified_capabilities=model.verified_capabilities or [],
                context_window=model.context_window,
                selectable=issue is None,
                reason=issue[0] if issue else None,
                notice=issue[1] if issue else None,
            ),
        )
    return result
