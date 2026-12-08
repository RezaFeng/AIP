from uuid import uuid4

from langchain_core.messages import AIMessage, HumanMessage
from sqlalchemy import case, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import RunEventType, RunState
from app.core.settings import McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.models.tool import ToolInvocation
from app.schemas.agent_session import SessionBranchIn, SessionOut
from app.services.agents.access import can_use_agent
from app.services.auth.identity import audit
from app.services.harness.graph import build_readonly_checkpoint_graph, open_async_checkpointer
from app.services.sessions.history import inherited_messages
from app.services.sessions.lifecycle import get_visible_session, lock_branch_source, serialize_session_out
from app.services.sessions.model_policy import validate_session_model

MAX_HANDOFF_TURNS = 100
MAX_HANDOFF_CHARACTERS = 262144


def branch_conflict(detail: str) -> CustomException:
    return CustomException(status_code=409, custom_code=10005, detail=detail)


async def verify_checkpoint(run: AgentRun, history: list[dict], *, settings: RunRuntimeSettings | None = None) -> None:
    active = settings or RunRuntimeSettings()
    path = active.checkpoint_sqlite_path
    if active.checkpoint_backend.lower() == "sqlite" and not path.is_file():
        raise branch_conflict("来源检查点文件不可用")
    key = {
        "configurable": {
            "thread_id": run.thread_id,
            "checkpoint_id": run.checkpoint_id,
        },
    }
    try:
        async with open_async_checkpointer(path, settings=active) as saver:
            graph = build_readonly_checkpoint_graph(saver)
            snapshot = await graph.aget_state(key)
    except Exception as exc:
        raise branch_conflict("无法读取来源检查点，请核对检查点存储") from exc
    messages = snapshot.values.get("messages", []) if snapshot.values else []
    if (
        snapshot.next
        or (snapshot.metadata or {}).get("run_id") != run.id
        or snapshot.config.get("configurable", {}).get("checkpoint_id") != run.checkpoint_id
        or len(messages) != len(history)
    ):
        raise branch_conflict("来源终态检查点与会话历史不一致或已摘要")
    for item, expected in zip(messages, history, strict=True):
        if expected["role"] == MessageRole.USER:
            valid = isinstance(item, HumanMessage) and item.content == expected["content"]
        else:
            valid = isinstance(item, AIMessage) and not item.tool_calls and not item.invalid_tool_calls and item.text == expected["content"]
        if not valid:
            raise branch_conflict("检查点消息与可见的纯文本轮次不一致")


async def seed_branch_checkpoint(
    new_thread_id: str,
    history: list[dict],
    *,
    settings: RunRuntimeSettings | None = None,
) -> str | None:
    if not history:
        return None
    active = settings or RunRuntimeSettings()
    path = active.checkpoint_sqlite_path
    lc_messages = [
        HumanMessage(id=item["id"], content=item["content"])
        if item["role"] == MessageRole.USER
        else AIMessage(id=item["id"], content=item["content"])
        for item in history
    ]
    async with open_async_checkpointer(path, settings=active) as saver:
        graph = build_readonly_checkpoint_graph(saver)
        updated_cfg = await graph.aupdate_state(
            {"configurable": {"thread_id": new_thread_id}},
            {"messages": lc_messages},
            as_node="model",
        )
    return updated_cfg.get("configurable", {}).get("checkpoint_id")


async def branch_history(
    db: AsyncSession,
    session: AgentSession,
    run: AgentRun,
    *,
    settings: RunRuntimeSettings | None = None,
) -> list[dict]:
    cutoff = await db.scalar(select(AgentRunMessage.id).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER))
    if cutoff is None or not run.checkpoint_id or run.state != RunState.COMPLETED:
        raise branch_conflict("只能从有终态检查点的已完成回复创建分支")
    turns = (
        await db.execute(
            select(AgentRun.id, AgentRun.state, AgentRun.tool_call_count, AgentRun.checkpoint_id)
            .join(AgentRunMessage, AgentRunMessage.run_id == AgentRun.id)
            .where(
                AgentRun.session_id == session.id,
                AgentRun.owner_id == session.owner_id,
                AgentRunMessage.role == MessageRole.USER,
                AgentRunMessage.id <= cutoff,
            )
            .order_by(AgentRunMessage.id)
            .limit(MAX_HANDOFF_TURNS + 1),
        )
    ).all()
    history = list(await inherited_messages(db, session.id, session.owner_id))
    if len(history) // 2 + len(turns) > MAX_HANDOFF_TURNS:
        raise branch_conflict("来源历史超过可完整继承的轮数")
    if any(row.state != RunState.COMPLETED or row.tool_call_count or not row.checkpoint_id for row in turns):
        raise branch_conflict("所选轮次及之前的历史包含未完成、工具或文件操作")
    ids = [row.id for row in turns]
    plain_events = (
        RunEventType.STATE,
        RunEventType.TEXT_DELTA,
        RunEventType.REASONING_DELTA,
        RunEventType.MODEL_STARTED,
        RunEventType.MODEL_FINISHED,
        RunEventType.MODEL_ATTEMPT_STARTED,
        RunEventType.MODEL_ATTEMPT_RESPONDING,
        RunEventType.MODEL_ATTEMPT_FINISHED,
        RunEventType.DELIVERY_COMPLETED,
    )
    for statement in (
        select(AgentMessageAttachment.id).join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id).where(AgentRunMessage.run_id.in_(ids)),
        select(Artifact.id).where(Artifact.run_id.in_(ids)),
        select(ToolInvocation.id).where(ToolInvocation.run_id.in_(ids)),
        select(RunInterrupt.id).where(RunInterrupt.run_id.in_(ids)),
    ):
        if await db.scalar(statement.limit(1)) is not None:
            raise branch_conflict("来源历史含工具、审批或文件操作，请选择更早的纯文本回复")
    terminal_delivery = (
        (AgentRunEvent.sequence == AgentRunEventSequence.latest_seq)
        & (AgentRunEvent.state == RunState.COMPLETED)
        & (AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED)
    )
    audited = await db.scalars(
        select(AgentRun.id)
        .join(AgentRunEventSequence, AgentRunEventSequence.run_id == AgentRun.id)
        .join(AgentRunEvent, AgentRunEvent.run_id == AgentRun.id)
        .where(AgentRun.id.in_(ids))
        .group_by(AgentRun.id, AgentRunEventSequence.latest_seq)
        .having(
            func.min(AgentRunEvent.sequence) == 1,
            func.max(AgentRunEvent.sequence) == AgentRunEventSequence.latest_seq,
            func.count(AgentRunEvent.id) == AgentRunEventSequence.latest_seq,
            func.count(case((terminal_delivery, 1))) == 1,
            func.count(case((AgentRunEvent.event_type.not_in(plain_events), 1))) == 0,
        ),
    )
    if set(audited) != set(ids):
        raise branch_conflict("来源审计不完整或包含纯文本以外的操作")
    filters = (AgentRunMessage.run_id.in_(ids), AgentRunMessage.owner_id == session.owner_id, AgentRunMessage.is_deleted == 0)
    size = await db.scalar(select(func.sum(func.length(AgentRunMessage.content))).where(*filters))
    if (size or 0) + sum(len(item["content"]) for item in history) > MAX_HANDOFF_CHARACTERS:
        raise branch_conflict("来源历史超过可完整继承的文字容量")
    rows = list(await db.scalars(select(AgentRunMessage).where(*filters).order_by(AgentRunMessage.id)))
    if [(row.run_id, row.role) for row in rows] != [(rid, role) for rid in ids for role in (MessageRole.USER, MessageRole.ASSISTANT)]:
        raise branch_conflict("来源运行缺少完整的可见问答")
    for row in rows:
        history.append(
            {
                "id": str(uuid4()),
                "role": row.role,
                "content": row.content,
            },
        )
    await verify_checkpoint(run, history, settings=settings)
    return history


async def create_session_branch(
    db: AsyncSession,
    agent_id: int,
    session_id: str,
    run_id: str,
    body: SessionBranchIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
    mcp_settings: McpSettings | None = None,
) -> tuple[SessionOut, bool]:
    source = await get_visible_session(db, agent_id, session_id, owner_id)
    run = await db.get(AgentRun, run_id)
    if run is None or (run.owner_id, run.agent_id, run.session_id) != (owner_id, agent_id, session_id):
        raise CustomException(status_code=404, custom_code=10002, detail="来源运行不存在")
    await lock_branch_source(db, source)
    branch_id = str(body.branch_id)
    existing = await db.get(AgentSession, branch_id, with_for_update=True)
    if existing is not None:
        if (existing.owner_id, existing.source_session_id, existing.source_run_id, existing.is_deleted) != (owner_id, session_id, run_id, 0):
            raise branch_conflict("分支创建标识已被使用")
        return await serialize_session_out(db, existing, mcp_settings=mcp_settings), False
    agent = await db.get(AgentConfig, agent_id, with_for_update=True, populate_existing=True)
    if agent is None or agent.is_deleted != 0 or not agent.enabled or not await can_use_agent(db, agent_id, owner_id):
        raise branch_conflict("来源智能体已不可用")
    if run.agent_config_version != agent.version or run.model_id is None:
        raise branch_conflict("来源运行的智能体配置版本已失效")
    await validate_session_model(db, agent, run.model_id)
    history = await branch_history(db, source, run, settings=run_settings)
    new_thread_id = str(uuid4())
    seeded_checkpoint_id = await seed_branch_checkpoint(new_thread_id, history, settings=run_settings)
    branch = AgentSession(
        id=branch_id,
        thread_id=new_thread_id,
        agent_id=agent_id,
        owner_id=owner_id,
        model_id=run.model_id,
        title=f"{source.title[:123]} · 分支",
        source_session_id=session_id,
        source_checkpoint_id=run.checkpoint_id,
        source_run_id=run.id,
        committed_checkpoint_id=seeded_checkpoint_id,
        branch_messages=history,
    )
    db.add(branch)
    audit(db, "session.branched", actor_id=owner_id, target_id=agent_id, subject=branch_id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise branch_conflict("分支创建标识已被使用") from None
    await db.refresh(branch)
    return await serialize_session_out(db, branch, mcp_settings=mcp_settings), True
