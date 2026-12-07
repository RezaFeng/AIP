from pathlib import Path

from langchain_core.messages import AIMessage
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.settings import RunRuntimeSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.services.runtime.adapter import build_readonly_checkpoint_graph
from app.services.runtime.checkpoint import open_async_checkpointer
from app.services.runtime.manager import RunConflictError, complete_expired_run


async def reconcile_expired_runs(
    sessions: async_sessionmaker[AsyncSession],
    checkpoint_path: Path,
    *,
    limit: int = 100,
    settings: RunRuntimeSettings | None = None,
) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的检查点补偿数量")
    async with sessions() as db:
        statement = (
            select(AgentRun.id, AgentRun.owner_id, AgentRun.thread_id)
            .where(AgentRun.state == RunState.RUNNING, AgentRun.lease_expires_at <= shanghai_now(naive=True))
            .order_by(AgentRun.lease_expires_at, AgentRun.id)
            .limit(limit)
        )
        candidates = (await db.execute(statement)).all()
    if not candidates:
        return 0

    completed = 0
    async with open_async_checkpointer(checkpoint_path, settings=settings) as checkpointer:
        graph = build_readonly_checkpoint_graph(checkpointer)
        for run_id, owner_id, thread_id in candidates:
            try:
                snapshot = await graph.aget_state({"configurable": {"thread_id": thread_id}})
            except Exception as exc:
                logger.warning("运行 {} 的检查点读取失败：{}", run_id, type(exc).__name__)
                continue
            checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
            messages = snapshot.values.get("messages", [])
            metadata = snapshot.metadata or {}
            if (
                not checkpoint_id
                or metadata.get("run_id") != run_id
                or metadata.get("tool_count") != 0
                or snapshot.next
                or not messages
                or not isinstance(messages[-1], AIMessage)
                or messages[-1].tool_calls
                or messages[-1].invalid_tool_calls
            ):
                continue
            final_text = str(messages[-1].text)
            if not final_text.strip() or len(final_text) > 262144:
                continue
            try:
                async with sessions.begin() as db:
                    user = await db.get(Admin, owner_id)
                    if user is None or user.status != 1 or user.is_deleted != 0:
                        continue
                    existing = await db.scalar(
                        select(AgentRunMessage.id).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT).limit(1)
                    )
                    if existing is not None:
                        continue
                    await complete_expired_run(db, run_id, checkpoint_id=checkpoint_id, final_text=final_text)
                completed += 1
            except RunConflictError:
                continue
    return completed
