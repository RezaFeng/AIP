# -*- coding: utf-8 -*-
# @Time    : 2026-11-04 00:59:16
# @Author  : yangyuexiong
# @File    : run_calls.py

"""将已有公开工具事件汇总为会话可展示的脱敏调用记录。"""

import re

from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.run import RunCallFailure, RunCallKind, RunCallStatus, RunEventType
from app.models.run import AgentRun
from app.models.run import AgentRunEvent
from app.models.knowledge import KnowledgeBase, RunKnowledgeBase
from app.models.mcp import RunMcpTool
from app.models.skill import Skill, RunSkill
from app.models.skill import SkillScript
from app.models.tool import RunTool, UserTool
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.tools.definitions import model_tool_name, tool_display_name
from app.schemas.ask_user import ASK_USER_TOOL_NAME
from app.schemas.run import RunCallOut
from app.schemas.task_list import TASK_LIST_TOOL_NAME
from app.services.knowledge.service import knowledge_access
from app.services.runtime.manager import TERMINAL_STATES
from app.services.runtime.call_failures import call_failure_message, FAILURE_MESSAGES

TOOL_EVENTS = (RunEventType.TOOL_STARTED, RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED)


async def load_run_calls(db: AsyncSession, owner_id: int, run_ids: list[str]) -> dict[str, list[RunCallOut]]:
    """批量读取已授权运行的调用事件，调用方须先复核会话或 Agent 当前访问权。"""
    if not run_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentRunEvent, AgentRun.state)
            .join(
                AgentRun,
                AgentRun.id == AgentRunEvent.run_id,
            )
            .where(
                AgentRun.owner_id == owner_id,
                AgentRun.id.in_(run_ids),
                AgentRunEvent.event_type.in_(TOOL_EVENTS),
                AgentRunEvent.tool_call_id.is_not(None),
            )
            .order_by(
                AgentRunEvent.run_id,
                AgentRunEvent.sequence,
            ),
        )
    ).all()
    knowledge_runs = {event.run_id for event, _ in rows if event.tool_name in ("search_knowledge_base", "read_knowledge_context")}
    knowledge_names: dict[str, list[str]] = {}
    if knowledge_runs:
        targets = (
            await db.execute(
                select(RunKnowledgeBase.run_id, KnowledgeBase.name)
                .outerjoin(
                    KnowledgeBase,
                    and_(KnowledgeBase.id == RunKnowledgeBase.knowledge_base_id, knowledge_access(owner_id)),
                )
                .where(
                    RunKnowledgeBase.run_id.in_(knowledge_runs),
                    RunKnowledgeBase.index_id.is_not(None),
                )
                .order_by(RunKnowledgeBase.id),
            )
        ).all()
        for run_id, name in targets:
            knowledge_names.setdefault(run_id, []).append(name or "知识库（已不可用）")
    script_names = {}
    managed = (
        await db.execute(
            select(RunTool, UserTool, SkillScript, Skill, RunSkill.skill_version)
            .join(
                UserTool,
                UserTool.id == RunTool.tool_id,
            )
            .join(
                SkillScript,
                and_(SkillScript.tool_id == RunTool.tool_id, SkillScript.package_hash == RunTool.content_hash),
            )
            .join(
                Skill,
                Skill.id == SkillScript.skill_id,
            )
            .join(
                RunSkill,
                and_(RunSkill.run_id == RunTool.run_id, RunSkill.skill_id == Skill.id),
            )
            .where(RunTool.run_id.in_(run_ids)),
        )
    ).all()
    for fixed, tool, binding, skill, version in managed:
        visible = not skill.is_deleted and skill.enabled and (skill.owner_id == owner_id or skill.visibility == Visibility.PUBLIC)
        script_names[(fixed.run_id, model_tool_name(tool))] = f"{skill.name}@v{version} / {binding.path}" if visible else "Skill 脚本（已不可用）"
    user_tools = (await db.execute(select(RunTool.run_id, UserTool).join(UserTool, UserTool.id == RunTool.tool_id).where(RunTool.run_id.in_(run_ids)))).all()
    mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id.in_(run_ids)))).all())
    mcp_names = {(row.run_id, mcp_model_tool_name(row.connection_id, row.remote_name)) for row in mcp_rows}
    tool_names = {(run_id, model_tool_name(tool)): tool_display_name(tool) for run_id, tool in user_tools}
    for row in mcp_rows:
        tool_names[(row.run_id, mcp_model_tool_name(row.connection_id, row.remote_name))] = row.display_name
    grouped: dict[str, dict[str, RunCallOut]] = {}
    for event, run_state in rows:
        calls = grouped.setdefault(event.run_id, {})
        call = calls.get(event.tool_call_id)
        if call is None:
            tool_name = event.tool_name or "未命名工具"
            if tool_name.startswith("skill:"):
                kind, name = RunCallKind.SKILL, tool_name.removeprefix("skill:")
            elif tool_name in ("search_knowledge_base", "read_knowledge_context"):
                kind = RunCallKind.KNOWLEDGE
                name = (event.details or {}).get("display_name") or "、".join(knowledge_names.get(event.run_id, [])) or "知识库检索"
            elif tool_name == "search_personal_memory":
                kind, name = RunCallKind.MEMORY, "个人记忆检索"
            elif tool_name == TASK_LIST_TOOL_NAME or (event.details or {}).get("call_kind") == RunCallKind.PLAN:
                kind, name = RunCallKind.PLAN, (event.details or {}).get("display_name") or "任务规划"
            elif tool_name == ASK_USER_TOOL_NAME:
                kind, name = RunCallKind.TOOL, (event.details or {}).get("display_name") or "向用户确认"
            elif tool_name == "execute_python":
                kind, name = RunCallKind.TOOL, (event.details or {}).get("display_name") or "Python 代码执行"
            else:
                kind, name = (
                    RunCallKind.TOOL,
                    script_names.get((event.run_id, tool_name), tool_names.get((event.run_id, tool_name), re.sub(r"^user_tool_\d+_", "", tool_name))),
                )
            recorded_name = (event.details or {}).get("display_name")
            recorded_kind = (event.details or {}).get("call_kind")
            if (
                recorded_kind in (RunCallKind.TOOL, RunCallKind.MCP)
                and (tool_name.startswith("user_tool_") or tool_name.startswith("mcp_"))
                and (event.run_id, tool_name) not in script_names
                and isinstance(recorded_name, str)
                and recorded_name
            ):
                name = recorded_name
                kind = RunCallKind(recorded_kind)
            if (event.run_id, tool_name) in mcp_names:
                kind = RunCallKind.MCP
            call = RunCallOut(
                call_id=event.tool_call_id,
                kind=kind,
                name=name,
                status=RunCallStatus.INTERRUPTED if run_state in TERMINAL_STATES else RunCallStatus.RUNNING,
                sequence=event.sequence,
                started_at=event.create_time if event.event_type == RunEventType.TOOL_STARTED else None,
            )
            calls[event.tool_call_id] = call
        if event.event_type == RunEventType.TOOL_STARTED and call.started_at is None:
            call.started_at = event.create_time
        if event.event_type in {RunEventType.TOOL_COMPLETED, RunEventType.TOOL_FAILED}:
            call.finished_at = event.create_time
            if call.started_at is not None:
                call.elapsed_ms = max(0, int((call.finished_at - call.started_at).total_seconds() * 1000))
        if event.event_type == RunEventType.TOOL_COMPLETED:
            call.status = RunCallStatus.SUCCEEDED
        elif event.event_type == RunEventType.TOOL_FAILED:
            call.status = RunCallStatus.INTERRUPTED if event.failure_code == RunCallFailure.RESULT_UNKNOWN else RunCallStatus.FAILED
            call.failure_code = RunCallFailure(event.failure_code) if event.failure_code in FAILURE_MESSAGES else None
            call.failure_reason = call_failure_message(event.failure_code)
    return {run_id: list(calls.values()) for run_id, calls in grouped.items()}
