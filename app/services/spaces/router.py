# -*- coding: utf-8 -*-
"""协作空间多话题会话路由器与千问式智能感知自动响应引擎。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import re
from typing import Any, Literal

from loguru import logger
from pydantic import BaseModel, Field
from pydantic_ai import Agent
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelDefaultSlot, ModelThinkingMode
from app.core.enums.space import SpaceAutoRespondMode, SpaceFileSource, SpaceSenderType
from app.db.session import AsyncSessionLocal
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabFile, CollabMessage, CollabSpace, CollabSpaceAgent
from app.services.agents.service import normalize_delegation_card
from app.services.providers.availability import check_model_eligibility, resolve_default_model
from app.services.providers.gateway import build_chat_model
from app.services.runs.lifecycle import TERMINAL_STATES
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    create_space_topic_session,
    get_space_topic_session,
    list_space_topic_sessions,
)
from app.services.spaces.service import SPACE_ASSISTANT_NAME

AMBIENT_DEFAULT_DEBOUNCE_SECONDS = 1.5
AMBIENT_DEFAULT_MIN_CONFIDENCE = 0.75
_ROUTER_TIMEOUT_SECONDS = 12.0

_BACKCHANNEL_EXACT: frozenset[str] = frozenset(
    {
        "收到",
        "好的",
        "好",
        "好哒",
        "好嘞",
        "ok",
        "okay",
        "k",
        "谢谢",
        "感谢",
        "多谢",
        "辛苦了",
        "辛苦",
        "+1",
        "1",
        "嗯",
        "嗯嗯",
        "明白",
        "了解了",
        "了解",
        "知道了",
        "知道",
        "没问题",
        "可以",
        "行",
        "哈哈",
        "哈哈哈",
        "哈哈哈哈",
        "赞",
        "不错",
        "gotit",
        "thanks",
        "thx",
        "ty",
        "nice",
        "cool",
        "yes",
        "no",
        "yep",
        "nope",
        "是",
        "否",
    }
)

_BACKGROUND_TASKS: set[asyncio.Task[Any]] = set()


class TopicSessionRouteOut(BaseModel):
    """结构化多话题会话路由决策结果。"""

    action: Literal["continue", "new"] = Field(default="new", description="续接已有空闲话题还是开启全新并行话题")
    session_id: str | None = Field(default=None, description="当 action=continue 时选中的话题会话 ID")
    topic_title: str = Field(default="", max_length=64, description="当 action=new 时提炼的简短中文话题标题")


class AmbientTargetDecision(BaseModel):
    """智能感知自动响应选中的单个目标智能体与话题策略。"""

    kind: Literal["space_assistant", "specialist"] = Field(description="目标类型：space_assistant 群助手或 specialist 专职智能体")
    agent_id: int | None = Field(default=None, description="当 kind=specialist 时的入驻智能体 ID；space_assistant 时为空")
    session_action: Literal["new", "continue"] = Field(default="new", description="话题会话策略：new 新话题，continue 续接已有空闲话题")
    session_id: str | None = Field(default=None, description="当 session_action=continue 时的目标会话 ID")
    topic_title: str = Field(default="", max_length=64, description="新话题简短标题")


class AmbientRouteOut(BaseModel):
    """千问式智能感知自动响应路由决策结果。"""

    should_respond: bool = Field(default=False, description="是否需要 AI 主动介入响应")
    confidence: float = Field(default=0.0, ge=0.0, le=1.0, description="介入决策置信度（0~1）")
    reason: str = Field(default="", max_length=200, description="简要判断依据")
    targets: list[AmbientTargetDecision] = Field(default_factory=list, max_length=3, description="建议并行响应的目标列表")


_LEADING_MENTION_RE = re.compile(r"^@\S+[\s,:：，]+")


def derive_space_topic_title(content: str, fallback_name: str = SPACE_ASSISTANT_NAME) -> str:
    """从发言正文提炼简洁干净的话题标题（自动剥离前导 @称呼 前缀）。"""
    cleaned = " ".join((content or "").strip().split())
    if cleaned and fallback_name:
        prefix = f"@{fallback_name}"
        if cleaned.lower().startswith(prefix.lower()):
            rest = cleaned[len(prefix) :].lstrip(" :：,，")
            if rest:
                cleaned = rest
    while cleaned.startswith("@"):
        nxt = _LEADING_MENTION_RE.sub("", cleaned, count=1).strip()
        if not nxt or nxt == cleaned:
            break
        cleaned = nxt
    if not cleaned:
        return f"{fallback_name} 新话题"[:64]
    return cleaned[:48]


_derive_topic_title = derive_space_topic_title


def _summarize_task_list_progress(task_list: Any) -> str:
    """从 AgentRun.task_list 快照提取紧凑步骤进度（如“进度 2/5（当前：撰写核心PRD）”）。"""
    if not isinstance(task_list, dict):
        return ""
    items = task_list.get("items")
    if not isinstance(items, list) or not items:
        return ""
    total = 0
    done = 0
    active_title = ""
    for item in items:
        if not isinstance(item, dict):
            continue
        total += 1
        st = str(item.get("status") or "")
        if st in {"completed", "skipped"}:
            done += 1
        elif st == "in_progress" and not active_title:
            active_title = str(item.get("title") or "").strip()[:36]
    if total == 0:
        return ""
    if not active_title:
        for item in items:
            if isinstance(item, dict) and str(item.get("status") or "") == "pending":
                active_title = str(item.get("title") or "").strip()[:36]
                if active_title:
                    break
    return f"进度 {done}/{total}（当前：{active_title}）" if active_title else f"进度 {done}/{total}"


@dataclass(frozen=True, slots=True)
class SpaceBlackboardSnapshot:
    """单一真相源派生的协作空间实时共享黑板快照（零独立黑板表、零额外工具调用）。"""

    roster_lines: tuple[str, ...]
    topic_lines: tuple[str, ...]
    in_flight_lines: tuple[str, ...]
    deliverable_lines: tuple[str, ...]
    latest_msg_by_session: dict[str, str]


async def _load_latest_message_snippets_by_sessions(
    db: AsyncSession,
    space_id: str,
    session_ids: Sequence[str],
    *,
    max_chars: int = 120,
) -> dict[str, str]:
    if not session_ids:
        return {}
    rows = (
        await db.execute(
            select(CollabMessage.session_id, CollabMessage.content)
            .where(
                CollabMessage.space_id == space_id,
                CollabMessage.session_id.in_(list(session_ids)),
                CollabMessage.withdrawn_at.is_(None),
                CollabMessage.is_deleted == 0,
            )
            .order_by(CollabMessage.seq.desc())
            .limit(max(len(session_ids) * 4, 24))
        )
    ).all()
    latest: dict[str, str] = {}
    for sid, content in rows:
        if sid and sid not in latest:
            snippet = " ".join((content or "").strip().split())[:max_chars]
            if snippet:
                latest[str(sid)] = snippet
    return latest


async def build_space_blackboard_snapshot(db: AsyncSession, space_id: str) -> SpaceBlackboardSnapshot:
    """从现有事务表派生空间共享黑板：团队委派卡 + 开放话题/在途任务实时进度 + 桌面共享成果文件。"""
    specialist_rows = (
        await db.execute(
            select(CollabSpaceAgent.agent_id, AgentConfig.name, AgentConfig.description, AgentConfig.delegation_card)
            .join(AgentConfig, AgentConfig.id == CollabSpaceAgent.agent_id)
            .where(
                CollabSpaceAgent.space_id == space_id,
                CollabSpaceAgent.removed_at.is_(None),
                CollabSpaceAgent.enabled.is_(True),
                CollabSpaceAgent.is_deleted == 0,
                AgentConfig.is_deleted == 0,
                AgentConfig.enabled.is_(True),
                AgentConfig.is_system_default.is_(False),
            )
        )
    ).all()
    agent_names: dict[int, str] = {int(aid): aname for aid, aname, _adesc, _dcard in specialist_rows}

    roster_lines: list[str] = [
        f"- kind=space_assistant | name={SPACE_ASSISTANT_NAME} | "
        "简介=通用群聊解答、共享文档分析整理、查询/修改/取消本群在途与排队任务"
        "（list_space_tasks/update_queued_space_task/cancel_space_task）、多智能体任务拆解派发与群定时任务管理"
    ]
    for aid, aname, adesc, dcard in specialist_rows:
        card = normalize_delegation_card(dcard)
        parts: list[str] = []
        if (adesc or "").strip():
            parts.append(f"简介={(adesc or '').strip()[:120]}")
        if card["when_to_use"]:
            parts.append(f"适用场景={card['when_to_use'][:140]}")
        if card["non_goals"]:
            parts.append(f"非职责={card['non_goals'][:100]}")
        if card["output_contract"]:
            parts.append(f"交付规范={card['output_contract'][:100]}")
        detail = " | ".join(parts) if parts else "专职智能体"
        roster_lines.append(f"- kind=specialist | agent_id={aid} | name={aname} | {detail}")

    open_sessions = await list_space_topic_sessions(
        db,
        space_id,
        include_archived=False,
        include_automations=False,
        limit=12,
    )
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.space_id == space_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                .limit(20)
            )
        ).all()
    )

    missing_agent_ids = sorted(
        {
            int(aid)
            for aid in [*(s.agent_id for s in open_sessions), *(r.agent_id for r in active_runs)]
            if aid is not None and int(aid) not in agent_names
        }
    )
    if missing_agent_ids:
        for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(missing_agent_ids)))).all():
            agent_names[int(aid)] = aname

    input_by_run_id: dict[str, str] = {}
    if active_runs:
        msg_rows = (
            await db.execute(
                select(AgentRunMessage.run_id, AgentRunMessage.content).where(
                    AgentRunMessage.run_id.in_([r.id for r in active_runs]),
                    AgentRunMessage.role == MessageRole.USER,
                    AgentRunMessage.is_deleted == 0,
                )
            )
        ).all()
        input_by_run_id = {str(rid): " ".join((content or "").strip().split())[:90] for rid, content in msg_rows}

    latest_msg_by_session = await _load_latest_message_snippets_by_sessions(db, space_id, [s.id for s in open_sessions])
    runs_by_session: dict[str, list[AgentRun]] = {}
    for r in active_runs:
        if r.session_id:
            runs_by_session.setdefault(r.session_id, []).append(r)

    session_title_by_id = {s.id: s.title for s in open_sessions}
    topic_lines: list[str] = []
    for s in open_sessions[:10]:
        owner_label = (
            f"{SPACE_ASSISTANT_NAME}(space_assistant)"
            if s.agent_id is None
            else f"{agent_names.get(s.agent_id, f'智能体#{s.agent_id}')}(agent_id={s.agent_id})"
        )
        s_runs = runs_by_session.get(s.id, [])
        if s_runs:
            head = s_runs[0]
            extra_q = len(s_runs) - 1
            state_label = f"{head.state}(+{extra_q}排队)" if extra_q > 0 else str(head.state)
            prompt_snip = input_by_run_id.get(head.id, "")
            plan_prog = _summarize_task_list_progress(head.task_list)
            active_detail = f' | 当前任务="{prompt_snip}"' if prompt_snip else ""
            if plan_prog:
                active_detail += f" [{plan_prog}]"
        else:
            state_label = "idle(空闲)"
            active_detail = ""
        latest_snip = latest_msg_by_session.get(s.id, "")
        latest_detail = f' | 最近进展="{latest_snip}"' if latest_snip else ""
        topic_lines.append(f"- session_id={s.id} | 归属={owner_label} | 状态={state_label} | 话题={s.title}{active_detail}{latest_detail}")

    in_flight_lines: list[str] = []
    for r in active_runs:
        actor_label = SPACE_ASSISTANT_NAME if r.agent_id is None else agent_names.get(r.agent_id, f"智能体#{r.agent_id}")
        prompt_snip = input_by_run_id.get(r.id, "")
        plan_prog = _summarize_task_list_progress(r.task_list)
        stitle = session_title_by_id.get(r.session_id or "", "")
        line = f'- run_id={r.id} | session_id={r.session_id} | 执行者={actor_label} | 状态={r.state}'
        if stitle:
            line += f" | 话题={stitle}"
        if prompt_snip:
            line += f' | 指令="{prompt_snip}"'
        if plan_prog:
            line += f" [{plan_prog}]"
        in_flight_lines.append(line)

    latest_files = list(
        (
            await db.scalars(
                select(CollabFile)
                .where(
                    CollabFile.space_id == space_id,
                    CollabFile.is_latest.is_(True),
                    CollabFile.removed_at.is_(None),
                    CollabFile.is_deleted == 0,
                )
                .order_by(CollabFile.create_time.desc(), CollabFile.id.desc())
                .limit(10)
            )
        ).all()
    )
    deliverable_lines: list[str] = []
    if latest_files:
        f_uids = sorted({int(f.producer_user_id) for f in latest_files if f.producer_user_id is not None})
        f_aids = sorted({int(f.producer_agent_id) for f in latest_files if f.producer_agent_id is not None and int(f.producer_agent_id) not in agent_names})
        f_unames = (
            {
                int(uid): (nick or uname or f"用户#{uid}").strip()
                for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(f_uids)))).all()
            }
            if f_uids
            else {}
        )
        if f_aids:
            for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(f_aids)))).all():
                agent_names[int(aid)] = aname
        for fitem in latest_files:
            if fitem.producer_agent_id is not None:
                producer = agent_names.get(int(fitem.producer_agent_id), f"智能体#{fitem.producer_agent_id}")
            elif fitem.source_type in (SpaceFileSource.AGENT_GENERATED.value, SpaceFileSource.AUTOMATION_GENERATED.value):
                producer = SPACE_ASSISTANT_NAME
            elif fitem.producer_user_id is not None:
                producer = f_unames.get(int(fitem.producer_user_id), f"用户#{fitem.producer_user_id}")
            else:
                producer = "系统"
            deliverable_lines.append(f"- {fitem.filename} (v{fitem.version_no}, 来源={producer})")

    return SpaceBlackboardSnapshot(
        roster_lines=tuple(roster_lines),
        topic_lines=tuple(topic_lines),
        in_flight_lines=tuple(in_flight_lines),
        deliverable_lines=tuple(deliverable_lines),
        latest_msg_by_session=latest_msg_by_session,
    )


async def build_peer_in_flight_blackboard_lines(
    db: AsyncSession,
    space_id: str,
    *,
    exclude_run_id: str,
) -> list[str]:
    """供空间运行上下文注入：返回同空间内除当前 run 外正在执行/排队/待审批的任务实时状态。"""
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.space_id == space_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != exclude_run_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                .limit(15)
            )
        ).all()
    )
    if not active_runs:
        return []
    agent_ids = sorted({int(r.agent_id) for r in active_runs if r.agent_id is not None})
    agent_names = (
        {int(aid): aname for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all()}
        if agent_ids
        else {}
    )
    open_sessions = await list_space_topic_sessions(db, space_id, include_archived=False, include_automations=False, limit=20)
    session_titles = {s.id: s.title for s in open_sessions}
    msg_rows = (
        await db.execute(
            select(AgentRunMessage.run_id, AgentRunMessage.content).where(
                AgentRunMessage.run_id.in_([r.id for r in active_runs]),
                AgentRunMessage.role == MessageRole.USER,
                AgentRunMessage.is_deleted == 0,
            )
        )
    ).all()
    input_by_run_id = {str(rid): " ".join((content or "").strip().split())[:90] for rid, content in msg_rows}

    lines: list[str] = []
    for r in active_runs:
        actor_label = SPACE_ASSISTANT_NAME if r.agent_id is None else agent_names.get(int(r.agent_id), f"智能体#{r.agent_id}")
        prompt_snip = input_by_run_id.get(r.id, "")
        plan_prog = _summarize_task_list_progress(r.task_list)
        stitle = session_titles.get(r.session_id or "", "")
        line = f"- run_id={r.id} | 执行者={actor_label} | 状态={r.state}"
        if stitle:
            line += f" | 话题={stitle}"
        if prompt_snip:
            line += f' | 指令="{prompt_snip}"'
        if plan_prog:
            line += f" [{plan_prog}]"
        lines.append(line)
    return lines


def should_skip_ambient_prefilter(
    content: str,
    mention_user_ids: Sequence[int] = (),
    *,
    has_artifacts: bool = False,
    replied_sender_type: str | None = None,
    prev_sender_type: str | None = None,
) -> bool:
    """基于 IM 协议结构与话轮邻接状态的 0-Token 预过滤（零业务关键词猜测、零字数魔法阈值）。

    1. 显式仅 @ 真人成员（无 @AI）：明确锁定真人受话人，AI 不抢话；
    2. 带有文件附件：不跳过，交给上下文路由模型结合附件与对话判断；
    3. 无附件且无任何文字/数字字符（空串、纯标点、纯 Emoji 表情回应）：直接静默；
    4. 无附件、未引用 AI、且上一条群消息非 AI 发言时，命中纯附和确认短语（收到/好的/+1 等）：静默；
       若上一条是 AI 发言（如 AI 刚提问确认），短确认词放行交由上下文路由模型判断续接。
    """
    if mention_user_ids:
        return True
    raw = (content or "").strip()
    if has_artifacts:
        return False
    if not raw or not any(ch.isalnum() for ch in raw):
        return True
    if (
        replied_sender_type not in (SpaceSenderType.AGENT.value, SpaceSenderType.AUTOMATION.value)
        and prev_sender_type != SpaceSenderType.AGENT.value
    ):
        normalized = "".join(ch.lower() for ch in raw if ch.isalnum() or ch == "+")
        if normalized in _BACKCHANNEL_EXACT:
            return True
    return False


async def resolve_space_router_model(
    db: AsyncSession,
    space: CollabSpace,
) -> tuple[ModelCatalog, ProviderConnection] | None:
    """按优先级解析空间路由决策模型：router_model_id -> SUMMARY -> default_model_id -> CHAT。"""
    if space.router_model_id is not None:
        model = await db.get(ModelCatalog, space.router_model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        if model is not None and provider is not None and check_model_eligibility(model, provider, requires_tools=False) is None:
            return model, provider

    summary_resolved = await resolve_default_model(db, ModelDefaultSlot.SUMMARY)
    if summary_resolved is not None:
        return summary_resolved

    if space.default_model_id is not None:
        model = await db.get(ModelCatalog, space.default_model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        if model is not None and provider is not None and check_model_eligibility(model, provider, requires_tools=False) is None:
            return model, provider

    return await resolve_default_model(db, ModelDefaultSlot.CHAT)


async def route_space_target_session(
    db: AsyncSession,
    space: CollabSpace,
    *,
    target_agent_id: int | None,
    target_name: str,
    creator_id: int,
    message_content: str,
    explicit_session_id: str | None = None,
    replied_msg: CollabMessage | None = None,
    fallback_model_id: int | None = None,
    redis_enabled: bool = False,
) -> tuple[SpaceTopicSessionSummary, bool, str]:
    """为单次目标唤醒选择或创建真实 AgentSession。

    返回 `(session_summary, allow_thread_queue, topic_title)`：
    - 显式 `session_id` 或引用同目标历史消息：复用该会话并允许同话题 FIFO 排队；
    - 无空闲开放话题时 0 延迟快速新建话题会话；
    - 存在空闲开放话题时通过轻量 PydanticAI 结构化决策判断续接还是并行新开。
    """
    if explicit_session_id:
        sess = await get_space_topic_session(db, space.id, explicit_session_id)
        if sess is None or sess.archived:
            raise CustomException(status_code=404, custom_code=10002, detail="指定的空间话题会话不存在或已归档")
        if sess.agent_id != target_agent_id:
            raise CustomException(status_code=409, custom_code=10005, detail="指定的话题会话不属于当前唤醒的智能体")
        return sess, True, sess.title

    if replied_msg is not None and replied_msg.session_id:
        sess = await get_space_topic_session(db, space.id, replied_msg.session_id)
        if sess is not None and not sess.archived and sess.automation_id is None and sess.agent_id == target_agent_id:
            return sess, True, sess.title

    open_sessions = await list_space_topic_sessions(
        db,
        space.id,
        agent_id=target_agent_id,
        filter_by_agent=True,
        include_archived=False,
        include_automations=False,
        limit=12,
    )
    if open_sessions:
        open_ids = [s.id for s in open_sessions]
        busy_ids = set(
            (
                await db.scalars(
                    select(AgentRun.session_id).where(
                        AgentRun.space_id == space.id,
                        AgentRun.session_id.in_(open_ids),
                        AgentRun.state.not_in(TERMINAL_STATES),
                        AgentRun.is_deleted == 0,
                    )
                )
            ).all()
        )
        idle_sessions = [s for s in open_sessions if s.id not in busy_ids]
    else:
        idle_sessions = []

    if not idle_sessions:
        title = _derive_topic_title(message_content, target_name)
        created = await create_space_topic_session(
            db,
            space_id=space.id,
            creator_id=creator_id,
            agent_id=target_agent_id,
            model_id=fallback_model_id,
            title=title,
        )
        return created, False, created.title

    idle_by_id = {s.id: s for s in idle_sessions}
    resolved_pair = await resolve_space_router_model(db, space)
    if resolved_pair is not None:
        router_model, router_provider = resolved_pair
        try:
            gateway_model = build_chat_model(
                router_model,
                router_provider,
                temperature=0.0,
                max_output_tokens=1024,
                thinking_mode=ModelThinkingMode(space.router_thinking_mode or ModelThinkingMode.DISABLED.value),
                redis_enabled=redis_enabled,
            )
            latest_by_sid = await _load_latest_message_snippets_by_sessions(db, space.id, [s.id for s in idle_sessions[:8]])
            recent_ctx_rows = list(
                reversed(
                    (
                        await db.scalars(
                            select(CollabMessage)
                            .where(
                                CollabMessage.space_id == space.id,
                                CollabMessage.withdrawn_at.is_(None),
                                CollabMessage.is_deleted == 0,
                            )
                            .order_by(CollabMessage.seq.desc())
                            .limit(6)
                        )
                    ).all()
                )
            )
            recent_ctx_text = "\n".join(f"[#{m.seq}]({m.sender_type}): {(m.content or '').strip()[:160]}" for m in recent_ctx_rows)
            latest_file_names = list(
                (
                    await db.scalars(
                        select(CollabFile.filename)
                        .where(
                            CollabFile.space_id == space.id,
                            CollabFile.is_latest.is_(True),
                            CollabFile.removed_at.is_(None),
                            CollabFile.is_deleted == 0,
                        )
                        .order_by(CollabFile.create_time.desc(), CollabFile.id.desc())
                        .limit(8)
                    )
                ).all()
            )
            candidates_text = "\n".join(
                f"- session_id={s.id} | title={s.title} | updated_at={s.updated_at.isoformat()}"
                + (f' | 最近进展="{latest_by_sid[s.id]}"' if s.id in latest_by_sid else "")
                for s in idle_sessions[:8]
            )
            custom_hint = f"\n空间自定义路由规则：\n{space.router_prompt.strip()}" if (space.router_prompt or "").strip() else ""
            instructions = (
                "你是协作空间的话题会话路由器。结合候选空闲话题的标题、最近进展与近期群聊上下文，判断用户新消息是否属于某个现有空闲话题的延续。"
                "如果明显是同一话题的追问、补充、修改或基于该话题产出物的后续操作，返回 action='continue' 并填对应 session_id；"
                "如果是独立新任务或新主题，返回 action='new' 并生成不超过 24 字的中文 topic_title。"
                f"{custom_hint}"
            )
            agent = Agent(model=gateway_model, output_type=TopicSessionRouteOut, instructions=instructions)
            files_block = f"\n桌面共享文件：{', '.join(latest_file_names)}" if latest_file_names else ""
            ctx_block = f"\n\n近期群聊上下文：\n{recent_ctx_text}" if recent_ctx_text else ""
            prompt = f"目标智能体：{target_name}{files_block}\n现有空闲话题：\n{candidates_text}{ctx_block}\n\n新消息：\n{message_content[:1500]}"
            result = await asyncio.wait_for(agent.run(prompt), timeout=_ROUTER_TIMEOUT_SECONDS)
            decision = result.output
            if decision.action == "continue" and decision.session_id and decision.session_id in idle_by_id:
                chosen = idle_by_id[decision.session_id]
                return chosen, True, chosen.title
            title = (decision.topic_title or "").strip()[:64] or _derive_topic_title(message_content, target_name)
            created = await create_space_topic_session(
                db,
                space_id=space.id,
                creator_id=creator_id,
                agent_id=target_agent_id,
                model_id=fallback_model_id,
                title=title,
            )
            return created, False, created.title
        except Exception as exc:
            logger.warning("协作空间话题路由模型调用失败，降级为新话题并行创建 space_id={}: {}", space.id, exc)

    title = _derive_topic_title(message_content, target_name)
    created = await create_space_topic_session(
        db,
        space_id=space.id,
        creator_id=creator_id,
        agent_id=target_agent_id,
        model_id=fallback_model_id,
        title=title,
    )
    return created, False, created.title


AmbientDispatchFn = Callable[
    [AsyncSession, CollabSpace, CollabMessage, list[AmbientTargetDecision]],
    Awaitable[list[AgentRun]],
]


async def evaluate_ambient_space_routing(
    db: AsyncSession,
    space_id: str,
    trigger_seq: int,
    *,
    dispatch_fn: AmbientDispatchFn,
    redis_enabled: bool = False,
    min_confidence: float = AMBIENT_DEFAULT_MIN_CONFIDENCE,
    decision_override: AmbientRouteOut | None = None,
) -> list[AgentRun]:
    """执行千问式智能感知路由评估：校验无更新消息防抖条件、构造结构化决策并在高置信度时派发任务。"""
    space = await db.scalar(select(CollabSpace).where(CollabSpace.id == space_id, CollabSpace.is_deleted == 0))
    if space is None or space.archived:
        return []
    if space.auto_respond_mode != SpaceAutoRespondMode.SMART_ASSIST.value:
        return []

    trigger_msg = await db.scalar(
        select(CollabMessage).where(
            CollabMessage.space_id == space_id,
            CollabMessage.seq == trigger_seq,
            CollabMessage.sender_type == SpaceSenderType.USER.value,
            CollabMessage.withdrawn_at.is_(None),
            CollabMessage.is_deleted == 0,
        )
    )
    if trigger_msg is None:
        return []

    # 无锁防抖校验：若在等待窗口内出现更新的人类发言，则由最新发言接管，本次安静退出
    newer_human_seq = await db.scalar(
        select(CollabMessage.seq)
        .where(
            CollabMessage.space_id == space_id,
            CollabMessage.sender_type == SpaceSenderType.USER.value,
            CollabMessage.seq > trigger_seq,
            CollabMessage.withdrawn_at.is_(None),
            CollabMessage.is_deleted == 0,
        )
        .limit(1)
    )
    if newer_human_seq is not None:
        return []

    # 幂等保护：若该消息已触发过运行则不再重复响应
    already_run = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.space_id == space_id,
            AgentRun.trigger_message_seq == trigger_seq,
            AgentRun.is_deleted == 0,
        )
        .limit(1)
    )
    if already_run is not None:
        return []

    mention_user_ids = [int(m["id"]) for m in (trigger_msg.mentions or ()) if isinstance(m, dict) and m.get("type") == "user" and isinstance(m.get("id"), int)]
    recent_msgs = list(
        reversed(
            (
                await db.scalars(
                    select(CollabMessage)
                    .where(
                        CollabMessage.space_id == space_id,
                        CollabMessage.seq <= trigger_seq,
                        CollabMessage.withdrawn_at.is_(None),
                        CollabMessage.is_deleted == 0,
                    )
                    .order_by(CollabMessage.seq.desc())
                    .limit(12)
                )
            ).all()
        )
    )
    prev_sender_type: str | None = recent_msgs[-2].sender_type if len(recent_msgs) >= 2 else None
    replied_sender_type: str | None = None
    if trigger_msg.reply_to_seq is not None:
        replied_in_window = next((m for m in recent_msgs if m.seq == trigger_msg.reply_to_seq), None)
        if replied_in_window is not None:
            replied_sender_type = replied_in_window.sender_type
        else:
            replied_sender_type = await db.scalar(
                select(CollabMessage.sender_type).where(
                    CollabMessage.space_id == space_id,
                    CollabMessage.seq == trigger_msg.reply_to_seq,
                    CollabMessage.is_deleted == 0,
                )
            )
    if decision_override is None and should_skip_ambient_prefilter(
        trigger_msg.content,
        mention_user_ids,
        has_artifacts=bool(trigger_msg.artifact_ids),
        replied_sender_type=replied_sender_type,
        prev_sender_type=prev_sender_type,
    ):
        return []

    if decision_override is not None:
        decision = decision_override
    else:
        resolved_pair = await resolve_space_router_model(db, space)
        if resolved_pair is None:
            return []
        router_model, router_provider = resolved_pair

        blackboard = await build_space_blackboard_snapshot(db, space_id)

        hist_user_ids = sorted({int(m.sender_user_id) for m in recent_msgs if m.sender_user_id is not None})
        hist_agent_ids = sorted({int(m.sender_agent_id) for m in recent_msgs if m.sender_agent_id is not None})
        user_name_map = (
            {
                int(uid): (nick or uname or f"用户#{uid}").strip()
                for uid, nick, uname in (await db.execute(select(Admin.id, Admin.nickname, Admin.username).where(Admin.id.in_(hist_user_ids)))).all()
            }
            if hist_user_ids
            else {}
        )
        agent_name_map = (
            {int(aid): aname for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(hist_agent_ids)))).all()}
            if hist_agent_ids
            else {}
        )
        history_lines: list[str] = []
        for m in recent_msgs:
            if m.sender_type == SpaceSenderType.USER.value:
                speaker = f"user:{user_name_map.get(int(m.sender_user_id), f'用户#{m.sender_user_id}') if m.sender_user_id is not None else '用户'}"
            elif m.sender_type == SpaceSenderType.AGENT.value:
                aname = SPACE_ASSISTANT_NAME if m.sender_agent_id is None else agent_name_map.get(int(m.sender_agent_id), f"智能体#{m.sender_agent_id}")
                speaker = f"agent:{aname}"
            else:
                speaker = str(m.sender_type)
            meta_tags: list[str] = []
            if m.reply_to_seq is not None:
                meta_tags.append(f"reply_to=#{m.reply_to_seq}")
            mentioned_users = [str(item.get("name") or item.get("id")) for item in (m.mentions or ()) if isinstance(item, dict) and item.get("type") == "user"]
            if mentioned_users:
                meta_tags.append(f"@真人:{','.join(mentioned_users)}")
            if m.artifact_ids:
                meta_tags.append(f"附带文件x{len(m.artifact_ids)}")
            tag_suffix = f" {' '.join(meta_tags)}" if meta_tags else ""
            history_lines.append(f"[#{m.seq}]({speaker}{tag_suffix}): {(m.content or '').strip()[:300]}")

        custom_hint = f"\n空间自定义路由提示词：\n{space.router_prompt.strip()}" if (space.router_prompt or "").strip() else ""
        space_ctx = f"\n空间背景：{space.context_prompt.strip()[:1000]}" if (space.context_prompt or "").strip() else ""
        instructions = (
            "你是多人协作空间的智能感知与任务黑板路由器。群成员在未显式 @ 智能体时发言，请结合【共享黑板】与【近期群聊时间线】判断是否介入及如何分配：\n"
            "1. 严格参考入驻智能体的简介、适用场景、非职责与交付规范选择最合适的目标；\n"
            "2. 先核对【开放话题与在途任务实时看板】：\n"
            "   - 若用户在询问在途/排队任务进度，或要求修改/取消排队或运行中的任务，路由给 kind='space_assistant'（群助手）；\n"
            "   - 若用户在追问某个空闲话题，或给同一个正在运行/排队中的话题补充约束条件，设为 session_action='continue' 并填对应 session_id（避免重复新开冲突任务）；\n"
            "   - 若属于独立新任务或新主题，设为 session_action='new' 并提炼 <= 24 字中文 topic_title；\n"
            "3. 若上一轮正是某个智能体提问确认或给出提议，而用户做出确认、选择或追问（如“好的”“可以”“按这个来”），返回 should_respond=true 并 continue 对应 session_id；\n"
            "4. 若只是真人同事之间的日常交流、工作同步、确认寒暄或无需 AI 介入的讨论，返回 should_respond=false。\n"
            "confidence 表示介入把握度（0~1），仅高把握时给 >= 0.75。"
            f"{space_ctx}{custom_hint}"
        )
        prompt = (
            "【共享黑板 · 入驻智能体与职责卡】\n" + "\n".join(blackboard.roster_lines) + "\n\n"
            "【共享黑板 · 开放话题与在途任务实时看板】\n" + ("\n".join(blackboard.topic_lines) if blackboard.topic_lines else "（当前无开放话题）") + "\n\n"
            "【共享黑板 · 桌面最新共享文件成果】\n" + ("\n".join(blackboard.deliverable_lines) if blackboard.deliverable_lines else "（暂无共享文件）") + "\n\n"
            "【近期群聊时间线】\n" + "\n".join(history_lines)
        )
        try:
            gateway_model = build_chat_model(
                router_model,
                router_provider,
                temperature=0.0,
                max_output_tokens=1024,
                thinking_mode=ModelThinkingMode(space.router_thinking_mode or ModelThinkingMode.DISABLED.value),
                redis_enabled=redis_enabled,
            )
            agent = Agent(model=gateway_model, output_type=AmbientRouteOut, instructions=instructions)
            result = await asyncio.wait_for(agent.run(prompt), timeout=_ROUTER_TIMEOUT_SECONDS)
            decision = result.output
        except Exception as exc:
            logger.warning("协作空间智能感知路由评估失败 space_id={} seq={}: {}", space_id, trigger_seq, exc)
            return []

    if not decision.should_respond or decision.confidence < min_confidence or not decision.targets:
        return []

    return await dispatch_fn(db, space, trigger_msg, list(decision.targets))


def schedule_ambient_space_routing(
    space_id: str,
    trigger_seq: int,
    *,
    dispatch_fn: AmbientDispatchFn,
    debounce_seconds: float = AMBIENT_DEFAULT_DEBOUNCE_SECONDS,
    redis_enabled: bool = False,
    min_confidence: float = AMBIENT_DEFAULT_MIN_CONFIDENCE,
) -> asyncio.Task[None] | None:
    """在后台异步调度无锁防抖的智能感知评估，确保人类发言接口 0 额外延迟。"""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return None

    async def _runner() -> None:
        try:
            if debounce_seconds > 0:
                await asyncio.sleep(debounce_seconds)
            async with AsyncSessionLocal() as db:
                await evaluate_ambient_space_routing(
                    db,
                    space_id,
                    trigger_seq,
                    dispatch_fn=dispatch_fn,
                    redis_enabled=redis_enabled,
                    min_confidence=min_confidence,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("协作空间后台智能感知任务异常 space_id={} seq={}: {}", space_id, trigger_seq, exc)

    task = loop.create_task(_runner())
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_TASKS.discard)
    return task
