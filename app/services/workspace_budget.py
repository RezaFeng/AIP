# -*- coding: utf-8 -*-
# @Time    : 2026-12-03 14:18:00
# @Author  : yangyuexiong
# @File    : workspace_budget.py

"""为路由、成员运行和汇总提供基于预留与按实结算的持久化模型额度。"""

from decimal import Decimal, ROUND_UP
from uuid import uuid4

from sqlalchemy import case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.settings import WorkspaceSettings
from app.models.model_catalog import ModelCatalog
from app.models.workspace_thread import WorkspaceBudgetReservation, WorkspaceThread, WorkspaceTurnBudget

RESERVATION_PENDING = "pending"
RESERVATION_SETTLED = "settled"
RESERVATION_FINALIZED = "finalized"
_COST_QUANT = Decimal("0.000000000001")


class WorkspaceBudgetExceeded(Exception):
    """整轮额度已耗尽，或当前模型缺少计算限额所需的配置。"""


def extract_message_usage(message: object) -> tuple[int | None, int | None, int | None]:
    """从单条模型响应消息提取可计价的 Token 用量三元组。"""
    usage = getattr(message, "usage_metadata", None)
    if not isinstance(usage, dict):
        return None, None, None
    input_tokens = usage.get("input_tokens")
    output_tokens = usage.get("output_tokens")
    reported_total = usage.get("total_tokens")
    valid_input = input_tokens if type(input_tokens) is int and input_tokens >= 0 else None
    valid_output = output_tokens if type(output_tokens) is int and output_tokens >= 0 else None
    combined = (valid_input + valid_output) if (valid_input is not None and valid_output is not None) else None
    total = (
        max(reported_total, combined)
        if type(reported_total) is int and reported_total >= 0 and combined is not None
        else (reported_total if type(reported_total) is int and reported_total >= 0 else combined)
    )
    if total is None:
        return None, None, None
    if combined is not None and total > combined:
        return total, None, None
    return total, valid_input, valid_output


async def initialize_workspace_budget(
    db: AsyncSession,
    thread_id: str,
    turn: int,
    *,
    before_claim: bool = False,
    settings: WorkspaceSettings | None = None,
) -> bool:
    """持有主对话写锁时初始化预算，路由阶段先校验当前版本再锁定。"""
    if before_claim:
        locked = await db.execute(
            update(WorkspaceThread)
            .where(WorkspaceThread.id == thread_id, WorkspaceThread.version == turn, WorkspaceThread.is_deleted == 0, WorkspaceThread.archived.is_(False))
            .values(updated_at=WorkspaceThread.updated_at)
            .execution_options(synchronize_session=False),
        )
        if not locked.rowcount:
            return False
    if await db.get(WorkspaceTurnBudget, (thread_id, turn)) is None:
        active = settings or WorkspaceSettings()
        db.add(
            WorkspaceTurnBudget(
                thread_id=thread_id,
                turn=turn,
                max_calls=active.max_model_calls,
                max_routing_calls=active.max_routing_calls,
                max_tokens=active.max_reserved_tokens,
                max_cost=active.max_reserved_cost,
                currency=active.budget_currency,
            ),
        )
        await db.flush()
    return True


def _estimate_reservation_usage(
    budget: WorkspaceTurnBudget,
    model: ModelCatalog | None,
    *,
    estimated_input_tokens: int | None,
    max_output_tokens: int | None,
    default_max_output_tokens: int | None = None,
) -> tuple[int, Decimal]:
    """按输入估算值与输出上限预留合理额度，缺失估算与窗口时回退保守失败。"""
    window = model.context_window if model is not None else None
    if not window and estimated_input_tokens is None and (budget.max_tokens is not None or budget.max_cost is not None):
        raise WorkspaceBudgetExceeded("模型缺少可用于整轮预算的上下文窗口")
    default_out = default_max_output_tokens if default_max_output_tokens is not None else WorkspaceSettings().default_max_output_tokens
    raw_output = max_output_tokens if max_output_tokens is not None and max_output_tokens > 0 else default_out
    est_output = min(raw_output, window) if window else raw_output
    if estimated_input_tokens is not None and estimated_input_tokens >= 0:
        est_input = min(estimated_input_tokens, window) if window else estimated_input_tokens
    else:
        est_input = window or 0
    cost = Decimal(0)
    if (
        model is not None
        and model.price_currency == budget.currency
        and model.input_price is not None
        and model.output_price is not None
    ):
        cost = ((Decimal(est_input) * model.input_price + Decimal(est_output) * model.output_price) / 1_000_000).quantize(
            _COST_QUANT,
            rounding=ROUND_UP,
        )
    elif budget.max_cost is not None:
        raise WorkspaceBudgetExceeded("模型缺少可用于整轮预算的同币种价格")
    return est_input + est_output, cost


async def reserve_workspace_model(
    db: AsyncSession,
    identity: tuple[str, int],
    model: ModelCatalog | None,
    *,
    routing: bool = False,
    estimated_input_tokens: int | None = None,
    max_output_tokens: int | None = None,
    run_id: str | None = None,
    reservation_id: str | None = None,
    call_scope: str | None = None,
    default_max_output_tokens: int | None = None,
) -> str | None:
    """按估算上界预留额度并写入待结算流水，返回用于后续结算退还的流水 ID。"""
    budget = await db.get(WorkspaceTurnBudget, identity)
    if budget is None:
        if routing:
            raise WorkspaceBudgetExceeded("工作区路由额度不可用")
        return None
    tokens, cost = _estimate_reservation_usage(
        budget,
        model,
        estimated_input_tokens=estimated_input_tokens,
        max_output_tokens=max_output_tokens,
        default_max_output_tokens=default_max_output_tokens,
    )
    reserved_cost = WorkspaceTurnBudget.reserved_cost + cost
    if db.bind.dialect.name == "sqlite":
        reserved_cost = func.round(reserved_cost, 12)
    conditions = [
        WorkspaceTurnBudget.thread_id == identity[0],
        WorkspaceTurnBudget.turn == identity[1],
        or_(WorkspaceTurnBudget.max_tokens.is_(None), WorkspaceTurnBudget.reserved_tokens + tokens <= WorkspaceTurnBudget.max_tokens),
        or_(WorkspaceTurnBudget.max_cost.is_(None), reserved_cost <= WorkspaceTurnBudget.max_cost),
    ]
    if routing:
        conditions.extend([
            WorkspaceTurnBudget.routing_calls < WorkspaceTurnBudget.max_routing_calls,
            select(WorkspaceThread.id)
            .where(
                WorkspaceThread.id == identity[0],
                WorkspaceThread.version == identity[1],
                WorkspaceThread.is_deleted == 0,
                WorkspaceThread.archived.is_(False),
            )
            .exists(),
        ])
        values = {
            "routing_calls": WorkspaceTurnBudget.routing_calls + 1,
            "reserved_tokens": WorkspaceTurnBudget.reserved_tokens + tokens,
            "reserved_cost": reserved_cost,
        }
    else:
        conditions.append(WorkspaceTurnBudget.calls < WorkspaceTurnBudget.max_calls)
        values = {
            "calls": WorkspaceTurnBudget.calls + 1,
            "reserved_tokens": WorkspaceTurnBudget.reserved_tokens + tokens,
            "reserved_cost": reserved_cost,
        }
    reserved = await db.execute(
        update(WorkspaceTurnBudget)
        .where(*conditions)
        .values(**values)
        .execution_options(synchronize_session=False),
    )
    if not reserved.rowcount:
        raise WorkspaceBudgetExceeded("工作区整轮模型额度已用完或轮次已更新")
    res_id = reservation_id or f"direct:{uuid4()}"
    db.add(
        WorkspaceBudgetReservation(
            id=res_id,
            thread_id=identity[0],
            turn=identity[1],
            run_id=run_id,
            call_scope=call_scope or ("routing" if routing else "member"),
            state=RESERVATION_PENDING,
            reserved_tokens=tokens,
            reserved_cost=cost,
        ),
    )
    await db.flush()
    return res_id


async def settle_workspace_model(
    db: AsyncSession,
    reservation_id: str | None,
    model: ModelCatalog | None,
    *,
    total_tokens: int | None,
    input_tokens: int | None,
    output_tokens: int | None,
) -> None:
    """按上游实际用量幂等结算单次预留并退还多余额度；缺失用量时收敛为保守定账。"""
    if not reservation_id:
        return
    reservation = await db.get(WorkspaceBudgetReservation, reservation_id)
    if reservation is None or reservation.state != RESERVATION_PENDING:
        return
    combined = (
        input_tokens + output_tokens
        if type(input_tokens) is int and input_tokens >= 0 and type(output_tokens) is int and output_tokens >= 0
        else None
    )
    actual_tokens = total_tokens if type(total_tokens) is int and total_tokens >= 0 else combined
    if actual_tokens is None:
        await db.execute(
            update(WorkspaceBudgetReservation)
            .where(WorkspaceBudgetReservation.id == reservation_id, WorkspaceBudgetReservation.state == RESERVATION_PENDING)
            .values(state=RESERVATION_FINALIZED)
            .execution_options(synchronize_session=False),
        )
        return
    budget = await db.get(WorkspaceTurnBudget, (reservation.thread_id, reservation.turn))
    if budget is None:
        return
    actual_cost = reservation.reserved_cost
    if (
        input_tokens is not None
        and output_tokens is not None
        and model is not None
        and model.price_currency == budget.currency
        and model.input_price is not None
        and model.output_price is not None
    ):
        actual_cost = ((Decimal(input_tokens) * model.input_price + Decimal(output_tokens) * model.output_price) / 1_000_000).quantize(
            _COST_QUANT,
            rounding=ROUND_UP,
        )
    claimed = await db.execute(
        update(WorkspaceBudgetReservation)
        .where(WorkspaceBudgetReservation.id == reservation_id, WorkspaceBudgetReservation.state == RESERVATION_PENDING)
        .values(
            state=RESERVATION_SETTLED,
            actual_tokens=actual_tokens,
            actual_cost=actual_cost,
        )
        .execution_options(synchronize_session=False),
    )
    if not claimed.rowcount:
        return
    token_delta = actual_tokens - reservation.reserved_tokens
    cost_delta = actual_cost - reservation.reserved_cost
    next_tokens = WorkspaceTurnBudget.reserved_tokens + token_delta
    next_cost = WorkspaceTurnBudget.reserved_cost + cost_delta
    if db.bind.dialect.name == "sqlite":
        next_cost = func.round(next_cost, 12)
    await db.execute(
        update(WorkspaceTurnBudget)
        .where(WorkspaceTurnBudget.thread_id == reservation.thread_id, WorkspaceTurnBudget.turn == reservation.turn)
        .values(
            reserved_tokens=case((next_tokens < 0, 0), else_=next_tokens),
            reserved_cost=case((next_cost < 0, Decimal(0)), else_=next_cost),
        )
        .execution_options(synchronize_session=False),
    )


async def finalize_run_workspace_reservations(db: AsyncSession, run_id: str) -> None:
    """运行终止时收敛尚未结算的预留流水，保持保守预留额度不变。"""
    await db.execute(
        update(WorkspaceBudgetReservation)
        .where(WorkspaceBudgetReservation.run_id == run_id, WorkspaceBudgetReservation.state == RESERVATION_PENDING)
        .values(state=RESERVATION_FINALIZED)
        .execution_options(synchronize_session=False),
    )
