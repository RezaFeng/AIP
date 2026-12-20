# -*- coding: utf-8 -*-
"""将 yp_agent_run.root_budget_state JSON 账本列替换为规范化根预算整型列。

Revision ID: 021
Revises: 020
Create Date: 2026-12-20 23:45:00
"""

from collections.abc import Mapping, Sequence
import json
from typing import Any

from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls

revision: str = "021"
down_revision: str | Sequence[str] | None = "020"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_RUN_TABLE = "yp_agent_run"

_NEW_COLUMNS: tuple[tuple[str, sa.types.TypeEngine[Any], bool, str | None, str], ...] = (
    ("root_max_total_actions", sa.Integer(), True, None, "根任务累计动作上限（含工具与子代理派发；空值表示不设限）"),
    ("root_max_model_calls", sa.Integer(), True, None, "根任务累计模型调用次数上限（空值表示不设限）"),
    ("root_max_total_tokens", sa.BigInteger(), True, None, "根任务累计 Token 预算上限（空值表示不设限）"),
    ("root_max_pending_unknown_model_ops", sa.Integer(), True, None, "根任务待核对 UNKNOWN 模型调用数量背压上限（空值采用系统默认）"),
    ("root_settled_actions", sa.Integer(), False, "0", "根任务已结算动作总数（含工具与子代理派发）"),
    ("root_settled_subagent_spawns", sa.Integer(), False, "0", "根任务已结算子代理派发次数"),
    ("root_settled_model_calls", sa.Integer(), False, "0", "根任务已结算模型调用次数"),
    ("root_settled_total_tokens", sa.BigInteger(), False, "0", "根任务已结算总 Token 数"),
    ("root_settled_steps", sa.Integer(), False, "0", "根任务已结算推理步骤数"),
    ("root_reserved_actions", sa.Integer(), False, "0", "根任务在途预留动作数"),
    ("root_reserved_model_calls", sa.Integer(), False, "0", "根任务在途预留模型调用次数"),
    ("root_reserved_tokens", sa.BigInteger(), False, "0", "根任务在途预留 Token 数"),
    ("root_unknown_actions", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 动作数"),
    ("root_unknown_model_calls", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 模型调用次数"),
    ("root_unknown_tokens", sa.BigInteger(), False, "0", "根任务待核对 UNKNOWN 模型调用预留 Token 数"),
    ("root_unknown_model_ops_count", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 模型调用笔数"),
    ("root_written_off_model_calls", sa.Integer(), False, "0", "根任务已人工核销的模型调用次数"),
    ("root_written_off_tokens", sa.BigInteger(), False, "0", "根任务已人工核销的 Token 数"),
    ("root_budget_version", sa.Integer(), False, "0", "根任务预算账本并发更新版本号（与运行业务 version 解耦）"),
)


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(col["name"] == column_name for col in inspector.get_columns(table_name))


def _pos_int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 1 else None


def _nonneg_int(value: Any) -> int:
    if isinstance(value, bool) or value is None:
        return 0
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return 0
    return parsed if parsed > 0 else 0


def _sum_map(raw: Any) -> int:
    if not isinstance(raw, Mapping):
        return 0
    return sum(_nonneg_int(v) for v in raw.values())


def _extract_columns(raw_state: Any) -> dict[str, int | None] | None:
    if isinstance(raw_state, str):
        try:
            raw_state = json.loads(raw_state)
        except ValueError:
            return None
    if not isinstance(raw_state, Mapping):
        return None
    unk_ops = raw_state.get("unknown_model_ops")
    unk_map = unk_ops if isinstance(unk_ops, Mapping) else {}
    hot_unk_calls = sum(_nonneg_int(v.get("calls")) for v in unk_map.values() if isinstance(v, Mapping))
    hot_unk_tokens = sum(_nonneg_int(v.get("reserved_tokens")) for v in unk_map.values() if isinstance(v, Mapping))
    hot_unk_count = sum(1 for v in unk_map.values() if isinstance(v, Mapping))
    return {
        "root_max_total_actions": _pos_int_or_none(raw_state.get("max_total_actions")),
        "root_max_model_calls": _pos_int_or_none(raw_state.get("max_model_calls")),
        "root_max_total_tokens": _pos_int_or_none(raw_state.get("max_total_tokens")),
        "root_max_pending_unknown_model_ops": _pos_int_or_none(raw_state.get("max_pending_unknown_model_ops")),
        "root_settled_actions": _nonneg_int(raw_state.get("settled_actions")),
        "root_settled_subagent_spawns": max(
            _nonneg_int(raw_state.get("settled_subagent_spawns_count")),
            _nonneg_int(raw_state.get("settled_subagent_spawns")),
        ),
        "root_settled_model_calls": _nonneg_int(raw_state.get("settled_model_calls")),
        "root_settled_total_tokens": _nonneg_int(raw_state.get("settled_total_tokens")),
        "root_settled_steps": _nonneg_int(raw_state.get("settled_steps")),
        "root_reserved_actions": _sum_map(raw_state.get("reserved_by_action")),
        "root_reserved_model_calls": _sum_map(raw_state.get("reserved_model_calls_by_op")),
        "root_reserved_tokens": _sum_map(raw_state.get("reserved_tokens_by_op")),
        "root_unknown_actions": _sum_map(raw_state.get("unknown_pending_by_action")),
        "root_unknown_model_calls": hot_unk_calls + _nonneg_int(raw_state.get("spilled_unknown_model_calls")),
        "root_unknown_tokens": hot_unk_tokens + _nonneg_int(raw_state.get("spilled_unknown_model_tokens")),
        "root_unknown_model_ops_count": hot_unk_count + _nonneg_int(raw_state.get("spilled_unknown_model_ops_count")),
        "root_written_off_model_calls": _nonneg_int(raw_state.get("written_off_model_calls")),
        "root_written_off_tokens": _nonneg_int(raw_state.get("written_off_total_tokens")),
    }


def upgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    missing_cols = [spec for spec in _NEW_COLUMNS if not _has_column(bind, _RUN_TABLE, spec[0])]
    if missing_cols:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            for name, col_type, nullable, server_default, comment in missing_cols:
                batch_op.add_column(
                    sa.Column(
                        name,
                        col_type,
                        nullable=nullable,
                        server_default=server_default,
                        comment=comment,
                    )
                )

    if _has_column(bind, _RUN_TABLE, "root_budget_state"):
        rows = bind.execute(
            sa.text(f"SELECT id, root_budget_state FROM {_RUN_TABLE} WHERE root_budget_state IS NOT NULL")
        ).all()
        col_names = [spec[0] for spec in _NEW_COLUMNS if spec[0] != "root_budget_version"]
        set_clause = ", ".join(f"{name} = :{name}" for name in col_names)
        update_stmt = sa.text(f"UPDATE {_RUN_TABLE} SET {set_clause} WHERE id = :id")
        for run_id, raw_state in rows:
            values = _extract_columns(raw_state)
            if values is None:
                continue
            values_with_id: dict[str, Any] = {"id": run_id, **values}
            bind.execute(update_stmt, values_with_id)

        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            batch_op.drop_column("root_budget_state")


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    if not _has_column(bind, _RUN_TABLE, "root_budget_state"):
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "root_budget_state",
                    sa.JSON(none_as_null=True),
                    nullable=True,
                    comment="根任务跨尝试累计预算账本快照（settled/reserved/unknown_pending/settled_actions）",
                )
            )

    present_cols = [spec[0] for spec in _NEW_COLUMNS if _has_column(bind, _RUN_TABLE, spec[0])]
    if present_cols and _has_column(bind, _RUN_TABLE, "root_budget_state"):
        select_cols = ", ".join(present_cols)
        rows = bind.execute(
            sa.text(f"SELECT id, parent_run_id, {select_cols} FROM {_RUN_TABLE}")
        ).all()
        update_stmt = sa.text(f"UPDATE {_RUN_TABLE} SET root_budget_state = :state WHERE id = :id")
        for row in rows:
            row_map = row._mapping
            if row_map["parent_run_id"] is not None:
                continue
            payload = {
                "v": 4,
                "max_total_actions": row_map.get("root_max_total_actions"),
                "max_total_actions_source": "unlimited" if row_map.get("root_max_total_actions") is None else "explicit",
                "max_model_calls": row_map.get("root_max_model_calls"),
                "max_total_tokens": row_map.get("root_max_total_tokens"),
                "max_pending_unknown_model_ops": row_map.get("root_max_pending_unknown_model_ops"),
                "settled_actions": int(row_map.get("root_settled_actions") or 0),
                "settled_subagent_spawns": int(row_map.get("root_settled_subagent_spawns") or 0),
                "settled_subagent_spawns_count": int(row_map.get("root_settled_subagent_spawns") or 0),
                "settled_model_calls": int(row_map.get("root_settled_model_calls") or 0),
                "settled_total_tokens": int(row_map.get("root_settled_total_tokens") or 0),
                "settled_steps": int(row_map.get("root_settled_steps") or 0),
                "written_off_model_calls": int(row_map.get("root_written_off_model_calls") or 0),
                "written_off_total_tokens": int(row_map.get("root_written_off_tokens") or 0),
            }
            bind.execute(update_stmt, {"id": row_map["id"], "state": json.dumps(payload, ensure_ascii=False)})

    if present_cols:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            for name in reversed(present_cols):
                batch_op.drop_column(name)
