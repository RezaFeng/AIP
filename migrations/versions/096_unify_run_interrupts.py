# -*- coding: utf-8 -*-

"""统一 yp_run_approval 为 yp_run_interrupt，并将 waiting_for_approval 状态迁移为 interrupted。"""

import sqlalchemy as sa
from alembic import op

revision = "096"
down_revision = "095"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """创建 yp_run_interrupt 并迁移历史审批与运行状态数据。"""
    op.create_table(
        "yp_run_interrupt",
        sa.Column("id", sa.String(36), primary_key=True, comment="中断请求 ID"),
        sa.Column("run_id", sa.String(36), nullable=False, comment="所属运行 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="中断所属用户 ID"),
        sa.Column("checkpoint_id", sa.String(128), nullable=False, comment="中断对应的检查点 ID"),
        sa.Column("graph_interrupt_id", sa.String(128), nullable=True, comment="LangGraph 原生中断 ID"),
        sa.Column("ag_ui_run_id", sa.String(128), nullable=True, comment="中断恢复请求的新 AG-UI 协议运行 ID"),
        sa.Column("kind", sa.String(24), nullable=False, server_default="tool_approval", comment="中断类型"),
        sa.Column("payload", sa.JSON(), nullable=False, comment="按中断类型存储的结构化上下文载荷"),
        sa.Column("resolution", sa.JSON(), nullable=True, comment="用户提交的结构化处置结果"),
        sa.Column("state", sa.String(16), nullable=False, comment="中断状态：pending、resolved、cancelled 或 expired"),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True, comment="中断到期时间，空值表示等待用户决定"),
        sa.Column("resolved_by", sa.Integer(), nullable=True, comment="作出处置决定的用户 ID"),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True, comment="中断处置时间"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.UniqueConstraint("run_id", "checkpoint_id", name="uq_yp_run_interrupt_run_checkpoint"),
        comment="运行人工中断请求表",
    )
    op.create_index("ix_yp_run_interrupt_run_id", "yp_run_interrupt", ["run_id"])
    op.create_index("ix_yp_run_interrupt_owner_id", "yp_run_interrupt", ["owner_id"])

    approvals = sa.table(
        "yp_run_approval",
        sa.column("id", sa.String()),
        sa.column("run_id", sa.String()),
        sa.column("owner_id", sa.Integer()),
        sa.column("checkpoint_id", sa.String()),
        sa.column("ag_ui_run_id", sa.String()),
        sa.column("actions", sa.JSON(none_as_null=True)),
        sa.column("state", sa.String()),
        sa.column("decision", sa.String()),
        sa.column("decisions", sa.JSON(none_as_null=True)),
        sa.column("expires_at", sa.String()),
        sa.column("decided_by", sa.Integer()),
        sa.column("decided_at", sa.String()),
        sa.column("scope", sa.String()),
        sa.column("create_time", sa.String()),
        sa.column("update_time", sa.String()),
        sa.column("create_timestamp", sa.BigInteger()),
        sa.column("update_timestamp", sa.BigInteger()),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    interrupts = sa.table(
        "yp_run_interrupt",
        sa.column("id", sa.String()),
        sa.column("run_id", sa.String()),
        sa.column("owner_id", sa.Integer()),
        sa.column("checkpoint_id", sa.String()),
        sa.column("graph_interrupt_id", sa.String()),
        sa.column("ag_ui_run_id", sa.String()),
        sa.column("kind", sa.String()),
        sa.column("payload", sa.JSON(none_as_null=True)),
        sa.column("resolution", sa.JSON(none_as_null=True)),
        sa.column("state", sa.String()),
        sa.column("expires_at", sa.String()),
        sa.column("resolved_by", sa.Integer()),
        sa.column("resolved_at", sa.String()),
        sa.column("create_time", sa.String()),
        sa.column("update_time", sa.String()),
        sa.column("create_timestamp", sa.BigInteger()),
        sa.column("update_timestamp", sa.BigInteger()),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    conn = op.get_bind()
    rows = conn.execute(sa.select(approvals)).mappings().all()
    if rows:
        to_insert = []
        for row in rows:
            raw_state = row["state"]
            new_state = "resolved" if raw_state == "approved" else "cancelled" if raw_state == "rejected" else raw_state
            resolution = None
            if (
                row["decision"] is not None
                or row["decisions"] is not None
                or (row["scope"] and row["scope"] != "once")
                or raw_state in {"approved", "resolved", "rejected"}
            ):
                resolution = {
                    "decision": row["decision"],
                    "decisions": row["decisions"],
                    "scope": row["scope"] or "once",
                }
            to_insert.append(
                {
                    "id": row["id"],
                    "run_id": row["run_id"],
                    "owner_id": row["owner_id"],
                    "checkpoint_id": row["checkpoint_id"],
                    "graph_interrupt_id": None,
                    "ag_ui_run_id": row["ag_ui_run_id"],
                    "kind": "tool_approval",
                    "payload": {"actions": row["actions"] or []},
                    "resolution": resolution,
                    "state": new_state,
                    "expires_at": row["expires_at"],
                    "resolved_by": row["decided_by"],
                    "resolved_at": row["decided_at"],
                    "create_time": row["create_time"],
                    "update_time": row["update_time"],
                    "create_timestamp": row["create_timestamp"],
                    "update_timestamp": row["update_timestamp"],
                    "is_deleted": row["is_deleted"],
                    "status": row["status"],
                }
            )
        op.bulk_insert(interrupts, to_insert)

    runs = sa.table("yp_agent_run", sa.column("state", sa.String()), sa.column("failure_code", sa.String()))
    events = sa.table("yp_agent_run_event", sa.column("state", sa.String()), sa.column("failure_code", sa.String()))
    op.execute(runs.update().where(runs.c.state == "waiting_for_approval").values(state="interrupted"))
    op.execute(runs.update().where(runs.c.failure_code == "approval_rejected").values(failure_code="interrupt_cancelled"))
    op.execute(runs.update().where(runs.c.failure_code == "approval_expired").values(failure_code="interrupt_expired"))
    op.execute(events.update().where(events.c.state == "waiting_for_approval").values(state="interrupted"))
    op.execute(events.update().where(events.c.failure_code == "approval_rejected").values(failure_code="interrupt_cancelled"))
    op.execute(events.update().where(events.c.failure_code == "approval_expired").values(failure_code="interrupt_expired"))

    op.drop_index("ix_yp_run_approval_owner_id", table_name="yp_run_approval")
    op.drop_index("ix_yp_run_approval_run_id", table_name="yp_run_approval")
    op.drop_table("yp_run_approval")


def downgrade() -> None:
    """恢复 yp_run_approval 表及 waiting_for_approval 状态契约。"""
    op.create_table(
        "yp_run_approval",
        sa.Column("id", sa.String(36), primary_key=True, comment="审批请求 ID"),
        sa.Column("run_id", sa.String(36), nullable=False, comment="所属运行 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="审批所属用户 ID"),
        sa.Column("checkpoint_id", sa.String(128), nullable=False, comment="审批中断对应的检查点 ID"),
        sa.Column("ag_ui_run_id", sa.String(128), nullable=True, comment="审批恢复协议运行 ID"),
        sa.Column("actions", sa.JSON(), nullable=False, comment="待审批工具名与参数摘要列表"),
        sa.Column("state", sa.String(16), nullable=False, comment="审批状态：pending、approved、resolved、rejected、expired 或 cancelled"),
        sa.Column("decision", sa.String(24), nullable=True, comment="显式审批动作；空值兼容旧请求"),
        sa.Column("decisions", sa.JSON(), nullable=True, comment="按动作顺序保存批准或拒绝，恢复时逐项绑定"),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True, comment="审批到期时间，空值表示等待用户决定"),
        sa.Column("decided_by", sa.Integer(), nullable=True, comment="作出审批决定的用户 ID"),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True, comment="审批决定时间"),
        sa.Column("scope", sa.String(16), nullable=False, server_default="once", comment="本次决定附带的会话放行范围"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.UniqueConstraint("run_id", "checkpoint_id", name="uq_yp_run_approval_run_checkpoint"),
        comment="运行人工审批请求表",
    )
    op.create_index("ix_yp_run_approval_run_id", "yp_run_approval", ["run_id"])
    op.create_index("ix_yp_run_approval_owner_id", "yp_run_approval", ["owner_id"])

    interrupts = sa.table(
        "yp_run_interrupt",
        sa.column("id", sa.String()),
        sa.column("run_id", sa.String()),
        sa.column("owner_id", sa.Integer()),
        sa.column("checkpoint_id", sa.String()),
        sa.column("ag_ui_run_id", sa.String()),
        sa.column("kind", sa.String()),
        sa.column("payload", sa.JSON(none_as_null=True)),
        sa.column("resolution", sa.JSON(none_as_null=True)),
        sa.column("state", sa.String()),
        sa.column("expires_at", sa.String()),
        sa.column("resolved_by", sa.Integer()),
        sa.column("resolved_at", sa.String()),
        sa.column("create_time", sa.String()),
        sa.column("update_time", sa.String()),
        sa.column("create_timestamp", sa.BigInteger()),
        sa.column("update_timestamp", sa.BigInteger()),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    approvals = sa.table(
        "yp_run_approval",
        sa.column("id", sa.String()),
        sa.column("run_id", sa.String()),
        sa.column("owner_id", sa.Integer()),
        sa.column("checkpoint_id", sa.String()),
        sa.column("ag_ui_run_id", sa.String()),
        sa.column("actions", sa.JSON(none_as_null=True)),
        sa.column("state", sa.String()),
        sa.column("decision", sa.String()),
        sa.column("decisions", sa.JSON(none_as_null=True)),
        sa.column("expires_at", sa.String()),
        sa.column("decided_by", sa.Integer()),
        sa.column("decided_at", sa.String()),
        sa.column("scope", sa.String()),
        sa.column("create_time", sa.String()),
        sa.column("update_time", sa.String()),
        sa.column("create_timestamp", sa.BigInteger()),
        sa.column("update_timestamp", sa.BigInteger()),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    conn = op.get_bind()
    rows = conn.execute(sa.select(interrupts)).mappings().all()
    if rows:
        to_restore = []
        for row in rows:
            if row["kind"] != "tool_approval":
                continue
            payload = row["payload"] or {}
            resolution = row["resolution"] or {}
            decision = resolution.get("decision")
            decisions = resolution.get("decisions")
            scope = resolution.get("scope") or "once"
            state = row["state"]
            if state == "resolved" and decision == "approve":
                state = "approved"
            elif state == "cancelled" and (decision in {"reject", "stop"} or (row["resolution"] is not None and decision is None)):
                state = "rejected"
            to_restore.append(
                {
                    "id": row["id"],
                    "run_id": row["run_id"],
                    "owner_id": row["owner_id"],
                    "checkpoint_id": row["checkpoint_id"],
                    "ag_ui_run_id": row["ag_ui_run_id"],
                    "actions": payload.get("actions") or [],
                    "state": state,
                    "decision": decision,
                    "decisions": decisions,
                    "expires_at": row["expires_at"],
                    "decided_by": row["resolved_by"],
                    "decided_at": row["resolved_at"],
                    "scope": scope,
                    "create_time": row["create_time"],
                    "update_time": row["update_time"],
                    "create_timestamp": row["create_timestamp"],
                    "update_timestamp": row["update_timestamp"],
                    "is_deleted": row["is_deleted"],
                    "status": row["status"],
                }
            )
        if to_restore:
            op.bulk_insert(approvals, to_restore)

    runs = sa.table("yp_agent_run", sa.column("state", sa.String()), sa.column("failure_code", sa.String()))
    events = sa.table("yp_agent_run_event", sa.column("state", sa.String()), sa.column("failure_code", sa.String()))
    op.execute(runs.update().where(runs.c.state == "interrupted").values(state="waiting_for_approval"))
    op.execute(runs.update().where(runs.c.failure_code == "interrupt_cancelled").values(failure_code="approval_rejected"))
    op.execute(runs.update().where(runs.c.failure_code == "interrupt_expired").values(failure_code="approval_expired"))
    op.execute(events.update().where(events.c.state == "interrupted").values(state="waiting_for_approval"))
    op.execute(events.update().where(events.c.failure_code == "interrupt_cancelled").values(failure_code="approval_rejected"))
    op.execute(events.update().where(events.c.failure_code == "interrupt_expired").values(failure_code="approval_expired"))

    op.drop_index("ix_yp_run_interrupt_owner_id", table_name="yp_run_interrupt")
    op.drop_index("ix_yp_run_interrupt_run_id", table_name="yp_run_interrupt")
    op.drop_table("yp_run_interrupt")
