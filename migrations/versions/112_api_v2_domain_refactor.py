"""API v2 领域模型重塑：解耦逻辑模型与物理节点、多槽位默认模型表、全聚合乐观锁与异步评测队列。

Revision ID: 112
Revises: 111
Create Date: 2026-12-10 23:20:00
"""

from datetime import datetime, timezone
import time

from alembic import op
import sqlalchemy as sa

revision = "112"
down_revision = "111"
branch_labels = None
depends_on = None


def _now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    # 1. 新建多槽位默认模型映射表 yp_model_default_slot
    if "yp_model_default_slot" not in existing_tables:
        op.create_table(
            "yp_model_default_slot",
            sa.Column("slot", sa.String(length=32), primary_key=True, comment="平台默认角色槽位键"),
            sa.Column("model_id", sa.Integer(), nullable=False, comment="绑定的逻辑模型 ID"),
            sa.Column("updated_by", sa.Integer(), nullable=True, comment="最后修改的管理员 ID"),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, comment="最后更新时间"),
            comment="平台按业务角色划分的默认模型槽位映射表",
        )
        op.create_index("ix_yp_model_default_slot_model_id", "yp_model_default_slot", ["model_id"])

    # 2. 幂等回填旧 ModelCatalog 的主节点到 yp_model_endpoint，以及默认槽位到 yp_model_default_slot
    model_cols = {col["name"] for col in inspector.get_columns("yp_model_catalog")}
    if {"provider_id", "external_id"}.issubset(model_cols):
        existing_eps = {
            (row[0], row[1], row[2])
            for row in bind.execute(sa.text("SELECT model_id, provider_id, external_id FROM yp_model_endpoint")).fetchall()
        }
        now = _now_naive()
        now_ts = int(time.time())
        models = bind.execute(
            sa.text(
                "SELECT id, provider_id, external_id, is_default, default_slot, creator_id, is_deleted, status "
                "FROM yp_model_catalog"
            )
        ).fetchall()
        seen_slots: set[str] = {
            row[0] for row in bind.execute(sa.text("SELECT slot FROM yp_model_default_slot")).fetchall()
        }
        for model_id, provider_id, external_id, is_default, default_slot, creator_id, is_deleted, status in models:
            if provider_id is not None and external_id and (model_id, provider_id, external_id) not in existing_eps:
                bind.execute(
                    sa.text(
                        "INSERT INTO yp_model_endpoint "
                        "(model_id, provider_id, external_id, weight, priority, max_concurrency, enabled, remark, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                        "VALUES (:model_id, :provider_id, :external_id, 100, 0, NULL, 1, NULL, "
                        ":now, :now, :ts, :ts, :is_deleted, :status)"
                    ),
                    {
                        "model_id": model_id,
                        "provider_id": provider_id,
                        "external_id": external_id,
                        "now": now,
                        "ts": now_ts,
                        "is_deleted": is_deleted or 0,
                        "status": 1 if status is None else status,
                    },
                )
                existing_eps.add((model_id, provider_id, external_id))
            if (is_deleted or 0) == 0 and (status is None or status == 1):
                slot_key = default_slot or ("chat_default" if is_default else None)
                if slot_key and slot_key not in seen_slots:
                    bind.execute(
                        sa.text(
                            "INSERT INTO yp_model_default_slot (slot, model_id, updated_by, updated_at) "
                            "VALUES (:slot, :model_id, :updated_by, :updated_at)"
                        ),
                        {
                            "slot": slot_key,
                            "model_id": model_id,
                            "updated_by": creator_id,
                            "updated_at": now,
                        },
                    )
                    seen_slots.add(slot_key)

    # 3. 清理 yp_model_catalog 中旧单主节点与单默认槽位列，补齐 version 乐观锁
    existing_model_uqs = {uq["name"] for uq in inspector.get_unique_constraints("yp_model_catalog") if uq.get("name")}
    existing_model_idx = {idx["name"] for idx in inspector.get_indexes("yp_model_catalog") if idx.get("name")}
    with op.batch_alter_table("yp_model_catalog", recreate="always") as batch_op:
        if "uq_yp_model_catalog_provider_external" in existing_model_uqs:
            batch_op.drop_constraint("uq_yp_model_catalog_provider_external", type_="unique")
        if "uq_yp_model_catalog_default_slot" in existing_model_uqs:
            batch_op.drop_constraint("uq_yp_model_catalog_default_slot", type_="unique")
        if "ix_yp_model_catalog_provider_id" in existing_model_idx:
            batch_op.drop_index("ix_yp_model_catalog_provider_id")
        for col_name in ("provider_id", "external_id", "is_default", "default_slot"):
            if col_name in model_cols:
                batch_op.drop_column(col_name)
        if "version" not in model_cols:
            batch_op.add_column(
                sa.Column("version", sa.Integer(), nullable=False, server_default="1", comment="并发乐观锁版本号")
            )

    # 4. 为 provider_connection / model_endpoint / admin / skill 补齐 version 乐观锁
    for table_name in ("yp_provider_connection", "yp_model_endpoint", "yp_admin", "yp_skill"):
        cols = {col["name"] for col in inspector.get_columns(table_name)}
        if "version" not in cols:
            with op.batch_alter_table(table_name) as batch_op:
                batch_op.add_column(
                    sa.Column("version", sa.Integer(), nullable=False, server_default="1", comment="并发乐观锁版本号")
                )

    # 5. 升级 yp_prompt_evaluation 为 Worker 异步评测任务表
    eval_cols = {col["name"] for col in inspector.get_columns("yp_prompt_evaluation")}
    with op.batch_alter_table("yp_prompt_evaluation") as batch_op:
        if "owner_id" not in eval_cols:
            batch_op.add_column(
                sa.Column("owner_id", sa.Integer(), nullable=False, server_default="0", comment="发起评测的用户 ID")
            )
            batch_op.create_index("ix_yp_prompt_evaluation_owner_id", ["owner_id"])
        if "state" not in eval_cols:
            batch_op.add_column(
                sa.Column("state", sa.String(length=24), nullable=False, server_default="completed", comment="评测任务状态")
            )
            batch_op.create_index("ix_yp_prompt_evaluation_state", ["state"])
        if "source_revision" not in eval_cols:
            batch_op.add_column(sa.Column("source_revision", sa.Integer(), nullable=True, comment="基准对比修订号"))
        if "target_revision" not in eval_cols:
            batch_op.add_column(sa.Column("target_revision", sa.Integer(), nullable=True, comment="目标对比修订号"))
        if "idempotency_key" not in eval_cols:
            batch_op.add_column(sa.Column("idempotency_key", sa.String(length=128), nullable=True, comment="评测提交幂等键"))
        if "error_message" not in eval_cols:
            batch_op.add_column(sa.Column("error_message", sa.String(length=512), nullable=True, comment="任务失败时的脱敏错误说明"))
        if "lease_owner" not in eval_cols:
            batch_op.add_column(sa.Column("lease_owner", sa.String(length=64), nullable=True, comment="当前领取该评测任务的执行器标识"))
        if "lease_expires_at" not in eval_cols:
            batch_op.add_column(sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True, comment="执行器租约到期时间"))
        if "started_at" not in eval_cols:
            batch_op.add_column(sa.Column("started_at", sa.DateTime(timezone=True), nullable=True, comment="任务开始执行时间"))
        if "finished_at" not in eval_cols:
            batch_op.add_column(sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="任务结束时间"))

    op.create_index(
        "uq_yp_prompt_evaluation_agent_idempotency",
        "yp_prompt_evaluation",
        ["agent_id", "idempotency_key"],
        unique=True,
        sqlite_where=sa.text("idempotency_key IS NOT NULL"),
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )


def downgrade() -> None:
    bind = op.get_bind()
    op.drop_index("uq_yp_prompt_evaluation_agent_idempotency", table_name="yp_prompt_evaluation")
    with op.batch_alter_table("yp_prompt_evaluation") as batch_op:
        batch_op.drop_index("ix_yp_prompt_evaluation_state")
        batch_op.drop_index("ix_yp_prompt_evaluation_owner_id")
        for col_name in (
            "finished_at",
            "started_at",
            "lease_expires_at",
            "lease_owner",
            "error_message",
            "idempotency_key",
            "target_revision",
            "source_revision",
            "state",
            "owner_id",
        ):
            batch_op.drop_column(col_name)

    for table_name in ("yp_skill", "yp_admin", "yp_model_endpoint", "yp_provider_connection"):
        with op.batch_alter_table(table_name) as batch_op:
            batch_op.drop_column("version")

    with op.batch_alter_table("yp_model_catalog", recreate="always") as batch_op:
        batch_op.drop_column("version")
        batch_op.add_column(sa.Column("provider_id", sa.Integer(), nullable=False, server_default="0", comment="主供应商连接 ID"))
        batch_op.add_column(sa.Column("external_id", sa.String(length=255), nullable=False, server_default="", comment="主节点上游模型 ID"))
        batch_op.add_column(sa.Column("is_default", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否为默认对话模型"))
        batch_op.add_column(sa.Column("default_slot", sa.String(length=32), nullable=True, comment="按角色分配的全局唯一默认槽位键"))
        batch_op.create_index("ix_yp_model_catalog_provider_id", ["provider_id"])

    # 从 yp_model_endpoint 与 yp_model_default_slot 回填主节点与默认槽位
    models = bind.execute(sa.text("SELECT id FROM yp_model_catalog")).fetchall()
    for (model_id,) in models:
        ep = bind.execute(
            sa.text(
                "SELECT provider_id, external_id FROM yp_model_endpoint "
                "WHERE model_id = :mid AND is_deleted = 0 ORDER BY priority ASC, weight DESC, id ASC LIMIT 1"
            ),
            {"mid": model_id},
        ).fetchone()
        if ep is not None:
            bind.execute(
                sa.text("UPDATE yp_model_catalog SET provider_id = :pid, external_id = :eid WHERE id = :mid"),
                {"pid": ep[0], "eid": ep[1], "mid": model_id},
            )
    slots = bind.execute(sa.text("SELECT slot, model_id FROM yp_model_default_slot")).fetchall()
    for slot, model_id in slots:
        bind.execute(
            sa.text("UPDATE yp_model_catalog SET default_slot = :slot, is_default = :is_def WHERE id = :mid"),
            {"slot": slot, "is_def": 1 if slot == "chat_default" else 0, "mid": model_id},
        )

    with op.batch_alter_table("yp_model_catalog", recreate="always") as batch_op:
        batch_op.create_unique_constraint("uq_yp_model_catalog_provider_external", ["provider_id", "external_id"])
        batch_op.create_unique_constraint("uq_yp_model_catalog_default_slot", ["default_slot"])

    op.drop_index("ix_yp_model_default_slot_model_id", table_name="yp_model_default_slot")
    op.drop_table("yp_model_default_slot")
