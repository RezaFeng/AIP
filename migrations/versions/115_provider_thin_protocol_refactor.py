"""重构供应商与模型目录为极薄 OpenAI SDK 协议层（移除 ModelEndpoint/ModelFamily/ca_bundle_path/OCR，将 provider_id/external_id 归还 ModelCatalog，新增能力覆写与探测状态）。

Revision ID: 115
Revises: 114
Create Date: 2026-12-11 01:20:00
"""

from datetime import datetime, timezone
import json

from alembic import op
import sqlalchemy as sa

revision = "115"
down_revision = "114"
branch_labels = None
depends_on = None

_PROTOCOL_KINDS = ("openai_chat", "openai_responses")


def _clean_verified_capabilities(raw: object) -> list[str]:
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = []
    elif isinstance(raw, list):
        parsed = raw
    else:
        parsed = []
    seen: list[str] = []
    for item in parsed:
        if isinstance(item, str) and item and item != "ocr" and item not in seen:
            seen.append(item)
    return seen


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    # 1. 升级 yp_provider_connection：收口为纯线协议并移除 ca_bundle_path
    provider_rows = bind.execute(sa.text("SELECT id, kind FROM yp_provider_connection")).fetchall()
    for pid, kind in provider_rows:
        normalized_kind = kind if kind in _PROTOCOL_KINDS else "openai_chat"
        if normalized_kind != kind:
            bind.execute(
                sa.text("UPDATE yp_provider_connection SET kind = :kind WHERE id = :id"),
                {"kind": normalized_kind, "id": pid},
            )

    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.drop_column("ca_bundle_path")
        batch_op.alter_column(
            "kind",
            existing_type=sa.String(length=32),
            nullable=False,
            comment="协议类型：openai_chat、openai_responses",
        )

    # 2. 升级 yp_model_catalog：归还 provider_id / external_id，增加 capability_overrides / probe_status
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.add_column(
            sa.Column("provider_id", sa.Integer(), nullable=True, comment="所属供应商连接 ID")
        )
        batch_op.add_column(
            sa.Column("external_id", sa.String(length=255), nullable=True, comment="上游模型 ID")
        )
        batch_op.add_column(
            sa.Column(
                "capability_overrides",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'{}'"),
                comment="人工覆写能力开关（true 强制启用，false 强制禁用）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "probe_status",
                sa.String(length=16),
                nullable=False,
                server_default="idle",
                comment="后台自动探测状态：idle、queued、probing、verified、failed",
            )
        )
        batch_op.alter_column(
            "model_kind",
            existing_type=sa.String(length=24),
            nullable=False,
            existing_server_default="chat",
            comment="模型模态类别：chat、embedding、rerank",
        )
        batch_op.alter_column(
            "dialect_config",
            existing_type=sa.JSON(),
            nullable=False,
            comment="协议参数与方言覆盖配置",
        )

    primary_endpoint_by_model: dict[int, tuple[int, str]] = {}
    if "yp_model_endpoint" in existing_tables:
        ep_rows = bind.execute(
            sa.text(
                "SELECT model_id, provider_id, external_id, is_deleted, enabled, priority, id "
                "FROM yp_model_endpoint "
                "ORDER BY CASE WHEN is_deleted = 0 THEN 0 ELSE 1 END, "
                "CASE WHEN enabled THEN 0 ELSE 1 END, priority ASC, id ASC"
            )
        ).fetchall()
        for model_id, provider_id, external_id, _is_del, _enabled, _priority, _ep_id in ep_rows:
            if model_id not in primary_endpoint_by_model:
                primary_endpoint_by_model[model_id] = (provider_id, external_id)

    model_rows = bind.execute(
        sa.text(
            "SELECT id, model_kind, verified_capabilities, capabilities_verified, is_deleted "
            "FROM yp_model_catalog "
            "ORDER BY CASE WHEN is_deleted = 0 THEN 0 ELSE 1 END, id ASC"
        )
    ).fetchall()
    used_pairs: set[tuple[int, str]] = set()
    for mid, model_kind, raw_vcaps, cap_verified, _is_del in model_rows:
        pid, ext = primary_endpoint_by_model.get(mid, (0, f"orphaned-model-{mid}"))
        if (pid, ext) in used_pairs:
            ext = f"{ext}-{mid}"
        used_pairs.add((pid, ext))

        next_kind = "chat" if model_kind == "ocr" else model_kind
        cleaned_vcaps = _clean_verified_capabilities(raw_vcaps)
        next_verified = bool(cap_verified) and bool(cleaned_vcaps)
        next_probe_status = "verified" if next_verified else "idle"
        bind.execute(
            sa.text(
                "UPDATE yp_model_catalog "
                "SET provider_id = :provider_id, external_id = :external_id, "
                "model_kind = :model_kind, verified_capabilities = :vcaps, "
                "probe_status = :probe_status "
                "WHERE id = :id"
            ),
            {
                "provider_id": pid,
                "external_id": ext,
                "model_kind": next_kind,
                "vcaps": json.dumps(cleaned_vcaps, ensure_ascii=False),
                "probe_status": next_probe_status,
                "id": mid,
            },
        )

    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.alter_column(
            "provider_id",
            existing_type=sa.Integer(),
            nullable=False,
            comment="所属供应商连接 ID",
        )
        batch_op.alter_column(
            "external_id",
            existing_type=sa.String(length=255),
            nullable=False,
            comment="上游模型 ID",
        )
        batch_op.create_index("ix_yp_model_catalog_provider_id", ["provider_id"], unique=False)
        batch_op.create_unique_constraint(
            "uq_yp_model_catalog_provider_external",
            ["provider_id", "external_id"],
        )
        batch_op.drop_column("model_family")
        batch_op.drop_column("capabilities")
        batch_op.drop_column("capabilities_verified")

    # 3. 清理 yp_model_default_slot 中废弃的 ocr_default 槽位
    if "yp_model_default_slot" in existing_tables:
        bind.execute(sa.text("DELETE FROM yp_model_default_slot WHERE slot = 'ocr_default'"))

    # 4. 删除 yp_model_endpoint 表
    if "yp_model_endpoint" in existing_tables:
        ep_indexes = {idx["name"] for idx in inspector.get_indexes("yp_model_endpoint")}
        if "ix_yp_model_endpoint_model_id" in ep_indexes:
            op.drop_index("ix_yp_model_endpoint_model_id", table_name="yp_model_endpoint")
        if "ix_yp_model_endpoint_provider_id" in ep_indexes:
            op.drop_index("ix_yp_model_endpoint_provider_id", table_name="yp_model_endpoint")
        op.drop_table("yp_model_endpoint")

    # 5. 移除 yp_model_call_record.endpoint_id
    if "yp_model_call_record" in existing_tables:
        call_columns = {col["name"] for col in inspector.get_columns("yp_model_call_record")}
        if "endpoint_id" in call_columns:
            call_indexes = {idx["name"] for idx in inspector.get_indexes("yp_model_call_record")}
            with op.batch_alter_table("yp_model_call_record") as batch_op:
                if "ix_yp_model_call_record_endpoint_id" in call_indexes:
                    batch_op.drop_index("ix_yp_model_call_record_endpoint_id")
                batch_op.drop_column("endpoint_id")


def downgrade() -> None:
    bind = op.get_bind()
    dialect = bind.dialect.name

    # 1. 还原 yp_model_call_record.endpoint_id
    with op.batch_alter_table("yp_model_call_record") as batch_op:
        batch_op.add_column(
            sa.Column("endpoint_id", sa.Integer(), nullable=True, comment="命中的物理推理节点 ID")
        )
        batch_op.create_index("ix_yp_model_call_record_endpoint_id", ["endpoint_id"], unique=False)

    # 2. 还原 yp_model_endpoint 表并从 yp_model_catalog 回填主节点
    op.create_table(
        "yp_model_endpoint",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("model_id", sa.Integer(), nullable=False, comment="所属逻辑模型 ID"),
        sa.Column("provider_id", sa.Integer(), nullable=False, comment="所属推理通道连接 ID"),
        sa.Column("external_id", sa.String(length=255), nullable=False, comment="该节点对应的上游模型 ID"),
        sa.Column("weight", sa.Integer(), nullable=False, server_default="100", comment="同优先级内一致性哈希权重"),
        sa.Column(
            "priority",
            sa.Integer(),
            nullable=False,
            server_default="0",
            comment="节点优先级（数值越小越优先，大于 0 用作备层）",
        ),
        sa.Column("max_concurrency", sa.Integer(), nullable=True, comment="该副本节点的最大在途并发上限"),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.true(),
            comment="该副本节点是否参与调度",
        ),
        sa.Column("remark", sa.String(length=255), nullable=True, comment="副本节点备注"),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1", comment="并发乐观锁版本号"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("model_id", "provider_id", "external_id", name="uq_yp_model_endpoint_model_provider_ext"),
        comment="逻辑模型绑定的物理推理节点副本池",
    )
    op.create_index("ix_yp_model_endpoint_model_id", "yp_model_endpoint", ["model_id"], unique=False)
    op.create_index("ix_yp_model_endpoint_provider_id", "yp_model_endpoint", ["provider_id"], unique=False)

    now = datetime.now(timezone.utc).replace(tzinfo=None) if dialect != "postgresql" else datetime.now(timezone.utc)
    now_ts = int(datetime.now(timezone.utc).timestamp())
    model_rows = bind.execute(
        sa.text("SELECT id, provider_id, external_id, verified_capabilities, is_deleted, status FROM yp_model_catalog")
    ).fetchall()
    for mid, pid, ext, _vcaps, is_del, status in model_rows:
        if is_del != 0:
            continue
        bind.execute(
            sa.text(
                "INSERT INTO yp_model_endpoint ("
                "model_id, provider_id, external_id, weight, priority, max_concurrency, enabled, remark, version, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                ") VALUES ("
                ":model_id, :provider_id, :external_id, 100, 0, NULL, :enabled, :remark, 1, "
                ":now, :now, :now_ts, :now_ts, 0, 1"
                ")"
            ),
            {
                "model_id": mid,
                "provider_id": pid,
                "external_id": ext,
                "enabled": bool(status == 1),
                "remark": "主节点",
                "now": now,
                "now_ts": now_ts,
            },
        )

    # 3. 还原 yp_model_catalog 旧列并移除直连与探测列
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.add_column(
            sa.Column(
                "model_family",
                sa.String(length=32),
                nullable=False,
                server_default="general",
                comment="模型族标识：general、qwen、deepseek、minimax、paddleocr",
            )
        )
        batch_op.add_column(
            sa.Column(
                "capabilities",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'[]'"),
                comment="模型声明的能力标签",
            )
        )
        batch_op.add_column(
            sa.Column(
                "capabilities_verified",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
                comment="能力是否已实际验证",
            )
        )
        batch_op.alter_column(
            "model_kind",
            existing_type=sa.String(length=24),
            nullable=False,
            existing_server_default="chat",
            comment="模型模态类别：chat、embedding、rerank、ocr",
        )
        batch_op.alter_column(
            "dialect_config",
            existing_type=sa.JSON(),
            nullable=False,
            comment="引擎与模型族方言覆盖配置",
        )

    for mid, _pid, _ext, raw_vcaps, _is_del, _status in model_rows:
        cleaned = _clean_verified_capabilities(raw_vcaps)
        bind.execute(
            sa.text(
                "UPDATE yp_model_catalog SET capabilities = :caps, capabilities_verified = :verified WHERE id = :id"
            ),
            {"caps": json.dumps(cleaned, ensure_ascii=False), "verified": bool(cleaned), "id": mid},
        )

    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_constraint("uq_yp_model_catalog_provider_external", type_="unique")
        batch_op.drop_index("ix_yp_model_catalog_provider_id")
        batch_op.drop_column("external_id")
        batch_op.drop_column("provider_id")
        batch_op.drop_column("probe_status")
        batch_op.drop_column("capability_overrides")

    # 4. 还原 yp_provider_connection.ca_bundle_path
    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.add_column(
            sa.Column("ca_bundle_path", sa.String(length=512), nullable=True, comment="内网私有 CA 证书路径")
        )
        batch_op.alter_column(
            "kind",
            existing_type=sa.String(length=32),
            nullable=False,
            comment="推理引擎或协议类型",
        )
