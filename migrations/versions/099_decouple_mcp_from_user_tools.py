from datetime import datetime, timezone
import json
import time

from alembic import op
import sqlalchemy as sa

revision = "099"
down_revision = "098"
branch_labels = None
depends_on = None


def _load_json(value, default):
    if value is None:
        return default
    if isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    now_dt = datetime.now(timezone.utc)
    now_ts = int(time.time())

    if not inspector.has_table("yp_mcp_connection_tool"):
        op.create_table(
            "yp_mcp_connection_tool",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("connection_id", sa.Integer(), nullable=False),
            sa.Column("remote_name", sa.String(128), nullable=False),
            sa.Column("description", sa.String(1024), nullable=False, server_default=""),
            sa.Column("input_schema", sa.JSON(), nullable=False),
            sa.Column("output_schema", sa.JSON(), nullable=True),
            sa.Column("annotations", sa.JSON(), nullable=False),
            sa.Column("effect", sa.String(16), nullable=False, server_default="write"),
            sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("synced_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1"),
            sa.UniqueConstraint("connection_id", "remote_name", name="uq_yp_mcp_connection_tool_name"),
        )
        op.create_index("ix_yp_mcp_connection_tool_connection_id", "yp_mcp_connection_tool", ["connection_id"])

    if not inspector.has_table("yp_agent_mcp_connection"):
        op.create_table(
            "yp_agent_mcp_connection",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("agent_id", sa.Integer(), nullable=False),
            sa.Column("connection_id", sa.Integer(), nullable=False),
            sa.Column("selection_mode", sa.String(16), nullable=False, server_default="all"),
            sa.Column("allowed_tool_names", sa.JSON(), nullable=False),
            sa.Column("approval_mode", sa.String(16), nullable=False, server_default="inherit"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1"),
            sa.UniqueConstraint("agent_id", "connection_id", name="uq_yp_agent_mcp_connection_pair"),
        )
        op.create_index("ix_yp_agent_mcp_connection_agent_id", "yp_agent_mcp_connection", ["agent_id"])
        op.create_index("ix_yp_agent_mcp_connection_connection_id", "yp_agent_mcp_connection", ["connection_id"])

    if not inspector.has_table("yp_run_mcp_tool"):
        op.create_table(
            "yp_run_mcp_tool",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("run_id", sa.String(36), nullable=False),
            sa.Column("connection_id", sa.Integer(), nullable=False),
            sa.Column("connection_tool_id", sa.Integer(), nullable=True),
            sa.Column("remote_name", sa.String(128), nullable=False),
            sa.Column("display_name", sa.String(128), nullable=False),
            sa.Column("description", sa.String(1024), nullable=False, server_default=""),
            sa.Column("input_schema", sa.JSON(), nullable=False),
            sa.Column("output_schema", sa.JSON(), nullable=True),
            sa.Column("annotations", sa.JSON(), nullable=False),
            sa.Column("effect", sa.String(16), nullable=False, server_default="write"),
            sa.Column("requires_approval", sa.Boolean(), nullable=False, server_default=sa.false()),
            sa.Column("approval_policy", sa.JSON(), nullable=True),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1"),
            sa.UniqueConstraint("run_id", "connection_id", "remote_name", name="uq_yp_run_mcp_tool_name"),
        )
        op.create_index("ix_yp_run_mcp_tool_run_id", "yp_run_mcp_tool", ["run_id"])
        op.create_index("ix_yp_run_mcp_tool_connection_id", "yp_run_mcp_tool", ["connection_id"])

    mcp_tool_meta: dict[int, tuple[int, str]] = {}
    if inspector.has_table("yp_user_tool") and inspector.has_table("yp_user_tool_version"):
        version_cols = {col["name"] for col in inspector.get_columns("yp_user_tool_version")}
        if "mcp_connection_id" in version_cols and "mcp_tool_name" in version_cols:
            rows = bind.execute(
                sa.text(
                    "SELECT t.id, t.description, t.enabled, v.mcp_connection_id, v.mcp_tool_name, "
                    "v.input_schema, v.output_schema, v.mcp_annotations, v.effect "
                    "FROM yp_user_tool t "
                    "JOIN yp_user_tool_version v ON v.tool_id = t.id AND v.version = t.current_version "
                    "WHERE t.kind = 'mcp' AND t.is_deleted = 0 AND v.mcp_connection_id IS NOT NULL AND v.mcp_tool_name IS NOT NULL"
                )
            ).fetchall()
            seen_conn_tools: set[tuple[int, str]] = set()
            conn_tool_table = sa.table(
                "yp_mcp_connection_tool",
                sa.column("connection_id", sa.Integer),
                sa.column("remote_name", sa.String),
                sa.column("description", sa.String),
                sa.column("input_schema", sa.JSON),
                sa.column("output_schema", sa.JSON),
                sa.column("annotations", sa.JSON),
                sa.column("effect", sa.String),
                sa.column("enabled", sa.Boolean),
                sa.column("synced_at", sa.DateTime(timezone=True)),
                sa.column("create_time", sa.DateTime(timezone=True)),
                sa.column("update_time", sa.DateTime(timezone=True)),
                sa.column("create_timestamp", sa.BigInteger),
                sa.column("update_timestamp", sa.BigInteger),
                sa.column("is_deleted", sa.BigInteger),
                sa.column("status", sa.BigInteger),
            )
            for row in rows:
                tool_id, desc, enabled, conn_id, remote_name, in_schema, out_schema, ann, effect = row
                mcp_tool_meta[tool_id] = (conn_id, remote_name)
                key = (conn_id, remote_name)
                if key in seen_conn_tools:
                    continue
                seen_conn_tools.add(key)
                bind.execute(
                    conn_tool_table.insert().values(
                        connection_id=conn_id,
                        remote_name=remote_name,
                        description=desc or "",
                        input_schema=_load_json(in_schema, {"type": "object"}),
                        output_schema=_load_json(out_schema, None),
                        annotations=_load_json(ann, {}),
                        effect=effect or "write",
                        enabled=bool(enabled),
                        synced_at=now_dt,
                        create_time=now_dt,
                        update_time=now_dt,
                        create_timestamp=now_ts,
                        update_timestamp=now_ts,
                        is_deleted=0,
                        status=1,
                    )
                )

    agent_bindings: dict[tuple[int, int], set[str]] = {}
    if inspector.has_table("yp_agent_mcp_tool"):
        for agent_id, conn_id, tool_id in bind.execute(sa.text("SELECT agent_id, connection_id, tool_id FROM yp_agent_mcp_tool")).fetchall():
            meta = mcp_tool_meta.get(tool_id)
            if meta is not None and meta[0] == conn_id:
                agent_bindings.setdefault((agent_id, conn_id), set()).add(meta[1])
    if inspector.has_table("yp_agent_tool") and mcp_tool_meta:
        for agent_id, tool_id in bind.execute(sa.text("SELECT agent_id, tool_id FROM yp_agent_tool")).fetchall():
            meta = mcp_tool_meta.get(tool_id)
            if meta is not None:
                agent_bindings.setdefault((agent_id, meta[0]), set()).add(meta[1])

    if agent_bindings:
        agent_conn_table = sa.table(
            "yp_agent_mcp_connection",
            sa.column("agent_id", sa.Integer),
            sa.column("connection_id", sa.Integer),
            sa.column("selection_mode", sa.String),
            sa.column("allowed_tool_names", sa.JSON),
            sa.column("approval_mode", sa.String),
            sa.column("create_time", sa.DateTime(timezone=True)),
            sa.column("update_time", sa.DateTime(timezone=True)),
            sa.column("create_timestamp", sa.BigInteger),
            sa.column("update_timestamp", sa.BigInteger),
            sa.column("is_deleted", sa.BigInteger),
            sa.column("status", sa.BigInteger),
        )
        for (agent_id, conn_id), names in agent_bindings.items():
            bind.execute(
                agent_conn_table.insert().values(
                    agent_id=agent_id,
                    connection_id=conn_id,
                    selection_mode="selected",
                    allowed_tool_names=sorted(names),
                    approval_mode="inherit",
                    create_time=now_dt,
                    update_time=now_dt,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                )
            )

    share_cols = {col["name"] for col in inspector.get_columns("yp_mcp_connection_share")}
    existing_shares = []
    if "tool_ids" in share_cols:
        existing_shares = bind.execute(sa.text("SELECT id, connection_id, tool_ids FROM yp_mcp_connection_share")).fetchall()
    with op.batch_alter_table("yp_mcp_connection_share") as batch:
        if "selection_mode" not in share_cols:
            batch.add_column(sa.Column("selection_mode", sa.String(16), nullable=False, server_default="all"))
        if "allowed_tool_names" not in share_cols:
            batch.add_column(sa.Column("allowed_tool_names", sa.JSON(), nullable=False, server_default="[]"))
    if existing_shares:
        share_table = sa.table(
            "yp_mcp_connection_share",
            sa.column("id", sa.Integer),
            sa.column("selection_mode", sa.String),
            sa.column("allowed_tool_names", sa.JSON),
        )
        for share_id, conn_id, raw_ids in existing_shares:
            ids = _load_json(raw_ids, [])
            names = sorted({mcp_tool_meta[tid][1] for tid in ids if tid in mcp_tool_meta and mcp_tool_meta[tid][0] == conn_id})
            bind.execute(
                share_table.update()
                .where(share_table.c.id == share_id)
                .values(selection_mode="selected", allowed_tool_names=names)
            )
    if "tool_ids" in share_cols:
        with op.batch_alter_table("yp_mcp_connection_share") as batch:
            batch.drop_column("tool_ids")

    inv_cols = {col["name"] for col in inspector.get_columns("yp_tool_invocation")}
    with op.batch_alter_table("yp_tool_invocation") as batch:
        batch.alter_column("tool_id", existing_type=sa.Integer(), nullable=True)
        batch.alter_column("tool_version", existing_type=sa.Integer(), nullable=True)
        if "mcp_connection_id" not in inv_cols:
            batch.add_column(sa.Column("mcp_connection_id", sa.Integer(), nullable=True))
            batch.create_index("ix_yp_tool_invocation_mcp_connection_id", ["mcp_connection_id"])
        if "mcp_tool_name" not in inv_cols:
            batch.add_column(sa.Column("mcp_tool_name", sa.String(128), nullable=True))

    if inspector.has_table("yp_user_tool"):
        mcp_ids = [row[0] for row in bind.execute(sa.text("SELECT id FROM yp_user_tool WHERE kind = 'mcp'")).fetchall()]
        if mcp_ids:
            id_list = ",".join(str(int(tid)) for tid in mcp_ids)
            bind.execute(sa.text(f"DELETE FROM yp_agent_tool WHERE tool_id IN ({id_list})"))
            bind.execute(sa.text(f"DELETE FROM yp_run_tool WHERE tool_id IN ({id_list})"))
            bind.execute(sa.text(f"DELETE FROM yp_user_tool_version WHERE tool_id IN ({id_list})"))
            bind.execute(sa.text(f"DELETE FROM yp_user_tool WHERE id IN ({id_list})"))

    if inspector.has_table("yp_agent_mcp_tool"):
        op.drop_table("yp_agent_mcp_tool")
    if inspector.has_table("yp_mcp_operation"):
        op.drop_table("yp_mcp_operation")

    conn_cols = {col["name"] for col in inspector.get_columns("yp_mcp_connection")}
    with op.batch_alter_table("yp_mcp_connection") as batch:
        for col in ("credentials_revoked_through", "config_revoked_through"):
            if col in conn_cols:
                batch.drop_column(col)

    user_tool_cols = {col["name"] for col in inspector.get_columns("yp_user_tool")}
    if "credentials_revoked_through" in user_tool_cols:
        with op.batch_alter_table("yp_user_tool") as batch:
            batch.drop_column("credentials_revoked_through")

    run_tool_cols = {col["name"] for col in inspector.get_columns("yp_run_tool")}
    if "mcp_connection_id" in run_tool_cols:
        with op.batch_alter_table("yp_run_tool") as batch:
            batch.drop_column("mcp_connection_id")

    version_cols = {col["name"] for col in inspector.get_columns("yp_user_tool_version")}
    version_indexes = {idx["name"] for idx in inspector.get_indexes("yp_user_tool_version")}
    drop_version_cols = (
        "output_schema",
        "approval_mode",
        "effect_source",
        "mcp_annotations",
        "read_confirmation",
        "idempotency_key_field",
        "write_contract_verified",
        "write_contract_evidence_hash",
        "mcp_connection_id",
        "mcp_connection_version",
        "mcp_config",
        "mcp_url",
        "mcp_tool_name",
        "encrypted_credentials",
        "share_credentials",
    )
    with op.batch_alter_table("yp_user_tool_version") as batch:
        for idx_name in ("ix_yp_user_tool_version_mcp_connection_id",):
            if idx_name in version_indexes:
                batch.drop_index(idx_name)
        for col in drop_version_cols:
            if col in version_cols:
                batch.drop_column(col)


def downgrade() -> None:
    raise NotImplementedError("099_decouple_mcp_from_user_tools is an irreversible schema cleanup migration")
