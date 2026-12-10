# -*- coding: utf-8 -*-

"""将 Skill 收敛为不可变单包仓库，下线草稿编辑、SkillScript 及 UserTool.skill_id。"""

from alembic import op
import sqlalchemy as sa

revision = "104"
down_revision = "103"
branch_labels = None
depends_on = None

DROP_TABLES = ("yp_skill_draft", "yp_skill_script", "yp_skill_version_file")


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    for table_name in DROP_TABLES:
        if table_name in existing_tables:
            op.drop_table(table_name)

    if "yp_user_tool" in existing_tables:
        tool_cols = {col["name"] for col in inspector.get_columns("yp_user_tool")}
        if "skill_id" in tool_cols:
            shadow_ids = [
                row[0]
                for row in bind.execute(sa.text("SELECT id FROM yp_user_tool WHERE skill_id IS NOT NULL")).fetchall()
            ]
            if shadow_ids:
                id_list = ",".join(str(int(tid)) for tid in shadow_ids)
                for dep_table, fk_col in (
                    ("yp_user_tool_version", "tool_id"),
                    ("yp_agent_tool", "tool_id"),
                    ("yp_run_tool", "tool_id"),
                ):
                    if dep_table in existing_tables:
                        bind.execute(sa.text(f"DELETE FROM {dep_table} WHERE {fk_col} IN ({id_list})"))
                bind.execute(sa.text(f"DELETE FROM yp_user_tool WHERE id IN ({id_list})"))
            tool_indexes = {idx["name"] for idx in inspector.get_indexes("yp_user_tool")}
            with op.batch_alter_table("yp_user_tool") as batch_op:
                for idx_name in sorted(tool_indexes):
                    if "skill_id" in idx_name:
                        batch_op.drop_index(idx_name)
                batch_op.drop_column("skill_id")

    if "yp_skill_version" in existing_tables:
        bind.execute(sa.text("DELETE FROM yp_skill_version"))
        if "yp_agent_skill" in existing_tables:
            bind.execute(sa.text("DELETE FROM yp_agent_skill"))
        if "yp_run_skill" in existing_tables:
            bind.execute(sa.text("DELETE FROM yp_run_skill"))
        if "yp_skill" in existing_tables:
            bind.execute(sa.text("DELETE FROM yp_skill"))

        version_cols = {col["name"] for col in inspector.get_columns("yp_skill_version")}
        with op.batch_alter_table("yp_skill_version") as batch_op:
            if "files" in version_cols:
                batch_op.drop_column("files")
            if "package_artifact_id" not in version_cols:
                batch_op.add_column(sa.Column("package_artifact_id", sa.String(length=36), nullable=False, server_default=""))
            if "allowed_tools" not in version_cols:
                batch_op.add_column(sa.Column("allowed_tools", sa.JSON(), nullable=False, server_default="[]"))
            if "has_scripts" not in version_cols:
                batch_op.add_column(sa.Column("has_scripts", sa.Boolean(), nullable=False, server_default=sa.false()))
            if "frontmatter_meta" not in version_cols:
                batch_op.add_column(sa.Column("frontmatter_meta", sa.JSON(), nullable=False, server_default="{}"))
            if "file_count" not in version_cols:
                batch_op.add_column(sa.Column("file_count", sa.Integer(), nullable=False, server_default="0"))
            if "total_bytes" not in version_cols:
                batch_op.add_column(sa.Column("total_bytes", sa.Integer(), nullable=False, server_default="0"))
        version_indexes = {idx["name"] for idx in inspector.get_indexes("yp_skill_version")}
        if "ix_yp_skill_version_package_artifact_id" not in version_indexes:
            op.create_index("ix_yp_skill_version_package_artifact_id", "yp_skill_version", ["package_artifact_id"])


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    if "yp_skill_version" in existing_tables:
        version_indexes = {idx["name"] for idx in inspector.get_indexes("yp_skill_version")}
        if "ix_yp_skill_version_package_artifact_id" in version_indexes:
            op.drop_index("ix_yp_skill_version_package_artifact_id", table_name="yp_skill_version")
        version_cols = {col["name"] for col in inspector.get_columns("yp_skill_version")}
        with op.batch_alter_table("yp_skill_version") as batch_op:
            for col_name in ("package_artifact_id", "allowed_tools", "has_scripts", "frontmatter_meta", "file_count", "total_bytes"):
                if col_name in version_cols:
                    batch_op.drop_column(col_name)
            if "files" not in version_cols:
                batch_op.add_column(sa.Column("files", sa.JSON(), nullable=False, server_default="{}"))

    if "yp_user_tool" in existing_tables:
        tool_cols = {col["name"] for col in inspector.get_columns("yp_user_tool")}
        if "skill_id" not in tool_cols:
            with op.batch_alter_table("yp_user_tool") as batch_op:
                batch_op.add_column(sa.Column("skill_id", sa.Integer(), nullable=True))
            op.create_index("ix_yp_user_tool_skill_id", "yp_user_tool", ["skill_id"])

    if "yp_skill_draft" not in existing_tables:
        op.create_table(
            "yp_skill_draft",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("create_time", sa.DateTime(), nullable=True),
            sa.Column("update_time", sa.DateTime(), nullable=True),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("is_deleted", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("skill_id", sa.Integer(), nullable=False),
            sa.Column("revision", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("base_version", sa.Integer(), nullable=False),
            sa.Column("files", sa.JSON(), nullable=False),
            sa.Column("settings", sa.JSON(), nullable=False),
            sa.UniqueConstraint("skill_id", name="uq_yp_skill_draft_skill"),
        )
    if "yp_skill_version_file" not in existing_tables:
        op.create_table(
            "yp_skill_version_file",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("create_time", sa.DateTime(), nullable=True),
            sa.Column("update_time", sa.DateTime(), nullable=True),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("is_deleted", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("skill_id", sa.Integer(), nullable=False),
            sa.Column("skill_version", sa.Integer(), nullable=False),
            sa.Column("path", sa.String(length=255), nullable=False),
            sa.Column("artifact_id", sa.String(length=36), nullable=False),
            sa.Column("sha256", sa.String(length=64), nullable=False),
            sa.UniqueConstraint("skill_id", "skill_version", "path", name="uq_yp_skill_version_file_path"),
        )
    if "yp_skill_script" not in existing_tables:
        op.create_table(
            "yp_skill_script",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("create_time", sa.DateTime(), nullable=True),
            sa.Column("update_time", sa.DateTime(), nullable=True),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("is_deleted", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("skill_id", sa.Integer(), nullable=False),
            sa.Column("package_hash", sa.String(length=64), nullable=False),
            sa.Column("path", sa.String(length=255), nullable=False),
            sa.Column("tool_id", sa.Integer(), nullable=False),
            sa.Column("tool_version", sa.Integer(), nullable=False),
            sa.UniqueConstraint("skill_id", "package_hash", "path", name="uq_yp_skill_script_package_path"),
        )
