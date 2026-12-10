"""为 SkillVersion 补充不可变 description 列（支持 O(1) 零 IO 回滚），为 RunSkill 补充 activated 激活标志（支撑 L3 按激活懒水合）。

Revision ID: 105
Revises: 104
Create Date: 2026-12-09 23:12:00
"""

from alembic import op
import sqlalchemy as sa

revision = "105"
down_revision = "104"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("yp_skill_version") as batch_op:
        batch_op.add_column(
            sa.Column(
                "description",
                sa.String(length=1024),
                nullable=False,
                server_default="",
                comment="该版本 SKILL.md 简介",
            )
        )
    op.execute(
        sa.text(
            "UPDATE yp_skill_version "
            "SET description = COALESCE((SELECT s.description FROM yp_skill s WHERE s.id = yp_skill_version.skill_id), '')"
        )
    )
    with op.batch_alter_table("yp_skill_version") as batch_op:
        batch_op.alter_column("description", server_default=None)

    with op.batch_alter_table("yp_run_skill") as batch_op:
        batch_op.add_column(
            sa.Column(
                "activated",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
                comment="本轮是否已通过 load_skill 激活并允许沙箱只读水合",
            )
        )
    with op.batch_alter_table("yp_run_skill") as batch_op:
        batch_op.alter_column("activated", server_default=None)


def downgrade() -> None:
    with op.batch_alter_table("yp_run_skill") as batch_op:
        batch_op.drop_column("activated")
    with op.batch_alter_table("yp_skill_version") as batch_op:
        batch_op.drop_column("description")
