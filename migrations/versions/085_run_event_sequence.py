# -*- coding: utf-8 -*-
# @Time    : 2026-12-04 21:00:00
# @Author  : yangyuexiong
# @File    : 085_run_event_sequence.py

"""拆分独立的运行事件序列表，移除 yp_agent_run.event_seq 列。"""

import sqlalchemy as sa
from alembic import op

revision = "085"
down_revision = "084"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """创建独立事件序列表，回填历史序号并移除 yp_agent_run.event_seq。"""
    op.create_table(
        "yp_agent_run_event_seq",
        sa.Column("run_id", sa.String(36), primary_key=True, comment="所属运行 ID"),
        sa.Column("latest_seq", sa.Integer(), nullable=False, server_default="0", comment="最新已分配事件序号"),
        comment="智能体运行事件序号表",
    )
    op.execute(sa.text("INSERT INTO yp_agent_run_event_seq (run_id, latest_seq) SELECT id, event_seq FROM yp_agent_run"))
    with op.batch_alter_table("yp_agent_run") as batch:
        batch.drop_column("event_seq")


def downgrade() -> None:
    """恢复 yp_agent_run.event_seq 并删除独立事件序列表。"""
    with op.batch_alter_table("yp_agent_run") as batch:
        batch.add_column(sa.Column("event_seq", sa.Integer(), nullable=False, server_default="0", comment="最新事件序号"))
    op.execute(
        sa.text(
            "UPDATE yp_agent_run "
            "SET event_seq = COALESCE((SELECT latest_seq FROM yp_agent_run_event_seq WHERE yp_agent_run_event_seq.run_id = yp_agent_run.id), 0)",
        ),
    )
    op.drop_table("yp_agent_run_event_seq")
