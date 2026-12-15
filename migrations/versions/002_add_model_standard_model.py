# -*- coding: utf-8 -*-
"""为 yp_model_catalog 新增 standard_model 标准模型手动映射列。

Revision ID: 002
Revises: 001
Create Date: 2026-12-14 22:18:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "002"
down_revision: str | Sequence[str] | None = "001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "yp_model_catalog",
        sa.Column(
            "standard_model",
            sa.String(length=128),
            nullable=True,
            comment="手动映射的标准模型标识（如 openai:gpt-5），用于自动继承标准上下文窗口等元信息",
        ),
    )


def downgrade() -> None:
    op.drop_column("yp_model_catalog", "standard_model")
