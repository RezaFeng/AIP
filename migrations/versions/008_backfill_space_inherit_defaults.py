# -*- coding: utf-8 -*-
"""保留无法证明来源的存量协作空间群助手权限档位与单员审批策略原值，并按租户输出人工核查清单。

Revision ID: 008
Revises: 007
Create Date: 2026-12-16 09:50:00
"""

from collections.abc import Sequence

from alembic import op

from migrations.helpers import log_unprovable_space_defaults_report

revision: str = "008"
down_revision: str | Sequence[str] | None = "007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # 003/004 之后群助手 controlled_write 与单员 trigger_user 均属于合法显式配置，
    # 且数据库缺少区分系统历史默认值与用户显式配置的不可伪造标记；
    # 盲目改写为 inherit 会在空间默认权限为 auto_approve / 默认审批人为 space_admin 时静默放宽权限或改变审批人。
    # 因此保留全部现存配置原值，仅在开启 PG 事务级 bypass_rls 后按租户盘点并输出核查清单。
    log_unprovable_space_defaults_report(op.get_bind(), revision="008")


def downgrade() -> None:
    # upgrade 阶段未改写业务配置，降级安全空操作，避免将合法 inherit 覆盖回 controlled_write / trigger_user。
    pass
