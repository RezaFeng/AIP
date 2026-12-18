# -*- coding: utf-8 -*-
"""Alembic 异步迁移环境入口（PostgreSQL / SQLite）。"""

import asyncio
from logging.config import fileConfig

from typing import Any

from alembic import context
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import base as pg_base
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_config
import app.models  # noqa: F401 - registers all models with Base.metadata
from app.models.base import Base
from app.models.memory import PgVectorType

# 向 PostgreSQL 方言反射表注册原生 pgvector 类型，确保 alembic check 能够校验 embedding 列类型而非跳过未知类型。
_pg_ischema_names: dict[str, Any] = pg_base.ischema_names  # type: ignore[assignment]
_pg_ischema_names.setdefault("vector", PgVectorType)

# 仅排除由 PostgreSQL 扩展（pg_trgm / pgvector）通过原生 SQL 管理的 5 个表达式/部分索引，其余任何索引漂移一律报错。
_PG_EXTENSION_MANAGED_INDEXES: frozenset[tuple[str, str]] = frozenset(
    {
        ("yp_memory_projection", "ix_yp_memory_projection_trgm"),
        ("yp_memory_projection", "ix_yp_memory_projection_hnsw_768"),
        ("yp_memory_projection", "ix_yp_memory_projection_hnsw_1024"),
        ("yp_memory_projection", "ix_yp_memory_projection_hnsw_1536"),
        ("yp_memory_projection", "ix_yp_memory_projection_hnsw_3072"),
    }
)


def _include_object(object_: sa.schema.SchemaItem, name: str | None, type_: str, reflected: bool, compare_to: object) -> bool:
    if (
        type_ == "index"
        and reflected
        and compare_to is None
        and name is not None
        and getattr(getattr(object_, "table", None), "name", None) is not None
        and (object_.table.name, name) in _PG_EXTENSION_MANAGED_INDEXES
    ):
        return False
    return True


config = context.config
if config.config_file_name:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """按配置生成离线迁移 SQL，不建立数据库连接。"""
    context.configure(
        url=get_config().database_url,
        target_metadata=target_metadata,
        include_object=_include_object,
        literal_binds=True,
        dialect_opts={
            "paramstyle": "named",
        },
    )
    with context.begin_transaction():
        context.run_migrations()


def run_sync_migrations(connection) -> None:
    """使用已提供的数据库连接在事务中执行迁移。"""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=_include_object,
    )
    with context.begin_transaction():
        if connection.dialect.name == "postgresql":
            connection.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))
        context.run_migrations()


async def run_migrations_online() -> None:
    """创建异步连接执行迁移，并在结束后释放连接池。"""
    engine = create_async_engine(get_config().database_url, pool_pre_ping=True)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_sync_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
