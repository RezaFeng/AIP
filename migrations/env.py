# -*- coding: utf-8 -*-
"""Alembic 异步迁移环境入口（PostgreSQL / SQLite）。"""

import asyncio
from collections.abc import Callable
from logging.config import fileConfig
from typing import Any

from alembic import context
from alembic.operations import ops as alembic_ops
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import base as pg_base
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_config
import app.models  # noqa: F401 - registers all models with Base.metadata
from app.models.base import Base
from app.models.memory import PgVectorType
from migrations.helpers import enable_pg_bypass_rls, missing_pg_extension_indexes, verified_pg_extension_indexes

# 向 PostgreSQL 方言反射表注册原生 pgvector 类型，确保 alembic check 能够校验 embedding 列类型而非跳过未知类型。
_pg_ischema_names: dict[str, Any] = pg_base.ischema_names  # type: ignore[assignment]
_pg_ischema_names.setdefault("vector", PgVectorType)


def _make_include_object(connection: sa.Connection) -> Callable[[sa.schema.SchemaItem, str | None, str, bool, object], bool]:
    """仅在 PostgreSQL 上排除经系统目录逐项核验合法的 5 个扩展原生索引；任何方言错配或同名异构索引一律不排除。"""
    is_pg = connection.dialect.name == "postgresql"
    cached_verified: frozenset[tuple[str, str]] | None = None

    def _include_object(object_: sa.schema.SchemaItem, name: str | None, type_: str, reflected: bool, compare_to: object) -> bool:
        nonlocal cached_verified
        if not is_pg:
            return True
        if type_ == "index" and reflected and compare_to is None and name is not None and getattr(getattr(object_, "table", None), "name", None) is not None:
            if cached_verified is None:
                cached_verified = verified_pg_extension_indexes(connection)
            if (object_.table.name, name) in cached_verified:
                return False
        return True

    return _include_object


config = context.config
if config.config_file_name:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _resolve_migration_url() -> str:
    """优先使用 Alembic 显式传入的 db_url/sqlalchemy.url（隔离测试用），默认回退到项目 PostgreSQL URL。"""
    x_args = context.get_x_argument(as_dictionary=True)
    explicit = x_args.get("db_url") or config.get_main_option("sqlalchemy.url")
    return explicit or get_config().database_url


def run_migrations_offline() -> None:
    """按配置生成离线迁移 SQL，不建立数据库连接。"""
    context.configure(
        url=_resolve_migration_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={
            "paramstyle": "named",
        },
    )
    with context.begin_transaction():
        context.run_migrations()


def _make_process_revision_directives(connection: sa.Connection) -> Callable[[Any, Any, list[Any]], None]:
    """在 PostgreSQL autogenerate / alembic check 阶段校验全部预期扩展索引是否存在且有效，杜绝完全缺失时漏检。"""
    is_pg = connection.dialect.name == "postgresql"

    def _process_revision_directives(_context: Any, _revision: Any, directives: list[Any]) -> None:
        if not is_pg or not directives:
            return
        missing = missing_pg_extension_indexes(connection)
        if not missing:
            return
        script = directives[0]
        upgrade_ops = getattr(script, "upgrade_ops", None)
        if upgrade_ops is None:
            return
        for spec in missing:
            upgrade_ops.ops.append(
                alembic_ops.CreateIndexOp(
                    spec.index_name,
                    spec.table_name,
                    [sa.text(spec.key_expr)],
                    unique=False,
                    postgresql_using=spec.access_method,
                    postgresql_where=sa.text(spec.predicate) if spec.predicate else None,
                )
            )

    return _process_revision_directives


def run_sync_migrations(connection: sa.Connection) -> None:
    """使用已提供的数据库连接在事务中执行迁移。"""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=_make_include_object(connection),
        process_revision_directives=_make_process_revision_directives(connection),
    )
    with context.begin_transaction():
        enable_pg_bypass_rls(connection)
        context.run_migrations()


async def run_migrations_online() -> None:
    """创建异步连接执行迁移，并在结束后释放连接池。"""
    engine = create_async_engine(_resolve_migration_url(), pool_pre_ping=True)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_sync_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
