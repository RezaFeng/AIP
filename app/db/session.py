# -*- coding: utf-8 -*-
# @Time    : 2026-10-20 14:55:26
# @Author  : yangyuexiong
# @File    : session.py

from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any, Literal

from loguru import logger
from sqlalchemy import event, inspect, or_, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import ORMExecuteState, Session, with_loader_criteria
from sqlalchemy.sql import visitors
from sqlalchemy.sql.schema import Table
from sqlalchemy.sql.selectable import Alias, Join, Select

import app.models  # noqa: F401 - 注册所有业务模型以核对运行时表结构。
from app.core.config import get_config
from app.core.tenant import TenantScopeMode, TenantScopeRequiredError, get_tenant_scope
from app.models.base import Base

_TABLE_SCOPE_CACHE: tuple[int, dict[str, tuple[type[Any], str]]] = (-1, {})


def _get_table_scope_map() -> dict[str, tuple[type[Any], str]]:
    """动态基于 Base.registry.mappers 解析表名 -> (ORM 类, __tenant_scope__)，避免硬编码表清单。"""
    global _TABLE_SCOPE_CACHE
    mappers = Base.registry.mappers
    mapper_count = len(mappers)
    if _TABLE_SCOPE_CACHE[0] == mapper_count:
        return _TABLE_SCOPE_CACHE[1]
    mapping: dict[str, tuple[type[Any], str]] = {}
    for mapper in mappers:
        local_table = mapper.local_table
        if local_table is None:
            continue
        cls = mapper.class_
        scope_kind = str(getattr(cls, "__tenant_scope__", "strict"))
        mapping[local_table.name] = (cls, scope_kind)
    _TABLE_SCOPE_CACHE = (mapper_count, mapping)
    return mapping


def _iter_from_leaves(from_obj: Any):
    if isinstance(from_obj, Join):
        yield from _iter_from_leaves(from_obj.left)
        yield from _iter_from_leaves(from_obj.right)
    else:
        yield from_obj


def _collect_scoped_targets(
    execute_state: ORMExecuteState,
    table_map: dict[str, tuple[type[Any], str]],
) -> dict[str, tuple[type[Any], str]]:
    scoped: dict[str, tuple[type[Any], str]] = {}
    for mapper in execute_state.all_mappers:
        local_table = mapper.local_table
        if local_table is not None:
            entry = table_map.get(local_table.name)
            if entry is not None and entry[1] in ("strict", "dual"):
                scoped[local_table.name] = entry
    stmt = execute_state.statement
    if stmt is not None:
        for elem in visitors.iterate(stmt):  # ty: ignore[invalid-argument-type]
            if isinstance(elem, Table):
                entry = table_map.get(elem.name)
                if entry is not None and entry[1] in ("strict", "dual"):
                    scoped[elem.name] = entry
    return scoped


def _make_strict_criterion(tid: int):
    return lambda c: c.tenant_id == tid


def _make_dual_criterion(tid: int):
    return lambda c: or_(c.tenant_id == tid, c.tenant_id.is_(None))


def _desired_pg_rls_guc() -> tuple[str, str]:
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        return "", "on"
    if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
        return str(scope.tenant_id), "off"
    return "", "off"


def _sync_pg_rls_on_connection(connection: Any, *, force: bool = False) -> None:
    """在 PostgreSQL 连接上按当前租户上下文同步事务级 RLS GUC（支持事务中途切换租户作用域）。"""
    if connection.dialect.name != "postgresql":
        return
    desired = _desired_pg_rls_guc()
    if not force and connection.info.get("_rls_synced_scope") == desired:
        return
    tid_str, bypass_str = desired
    connection.execute(
        text("SELECT set_config('app.current_tenant_id', :tid, true), set_config('app.bypass_rls', :bypass, true)"),
        {"tid": tid_str, "bypass": bypass_str},
    )
    connection.info["_rls_synced_scope"] = desired


@event.listens_for(Session, "do_orm_execute")
def _enforce_tenant_scope_on_execute(execute_state: ORMExecuteState) -> None:
    """全局 Fail-Closed 三态租户查询与写操作守卫（同时覆盖 AsyncSessionLocal 与测试 sessionmaker）。"""
    if execute_state.session.in_transaction():
        _sync_pg_rls_on_connection(execute_state.session.connection())
    table_map = _get_table_scope_map()
    scoped_targets = _collect_scoped_targets(execute_state, table_map)
    if not scoped_targets:
        return

    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.UNSET:
        raise TenantScopeRequiredError("数据库查询缺少租户作用域上下文")
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        return

    tid = scope.tenant_id
    if tid is None:
        raise TenantScopeRequiredError("租户作用域缺少有效 tenant_id")

    if execute_state.is_select:
        if execute_state.is_orm_statement:
            criteria_opts = []
            seen_classes: set[type[Any]] = set()
            for cls, scope_kind in scoped_targets.values():
                if cls in seen_classes:
                    continue
                seen_classes.add(cls)
                if scope_kind == "strict":
                    criteria_opts.append(
                        with_loader_criteria(
                            cls,
                            _make_strict_criterion(tid),
                            include_aliases=True,
                            track_closure_variables=True,
                        )
                    )
                elif scope_kind == "dual":
                    criteria_opts.append(
                        with_loader_criteria(
                            cls,
                            _make_dual_criterion(tid),
                            include_aliases=True,
                            track_closure_variables=True,
                        )
                    )
            if criteria_opts:
                execute_state.statement = execute_state.statement.options(*criteria_opts)
        elif isinstance(execute_state.statement, Select):
            stmt = execute_state.statement
            for from_obj in stmt.get_final_froms():
                for leaf in _iter_from_leaves(from_obj):
                    base_table = leaf.element if isinstance(leaf, Alias) else leaf
                    if not isinstance(base_table, Table):
                        continue
                    entry = table_map.get(base_table.name)
                    if entry is None:
                        continue
                    _cls, scope_kind = entry
                    if scope_kind == "strict":
                        stmt = stmt.where(leaf.c.tenant_id == tid)
                    elif scope_kind == "dual":
                        stmt = stmt.where(or_(leaf.c.tenant_id == tid, leaf.c.tenant_id.is_(None)))
            execute_state.statement = stmt
    elif execute_state.is_update or execute_state.is_delete:
        target_table = getattr(execute_state.statement, "table", None)
        if isinstance(target_table, Table):
            entry = table_map.get(target_table.name)
            if entry is not None and entry[1] in ("strict", "dual"):
                # 即使 dual 表，在租户作用域下也严禁修改或删除 tenant_id IS NULL 的平台级共享记录
                execute_state.statement = execute_state.statement.where(target_table.c.tenant_id == tid)


@event.listens_for(Session, "before_flush")
def _enforce_tenant_scope_on_flush(session: Session, _flush_context: Any, _instances: Any) -> None:
    """在 flush 前自动回填新建记录的 tenant_id 并拦截跨租户及双态表平台记录的写/删越权。"""
    if session.in_transaction():
        _sync_pg_rls_on_connection(session.connection())
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        return

    for obj in session.new:
        scope_kind = str(getattr(type(obj), "__tenant_scope__", "strict"))
        if scope_kind not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        if scope.mode == TenantScopeMode.UNSET or scope.tenant_id is None:
            raise TenantScopeRequiredError("数据库写入缺少租户作用域上下文")
        tid = scope.tenant_id
        obj_tid = getattr(obj, "tenant_id", None)
        if obj_tid is None:
            setattr(obj, "tenant_id", tid)
        elif obj_tid != tid:
            raise TenantScopeRequiredError(f"禁止跨租户写入 {type(obj).__name__}")

    for obj in session.dirty:
        if not session.is_modified(obj, include_collections=False):
            continue
        scope_kind = str(getattr(type(obj), "__tenant_scope__", "strict"))
        if scope_kind not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        if scope.mode == TenantScopeMode.UNSET or scope.tenant_id is None:
            raise TenantScopeRequiredError("数据库更新缺少租户作用域上下文")
        tid = scope.tenant_id
        obj_tid = getattr(obj, "tenant_id", None)
        state = inspect(obj)
        tid_history = state.attrs.tenant_id.history if "tenant_id" in state.attrs else None
        orig_tid = tid_history.deleted[0] if (tid_history is not None and tid_history.deleted) else obj_tid
        if obj_tid != tid or orig_tid != tid:
            raise TenantScopeRequiredError(f"禁止跨租户或越权修改 {type(obj).__name__}")

    for obj in session.deleted:
        scope_kind = str(getattr(type(obj), "__tenant_scope__", "strict"))
        if scope_kind not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        if scope.mode == TenantScopeMode.UNSET or scope.tenant_id is None:
            raise TenantScopeRequiredError("数据库删除缺少租户作用域上下文")
        tid = scope.tenant_id
        obj_tid = getattr(obj, "tenant_id", None)
        if obj_tid != tid:
            raise TenantScopeRequiredError(f"禁止跨租户或越权删除 {type(obj).__name__}")


@event.listens_for(Session, "after_begin")
def _sync_pg_rls_guc_on_begin(_session: Session, _transaction: Any, connection: Any) -> None:
    """每次开启 PostgreSQL 新事务（含 SSE rollback 后重建与嵌套会话）同步写入事务级 RLS GUC。"""
    _sync_pg_rls_on_connection(connection, force=True)

project_config = get_config()

_engine_kwargs: dict = {
    "pool_pre_ping": True,
    "pool_recycle": 3600,
    "echo": project_config.DEBUG,
    "hide_parameters": True,
}
if (project_config.DB_BACKEND or "").lower() != "sqlite":
    _engine_kwargs["pool_size"] = project_config.DB_POOL_SIZE
    _engine_kwargs["max_overflow"] = project_config.DB_MAX_OVERFLOW
    _engine_kwargs["pool_timeout"] = 15.0

engine = create_async_engine(project_config.database_url, **_engine_kwargs)

AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def create_control_plane_sessionmaker(
    *,
    pool_timeout: float = 5.0,
    database_url: str | None = None,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]] | None:
    """为独立控制面线程创建与业务 AsyncSessionLocal 完全物理隔离的 1+1 微型异步连接池；
    SQLite :memory: 模式下返回 None 以回退复用测试会话工厂，避免内存库跨连接不可见。"""
    resolved_url = database_url or project_config.database_url
    lower_url = resolved_url.lower()
    is_sqlite = lower_url.startswith("sqlite")
    if is_sqlite and (":memory:" in lower_url or lower_url.rstrip("/") in {"sqlite+aiosqlite:", "sqlite:"}):
        return None
    ctrl_kwargs: dict[str, Any] = {
        "pool_pre_ping": True,
        "pool_recycle": 3600,
        "echo": False,
        "hide_parameters": True,
    }
    if not is_sqlite:
        ctrl_kwargs["pool_size"] = 1
        ctrl_kwargs["max_overflow"] = 1
        ctrl_kwargs["pool_timeout"] = float(pool_timeout)
    ctrl_engine = create_async_engine(resolved_url, **ctrl_kwargs)
    ctrl_sessions = async_sessionmaker(ctrl_engine, expire_on_commit=False, class_=AsyncSession)
    return ctrl_engine, ctrl_sessions


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """提供请求级异步数据库会话并在结束时关闭。"""
    async with AsyncSessionLocal() as session:
        yield session


async def init_db():
    """创建 SQLite 所需目录并验证数据库连接与映射结构。"""
    async with engine.begin() as conn:
        result = await conn.execute(text("SELECT 1"))
        await conn.run_sync(check_mapped_schema)
    logger.info(f">>> {result.scalar()}")
    logger.info(">>> 数据库连接池初始化完成")


def check_mapped_schema(connection) -> None:
    """在启动时发现业务模型需要但数据库尚未迁移的表和列。"""
    inspector = inspect(connection)
    existing_tables = set(inspector.get_table_names())
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            raise RuntimeError(f"数据库缺少表 {table.name}；请先执行 uv run alembic upgrade head")
        existing_columns = {column["name"] for column in inspector.get_columns(table.name)}
        missing_columns = {column.name for column in table.columns} - existing_columns
        if missing_columns:
            name = sorted(missing_columns)[0]
            raise RuntimeError(f"数据库缺少列 {table.name}.{name}；请先执行 uv run alembic upgrade head")


@dataclass(frozen=True, slots=True)
class PgRoleProbeResult:
    """PostgreSQL 三角色最小权限探针结果（migrate / api / worker）。"""

    role_name: str
    service_role: Literal["migrate", "api", "worker"]
    is_superuser: bool
    bypass_rls: bool
    can_create_ddl: bool
    has_dml: bool
    violations: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return not self.violations


async def probe_pg_service_role(
    conn: Any,
    *,
    service_role: Literal["migrate", "api", "worker"],
    probe_table: str = "yp_agent_run",
) -> PgRoleProbeResult:
    """核验当前 PostgreSQL 数据库连接角色是否符合迁移/API/Worker 最小权限边界（复用 0C 角色探针口径）。"""
    row = (
        await conn.execute(
            text(
                """
                SELECT
                    current_user AS role_name,
                    r.rolsuper AS is_superuser,
                    r.rolbypassrls AS bypass_rls,
                    has_schema_privilege(current_user, 'public', 'CREATE') AS can_create_ddl
                FROM pg_roles r
                WHERE r.rolname = current_user
                """
            )
        )
    ).mappings().first()
    if row is None:
        raise RuntimeError("无法从 pg_roles 解析当前数据库角色")

    role_name = str(row["role_name"])
    is_superuser = bool(row["is_superuser"])
    bypass_rls = bool(row["bypass_rls"])
    can_create_ddl = bool(row["can_create_ddl"])

    table_exists = bool(
        (await conn.execute(text("SELECT to_regclass(:tbl) IS NOT NULL"), {"tbl": f"public.{probe_table}"})).scalar()
    )
    if table_exists:
        has_dml = bool(
            (
                await conn.execute(
                    text("SELECT has_table_privilege(current_user, :tbl, 'SELECT, INSERT, UPDATE')"),
                    {"tbl": f"public.{probe_table}"},
                )
            ).scalar()
        )
    else:
        has_dml = True

    violations: list[str] = []
    if service_role == "migrate":
        if not can_create_ddl:
            violations.append(f"迁移角色 {role_name} 缺少 public schema 的 CREATE/DDL 权限")
    else:
        if is_superuser:
            violations.append(f"运行态 {service_role} 禁止使用 SUPERUSER 角色 {role_name}")
        if bypass_rls:
            violations.append(f"运行态 {service_role} 禁止使用 BYPASSRLS 角色 {role_name}")
        if can_create_ddl:
            violations.append(f"运行态 {service_role} 角色 {role_name} 不应持有 public schema 的 DDL CREATE 权限")
        if table_exists and not has_dml:
            violations.append(f"运行态 {service_role} 角色 {role_name} 缺少核心业务表 {probe_table} 的 DML 权限")

    return PgRoleProbeResult(
        role_name=role_name,
        service_role=service_role,
        is_superuser=is_superuser,
        bypass_rls=bypass_rls,
        can_create_ddl=can_create_ddl,
        has_dml=has_dml,
        violations=tuple(violations),
    )


async def close_db():
    """释放异步数据库引擎的连接池。"""
    await engine.dispose()
    logger.info(">>> 数据库连接池已关闭")
