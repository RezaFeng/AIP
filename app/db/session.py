from collections.abc import AsyncGenerator
from contextlib import suppress
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Literal

from loguru import logger
from sqlalchemy import event, inspect, or_, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import ORMExecuteState, Session, with_loader_criteria
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.sql.schema import Column, Table
from sqlalchemy.sql.selectable import Alias, Join, Select

import app.models  # noqa: F401 - 注册所有业务模型以核对运行时表结构。
from app.core.config import get_config
from app.core.tenant import TenantScopeMode, TenantScopeRequiredError, get_tenant_scope
from app.models.base import Base

_TABLE_SCOPE_CACHE: tuple[int, dict[str, tuple[type[Any], str]]] = (-1, {})


def is_postgres_session(db: AsyncSession) -> bool:
    """判断当前异步会话底层方言是否为 PostgreSQL（兼容 sqlite+aiosqlite 测试与无绑定桩）。"""
    bind = getattr(db, "bind", None)
    if bind is None:
        try:
            bind = db.get_bind()
        except Exception:
            return False
    return getattr(getattr(bind, "dialect", None), "name", None) == "postgresql"


async def tx_advisory_lock(db: AsyncSession, key: str) -> None:
    """在 PostgreSQL 事务内获取哈希事务级咨询锁；非 PG 方言静默跳过以兼容 SQLite 单测。"""
    if is_postgres_session(db):
        await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"), {"lock_key": key})


def _get_table_scope_map() -> dict[str, tuple[type[Any], str]]:
    global _TABLE_SCOPE_CACHE
    mappers = Base.registry.mappers
    if _TABLE_SCOPE_CACHE[0] == len(mappers):
        return _TABLE_SCOPE_CACHE[1]
    mapping = {m.local_table.name: (m.class_, str(getattr(m.class_, "__tenant_scope__", "strict"))) for m in mappers if m.local_table is not None}
    _TABLE_SCOPE_CACHE = (len(mappers), mapping)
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
        if mapper.local_table is not None:
            entry = table_map.get(mapper.local_table.name)
            if entry is not None and entry[1] in ("strict", "dual"):
                scoped[mapper.local_table.name] = entry
    if (stmt := execute_state.statement) is not None:
        # 迭代式跳过 Table 列展开与 Column/BindParameter 叶子，避免 visitors.iterate 每次遍历数十上百个无表子节点
        stack: list[Any] = [stmt]
        seen_ids: set[int] = set()
        while stack:
            elem = stack.pop()
            eid = id(elem)
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
            if isinstance(elem, Table):
                entry = table_map.get(elem.name)
                if entry is not None and entry[1] in ("strict", "dual"):
                    scoped[elem.name] = entry
                continue
            if isinstance(elem, Column):
                tbl = elem.table
                if isinstance(tbl, Table):
                    entry = table_map.get(tbl.name)
                    if entry is not None and entry[1] in ("strict", "dual"):
                        scoped[tbl.name] = entry
                continue
            if isinstance(elem, BindParameter):
                continue
            get_children = getattr(elem, "get_children", None)
            if get_children is not None:
                stack.extend(get_children())
    return scoped


_SESSION_READ_CACHE_KEY = "_loom_session_read_cache"


def session_read_cache(db: AsyncSession) -> dict[Any, Any]:
    """返回绑定到当前事务生命周期的会话级只读复用字典（flush/commit/rollback 时自动失效）。"""
    info = getattr(db, "info", None)
    if not isinstance(info, dict):
        return {}
    cache = info.get(_SESSION_READ_CACHE_KEY)
    if not isinstance(cache, dict):
        cache = {}
        info[_SESSION_READ_CACHE_KEY] = cache
    return cache


def _clear_session_read_cache(session: Session, *_args: Any) -> None:
    session.info.pop(_SESSION_READ_CACHE_KEY, None)


def _reset_pg_rls_on_soft_rollback(session: Session, *_args: Any) -> None:
    session.info.pop(_SESSION_READ_CACHE_KEY, None)
    if session.in_transaction():
        with suppress(Exception):
            session.connection().info.pop("_rls_synced_scope", None)


event.listen(Session, "after_flush", _clear_session_read_cache)
event.listen(Session, "after_commit", _clear_session_read_cache)
event.listen(Session, "after_rollback", _clear_session_read_cache)
event.listen(Session, "after_soft_rollback", _reset_pg_rls_on_soft_rollback)


@lru_cache(maxsize=512)
def _loader_criteria_option(cls: type[Any], tid: int, scope_kind: str) -> Any:
    criterion = (lambda c: c.tenant_id == tid) if scope_kind == "strict" else (lambda c: or_(c.tenant_id == tid, c.tenant_id.is_(None)))
    return with_loader_criteria(cls, criterion, include_aliases=True, track_closure_variables=True)


def _desired_pg_rls_guc() -> tuple[str, str]:
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        return "", "on"
    if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
        return str(scope.tenant_id), "off"
    return "", "off"


def _sync_pg_rls_on_connection(connection: Any, *, force: bool = False) -> None:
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
    if not execute_state.is_select:
        execute_state.session.info.pop(_SESSION_READ_CACHE_KEY, None)
    if execute_state.session.in_transaction():
        _sync_pg_rls_on_connection(execute_state.session.connection())
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        return
    table_map = _get_table_scope_map()
    scoped_targets = _collect_scoped_targets(execute_state, table_map)
    if not scoped_targets:
        return
    if scope.mode == TenantScopeMode.UNSET:
        raise TenantScopeRequiredError("数据库查询缺少租户作用域上下文")
    tid = scope.tenant_id
    if tid is None:
        raise TenantScopeRequiredError("租户作用域缺少有效 tenant_id")

    if execute_state.is_select:
        if execute_state.is_orm_statement:
            seen: set[type[Any]] = set()
            opts = []
            for cls, scope_kind in scoped_targets.values():
                if cls in seen:
                    continue
                seen.add(cls)
                opts.append(_loader_criteria_option(cls, tid, scope_kind))
            if opts:
                execute_state.statement = execute_state.statement.options(*opts)
        elif isinstance(execute_state.statement, Select):
            stmt = execute_state.statement
            for from_obj in stmt.get_final_froms():
                for leaf in _iter_from_leaves(from_obj):
                    base = leaf.element if isinstance(leaf, Alias) else leaf
                    entry = table_map.get(base.name) if isinstance(base, Table) else None
                    if entry is not None:
                        stmt = stmt.where(leaf.c.tenant_id == tid if entry[1] == "strict" else or_(leaf.c.tenant_id == tid, leaf.c.tenant_id.is_(None)))
            execute_state.statement = stmt
    elif execute_state.is_update or execute_state.is_delete:
        target_table = getattr(execute_state.statement, "table", None)
        if isinstance(target_table, Table):
            entry = table_map.get(target_table.name)
            if entry is not None and entry[1] in ("strict", "dual"):
                execute_state.statement = execute_state.statement.where(target_table.c.tenant_id == tid)


@event.listens_for(Session, "before_flush")
def _enforce_tenant_scope_on_flush(session: Session, _flush_context: Any, _instances: Any) -> None:
    if session.in_transaction():
        _sync_pg_rls_on_connection(session.connection())
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.SYSTEM_CROSS_TENANT:
        for obj in session.new:
            if str(getattr(type(obj), "__tenant_scope__", "strict")) == "strict" and hasattr(type(obj), "__table__"):
                if getattr(obj, "tenant_id", None) is None:
                    raise TenantScopeRequiredError(f"跨租户作用域写入 {type(obj).__name__} 必须显式指定 tenant_id")
        return

    def _require_tid(action: str) -> int:
        if scope.mode == TenantScopeMode.UNSET or scope.tenant_id is None:
            raise TenantScopeRequiredError(f"数据库{action}缺少租户作用域上下文")
        return scope.tenant_id

    for obj in session.new:
        if str(getattr(type(obj), "__tenant_scope__", "strict")) not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        tid = _require_tid("写入")
        obj_tid = getattr(obj, "tenant_id", None)
        if obj_tid is None:
            setattr(obj, "tenant_id", tid)
        elif obj_tid != tid:
            raise TenantScopeRequiredError(f"禁止跨租户写入 {type(obj).__name__}")

    for obj in session.dirty:
        if not session.is_modified(obj, include_collections=False):
            continue
        if str(getattr(type(obj), "__tenant_scope__", "strict")) not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        tid = _require_tid("更新")
        obj_tid = getattr(obj, "tenant_id", None)
        state = inspect(obj)
        hist = state.attrs.tenant_id.history if "tenant_id" in state.attrs else None
        orig_tid = hist.deleted[0] if (hist is not None and hist.deleted) else obj_tid
        if obj_tid != tid or orig_tid != tid:
            raise TenantScopeRequiredError(f"禁止跨租户或越权修改 {type(obj).__name__}")

    for obj in session.deleted:
        if str(getattr(type(obj), "__tenant_scope__", "strict")) not in ("strict", "dual") or not hasattr(type(obj), "__table__"):
            continue
        tid = _require_tid("删除")
        if getattr(obj, "tenant_id", None) != tid:
            raise TenantScopeRequiredError(f"禁止跨租户或越权删除 {type(obj).__name__}")


@event.listens_for(Session, "after_begin")
def _sync_pg_rls_guc_on_begin(_session: Session, _transaction: Any, connection: Any) -> None:
    _sync_pg_rls_on_connection(connection, force=True)


project_config = get_config()
engine = create_async_engine(
    project_config.database_url,
    pool_pre_ping=True,
    pool_recycle=3600,
    echo=project_config.DEBUG,
    hide_parameters=True,
    pool_size=project_config.DB_POOL_SIZE,
    max_overflow=project_config.DB_MAX_OVERFLOW,
    pool_timeout=15.0,
)
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """提供请求级异步数据库会话；未捕获异常自动回滚，结束时释放连接。"""
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except BaseException:
            await session.rollback()
            raise


async def init_db() -> None:
    async with engine.begin() as conn:
        result = await conn.execute(text("SELECT 1"))
        await conn.run_sync(check_mapped_schema)
    logger.info(f">>> {result.scalar()}")
    logger.info(">>> 数据库连接池初始化完成")


def check_mapped_schema(connection: Any) -> None:
    inspector = inspect(connection)
    existing_tables = set(inspector.get_table_names())
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            raise RuntimeError(f"数据库缺少表 {table.name}；请先执行 uv run alembic upgrade head")
        missing = {c.name for c in table.columns} - {c["name"] for c in inspector.get_columns(table.name)}
        if missing:
            raise RuntimeError(f"数据库缺少列 {table.name}.{sorted(missing)[0]}；请先执行 uv run alembic upgrade head")


@dataclass(frozen=True, slots=True)
class PgRoleProbeResult:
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
    probe_table: str = "loom_agent_run",
) -> PgRoleProbeResult:
    row = (
        (
            await conn.execute(
                text(
                    "SELECT current_user AS role_name, r.rolsuper AS is_superuser, r.rolbypassrls AS bypass_rls, "
                    "has_schema_privilege(current_user, 'public', 'CREATE') AS can_create_ddl "
                    "FROM pg_roles r WHERE r.rolname = current_user"
                )
            )
        )
        .mappings()
        .first()
    )
    if row is None:
        raise RuntimeError("无法从 pg_roles 解析当前数据库角色")
    role_name = str(row["role_name"])
    is_super, bypass_rls, can_ddl = bool(row["is_superuser"]), bool(row["bypass_rls"]), bool(row["can_create_ddl"])
    table_exists = bool((await conn.execute(text("SELECT to_regclass(:tbl) IS NOT NULL"), {"tbl": f"public.{probe_table}"})).scalar())
    has_dml = (
        bool((await conn.execute(text("SELECT has_table_privilege(current_user, :tbl, 'SELECT, INSERT, UPDATE')"), {"tbl": f"public.{probe_table}"})).scalar())
        if table_exists
        else True
    )
    violations: list[str] = []
    if service_role == "migrate":
        if not can_ddl:
            violations.append(f"迁移角色 {role_name} 缺少 public schema 的 CREATE/DDL 权限")
    else:
        if is_super:
            violations.append(f"运行态 {service_role} 禁止使用 SUPERUSER 角色 {role_name}")
        if bypass_rls:
            violations.append(f"运行态 {service_role} 禁止使用 BYPASSRLS 角色 {role_name}")
        if can_ddl:
            violations.append(f"运行态 {service_role} 角色 {role_name} 不应持有 public schema 的 DDL CREATE 权限")
        if table_exists and not has_dml:
            violations.append(f"运行态 {service_role} 角色 {role_name} 缺少核心业务表 {probe_table} 的 DML 权限")
    return PgRoleProbeResult(role_name, service_role, is_super, bypass_rls, can_ddl, has_dml, tuple(violations))


async def close_db() -> None:
    await engine.dispose()
    logger.info(">>> 数据库连接池已关闭")
