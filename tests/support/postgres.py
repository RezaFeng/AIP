# -*- coding: utf-8 -*-
"""共享隔离 PostgreSQL 16 测试夹具（兼容主仓库与 git worktree 自动发现 `.env`）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
import os
from pathlib import Path
import re
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app import models as _app_models  # noqa: F401
from app.core.config import get_config
from app.models.base import Base
from tests.support.paths import REPO_ROOT

_SAFE_DB_PREFIX_RE = re.compile(r"[^a-zA-Z0-9_]+")
_PG_ENV_KEYS = (
    "DATABASE_URL",
    "DB_BACKEND",
    "POSTGRESQL_HOSTNAME",
    "POSTGRESQL_PORT",
    "POSTGRESQL_USERNAME",
    "POSTGRES_USER",
    "POSTGRESQL_PASSWORD",
    "POSTGRES_PASSWORD",
    "POSTGRESQL_DATABASE",
    "POSTGRES_DB",
)


def _find_git_common_root(repo_root: Path) -> Path | None:
    """若当前目录为 git worktree，沿 `.git` 文件解析共享主仓库根目录。"""
    dot_git = repo_root / ".git"
    if not dot_git.is_file():
        return None
    try:
        raw = dot_git.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw.startswith("gitdir:"):
        return None
    gitdir_str = raw.split(":", 1)[1].strip()
    gitdir = Path(gitdir_str)
    if not gitdir.is_absolute():
        gitdir = (repo_root / gitdir).resolve()
    commondir_file = gitdir / "commondir"
    if commondir_file.is_file():
        try:
            common_rel = commondir_file.read_text(encoding="utf-8").strip()
        except OSError:
            common_rel = ""
        if common_rel:
            common_git = Path(common_rel)
            if not common_git.is_absolute():
                common_git = (gitdir / common_git).resolve()
            return common_git.parent
    if gitdir.parent.name == "worktrees":
        return gitdir.parent.parent.parent
    return None


def _candidate_env_files() -> list[Path]:
    """按优先级返回候选 `.env` 路径：显式 ENV_FILE > 仓库根目录 > git common-dir 父目录。"""
    candidates: list[Path] = []
    explicit = os.environ.get("ENV_FILE")
    if explicit:
        exp_path = Path(explicit)
        if not exp_path.is_absolute():
            exp_path = REPO_ROOT / exp_path
        candidates.append(exp_path)
    candidates.append(REPO_ROOT / ".env")
    common_root = _find_git_common_root(REPO_ROOT)
    if common_root is not None:
        candidates.append(common_root / ".env")
    seen: set[Path] = set()
    unique: list[Path] = []
    for path in candidates:
        resolved = path.resolve()
        if resolved not in seen and resolved.is_file():
            seen.add(resolved)
            unique.append(resolved)
    return unique


def _parse_dotenv_file(path: Path) -> dict[str, str]:
    """轻量解析 `.env` 键值对（仅提取 PG 连接配置，避免无关字段触发严格 Pydantic 校验）。"""
    parsed: dict[str, str] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return parsed
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        parsed[key] = value
    return parsed


def _merged_pg_env() -> dict[str, str]:
    """合并 `.env` 与进程 `os.environ`（环境变量始终优先于 `.env` 文件）。"""
    merged: dict[str, str] = {}
    env_files = _candidate_env_files()
    if env_files:
        merged.update(_parse_dotenv_file(env_files[0]))
    for key in _PG_ENV_KEYS:
        val = os.environ.get(key)
        if val is not None and val != "":
            merged[key] = val
    return merged


def _build_pg_url_pair(parsed: URL, db_name: str) -> tuple[str, str] | None:
    if not parsed.drivername.startswith("postgresql"):
        return None
    drivername = parsed.drivername
    if drivername in {"postgresql", "postgresql+psycopg2", "postgresql+psycopg"}:
        drivername = "postgresql+asyncpg"
    admin_url = parsed.set(drivername=drivername, database="postgres").render_as_string(hide_password=False)
    test_url = parsed.set(drivername=drivername, database=db_name).render_as_string(hide_password=False)
    return admin_url, test_url


def resolve_local_pg_urls(db_name: str) -> tuple[str, str] | None:
    """解析本地隔离 PG16 的 `(admin_url, test_url)`，优先 `os.environ`，其次仓库或主库 `.env`。"""
    merged = _merged_pg_env()

    raw_db_url = merged.get("DATABASE_URL")
    if raw_db_url:
        try:
            return _build_pg_url_pair(make_url(raw_db_url), db_name)
        except Exception:
            return None

    backend = (merged.get("DB_BACKEND") or "postgresql").strip().lower()
    if backend and backend not in {"postgresql", "postgres"}:
        return None

    has_explicit_pg = any(
        k in merged
        for k in (
            "POSTGRESQL_HOSTNAME",
            "POSTGRESQL_PORT",
            "POSTGRESQL_USERNAME",
            "POSTGRES_USER",
            "POSTGRESQL_PASSWORD",
            "POSTGRES_PASSWORD",
        )
    )
    if has_explicit_pg:
        host = merged.get("POSTGRESQL_HOSTNAME") or "127.0.0.1"
        port_raw = merged.get("POSTGRESQL_PORT") or "5432"
        try:
            port = int(port_raw)
        except ValueError:
            return None
        username = merged.get("POSTGRESQL_USERNAME") or merged.get("POSTGRES_USER") or "postgres"
        password = merged.get("POSTGRESQL_PASSWORD") or merged.get("POSTGRES_PASSWORD") or "password"
        database = merged.get("POSTGRESQL_DATABASE") or merged.get("POSTGRES_DB") or "y_point"
        url = URL.create(
            "postgresql+asyncpg",
            username=username,
            password=password,
            host=host,
            port=port,
            database=database,
        )
        return _build_pg_url_pair(url, db_name)

    try:
        parsed = make_url(get_config().database_url)
    except Exception:
        return None
    return _build_pg_url_pair(parsed, db_name)


@asynccontextmanager
async def isolated_postgres_db(
    prefix: str,
    *,
    pool_size: int = 8,
    max_overflow: int = 4,
    create_schema: bool = True,
    require_pg: bool = False,
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession], str]]:
    """创建并自动回收隔离临时 PostgreSQL 16 数据库（`finally` 中彻底 `dispose` + `DROP DATABASE`）。"""
    safe_prefix = _SAFE_DB_PREFIX_RE.sub("_", prefix.strip()).strip("_") or "yp_test"
    db_name = f"{safe_prefix[:40]}_{uuid4().hex[:10]}"
    urls = resolve_local_pg_urls(db_name)
    if urls is None:
        msg = "当前环境未配置 PostgreSQL 连接，跳过隔离 PG16 测试"
        if require_pg:
            raise RuntimeError(msg)
        pytest.skip(msg)

    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        if require_pg:
            raise
        pytest.skip(f"PostgreSQL 不可用，跳过隔离 PG16 测试: {exc}")

    test_engine = create_async_engine(test_url, pool_size=pool_size, max_overflow=max_overflow)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        if create_schema:
            async with test_engine.begin() as conn:
                await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
                await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
                await conn.run_sync(Base.metadata.create_all)
        yield test_engine, sessions, db_name
    finally:
        try:
            await test_engine.dispose()
            await asyncio.sleep(0)
        finally:
            with suppress(Exception):
                async with admin_engine.connect() as conn:
                    await conn.execute(
                        text(
                            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                            "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                        ),
                        {"db_name": db_name},
                    )
                    await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
            await admin_engine.dispose()
            await asyncio.sleep(0)
